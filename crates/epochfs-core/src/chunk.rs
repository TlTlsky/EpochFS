//! Chunked storage of files above [`CasConfig::large_file_threshold`] (format v3).
//!
//! The content hash of a file stays the BLAKE3 of the whole file. Its bytes are cut into fixed-size
//! chunks, each an ordinary CAS object, and `cas/<xx>/<file hash>.chunks` lists them:
//!
//! ```text
//! magic "EPOCHCHK" | version u16 | scheme u8 | 0 u8 | chunk size u32 | total length u64
//! | file hash 32 | chunk count u64 | chunk hashes 32 * count | BLAKE3 of all preceding bytes 32
//! ```
//!
//! Integers are little-endian. The trailing checksum is part of every version, so a damaged file is
//! never taken for one written by a newer program.
//!
//! Order on disk: chunk data is synced before a chunk gets its name, the names of all chunks are
//! synced before the manifest gets its name, and the caller commits its WAL event last. A visible
//! manifest therefore always describes durable chunks.

use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use crate::cas::{CasStore, PutOutcome, TempPartGuard};
use crate::model::{ContentHash, EpochError, Result};
use crate::wal_meta::{FormatVersion, MetaDb, newer_version_error};
use crate::{failpoint, fsutil};

/// Chunk size used for new manifests. Existing ones keep the size they were written with.
pub const DEFAULT_CHUNK_SIZE: u32 = 1024 * 1024;

const MANIFEST_SUFFIX: &str = ".chunks";
const MAGIC: &[u8; 8] = b"EPOCHCHK";
const MANIFEST_VERSION: u16 = 1;
const SCHEME_FIXED: u8 = 1;
const HEADER_LEN: usize = 8 + 2 + 1 + 1 + 4 + 8 + 32 + 8;
const HASH_LEN: usize = 32;
/// Bounds what one chunk makes a reader allocate.
const MAX_CHUNK_SIZE: u32 = 64 * 1024 * 1024;
/// Written but not yet synced chunks held back, so that their syncs share journal commits.
const SYNC_BATCH_BYTES: u64 = 64 * 1024 * 1024;
const SYNC_BATCH_CHUNKS: usize = 128;

/// How a workspace stores files above the threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LargeFiles {
    /// Format v2: only the hash is recorded.
    HashOnly,
    /// Format v3: chunked, except above `limit` bytes.
    Chunked { limit: u64 },
}

impl LargeFiles {
    pub(crate) fn from_db(db: &MetaDb) -> Result<Self> {
        Ok(match db.format()? {
            FormatVersion::V2 => Self::HashOnly,
            FormatVersion::V3 => Self::Chunked {
                limit: db.large_file_limit()?.unwrap_or(u64::MAX),
            },
        })
    }
}

fn damaged(file_hash: &ContentHash, why: &str) -> EpochError {
    EpochError::Storage(format!("chunk manifest of {file_hash} is damaged: {why}"))
}

/// The list of chunks that make up one large file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChunkManifest {
    file_hash: ContentHash,
    total_len: u64,
    chunk_size: u32,
    chunks: Vec<ContentHash>,
}

impl ChunkManifest {
    pub(crate) fn chunks(&self) -> &[ContentHash] {
        &self.chunks
    }

    pub(crate) fn total_len(&self) -> u64 {
        self.total_len
    }

    fn chunk_len(&self, index: usize) -> u64 {
        let size = u64::from(self.chunk_size);
        self.total_len.saturating_sub(index as u64 * size).min(size)
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + (self.chunks.len() + 1) * HASH_LEN);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        out.extend_from_slice(&[SCHEME_FIXED, 0]);
        out.extend_from_slice(&self.chunk_size.to_le_bytes());
        out.extend_from_slice(&self.total_len.to_le_bytes());
        out.extend_from_slice(self.file_hash.as_bytes());
        out.extend_from_slice(&(self.chunks.len() as u64).to_le_bytes());
        for chunk in &self.chunks {
            out.extend_from_slice(chunk.as_bytes());
        }
        let sum = ContentHash::of(&out);
        out.extend_from_slice(sum.as_bytes());
        out
    }

    fn decode(bytes: &[u8], file_hash: &ContentHash) -> Result<Self> {
        let bad = |why| damaged(file_hash, why);
        if bytes.len() < HEADER_LEN + HASH_LEN {
            return Err(bad("too short"));
        }
        let (body, sum) = bytes.split_at(bytes.len() - HASH_LEN);
        if ContentHash::of(body).as_bytes() != sum {
            return Err(bad("checksum mismatch"));
        }
        if &body[..8] != MAGIC {
            return Err(bad("wrong magic"));
        }
        let version = u16::from_le_bytes([body[8], body[9]]);
        if version != MANIFEST_VERSION || body[10] != SCHEME_FIXED {
            return Err(newer_version_error(&format!(
                "chunk manifest of {file_hash} (version {version}, scheme {})",
                body[10]
            )));
        }
        let u32_at = |at: usize| u32::from_le_bytes(body[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(body[at..at + 8].try_into().expect("8 bytes"));
        let (chunk_size, total_len, count) = (u32_at(12), u64_at(16), u64_at(56));
        if &body[24..56] != file_hash.as_bytes() {
            return Err(bad("it describes another file"));
        }
        if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE {
            return Err(bad("invalid chunk size"));
        }
        let hashes = &body[HEADER_LEN..];
        if count != total_len.div_ceil(u64::from(chunk_size))
            || hashes.len() as u64 != count.saturating_mul(HASH_LEN as u64)
        {
            return Err(bad("wrong number of chunks"));
        }
        let chunks = hashes
            .as_chunks::<HASH_LEN>()
            .0
            .iter()
            .map(|h| ContentHash::from_bytes(*h))
            .collect();
        Ok(Self {
            file_hash: *file_hash,
            total_len,
            chunk_size,
            chunks,
        })
    }
}

/// Streams a stored object. Every chunk of a chunked one is checked before its bytes are returned;
/// whoever keeps the result must still check the hash of the whole file.
pub(crate) enum ObjectReader {
    Single(File),
    Chunked(ChunkReader),
}

impl Read for ObjectReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Single(file) => file.read(buf),
            Self::Chunked(reader) => reader.read(buf),
        }
    }
}

pub(crate) struct ChunkReader {
    cas: CasStore,
    manifest: ChunkManifest,
    next: usize,
    chunk: Vec<u8>,
    pos: usize,
}

impl ChunkReader {
    fn load_next(&mut self) -> Result<()> {
        let (index, hash) = (self.next, self.manifest.chunks[self.next]);
        let want = self.manifest.chunk_len(index);
        // The previous buffer is still verified and immutable. Reuse it only for
        // consecutive identical parts, never for a different-length tail.
        if index > 0 && self.manifest.chunks[index - 1] == hash && self.chunk.len() as u64 == want {
            self.next += 1;
            self.pos = 0;
            return Ok(());
        }
        let fail = |why: &str| {
            EpochError::Storage(format!(
                "chunk {index} ({hash}) of {} {why}",
                self.manifest.file_hash
            ))
        };
        self.chunk.clear();
        self.pos = 0;
        let file = match self.cas.open_single(&hash) {
            Ok(file) => file,
            // Not `NotFound`: the file itself is there, one of its parts is gone.
            Err(EpochError::NotFound(_)) => return Err(fail("is missing")),
            Err(err) => return Err(err),
        };
        if let Err(err) = file.take(want + 1).read_to_end(&mut self.chunk) {
            // A retry must never serve the unverified prefix of a failed read.
            self.chunk.clear();
            return Err(err.into());
        }
        if self.chunk.len() as u64 != want || ContentHash::of(&self.chunk) != hash {
            self.chunk.clear();
            return Err(fail("is damaged"));
        }
        self.next += 1;
        Ok(())
    }
}

impl Read for ChunkReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos == self.chunk.len() {
            if self.next == self.manifest.chunks.len() {
                return Ok(0);
            }
            self.load_next().map_err(io::Error::other)?;
        }
        let n = buf.len().min(self.chunk.len() - self.pos);
        buf[..n].copy_from_slice(&self.chunk[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// A chunk whose data is written but not yet synced or named.
struct PendingChunk {
    file: File,
    guard: TempPartGuard,
    hash: ContentHash,
    len: u64,
}

impl CasStore {
    /// Path of the chunk manifest of the file with content hash `hash`.
    pub(crate) fn manifest_path(&self, hash: &ContentHash) -> PathBuf {
        manifest_path_in(self.cas_dir(), hash)
    }

    /// How this workspace stores large files. Asked only for sizes above the threshold.
    ///
    /// The answer is looked up in `meta.db` once: the format and the limit only change while no
    /// other process has the workspace open. Without a `meta.db` nothing is remembered.
    pub(crate) fn large_files(&self) -> Result<LargeFiles> {
        if let Some(known) = self.large_files.get() {
            return Ok(*known);
        }
        match open_meta(self)? {
            Some(db) => self.learn_format(&db),
            None => Ok(LargeFiles::HashOnly),
        }
    }

    /// Like [`Self::large_files`], for callers that already have the database open.
    pub(crate) fn learn_format(&self, db: &MetaDb) -> Result<LargeFiles> {
        let found = LargeFiles::from_db(db)?;
        Ok(*self.large_files.get_or_init(|| found))
    }

    /// Whether a file of `size` bytes is stored. If not, only its hash is recorded.
    pub fn stores_size(&self, size: u64) -> Result<bool> {
        Ok(size <= self.config().large_file_threshold
            || match self.large_files()? {
                LargeFiles::HashOnly => false,
                LargeFiles::Chunked { limit } => size <= limit,
            })
    }

    /// Largest size for which a missing object needs an explanation: in v2 a file above the
    /// threshold was never stored, in v3 `unstored_content` says which ones were not.
    pub(crate) fn reference_limit(&self) -> Result<u64> {
        Ok(match self.large_files()? {
            LargeFiles::HashOnly => self.config().large_file_threshold,
            LargeFiles::Chunked { .. } => u64::MAX,
        })
    }

    /// Whether the absent content `hash` was left out on purpose, as opposed to being lost.
    /// When that cannot be determined the answer is `false`.
    pub(crate) fn is_never_stored(&self, hash: &ContentHash, size: u64) -> bool {
        size > self.config().large_file_threshold
            && match self.large_files() {
                Ok(LargeFiles::HashOnly) => true,
                Ok(LargeFiles::Chunked { .. }) => open_meta(self)
                    .ok()
                    .flatten()
                    .is_some_and(|db| db.is_unstored(hash).unwrap_or(false)),
                Err(_) => false,
            }
    }

    pub(crate) fn has_manifest(&self, hash: &ContentHash) -> bool {
        has_manifest_in(self.cas_dir(), hash)
    }

    /// Reads and checks a manifest; `None` if there is none.
    pub(crate) fn load_manifest(&self, hash: &ContentHash) -> Result<Option<ChunkManifest>> {
        load_manifest_in(self.cas_dir(), hash)
    }

    /// Whether `hash` is stored as a single object, or as a valid manifest whose chunks all exist
    /// with the right length. No content is read; see [`CasStore::verify`].
    #[must_use]
    pub fn is_complete(&self, hash: &ContentHash) -> bool {
        self.has_single(hash)
            || self.load_manifest(hash).is_ok_and(|manifest| {
                manifest.is_some_and(|m| self.check_parts(&m, false).unwrap_or(false))
            })
    }

    // Check once per run of identical chunks. A final short chunk must still match
    // its own length. Nothing is cached across calls or shared with another reader.
    fn check_parts(&self, m: &ChunkManifest, protect: bool) -> Result<bool> {
        let mut previous = None;
        for (i, chunk) in m.chunks.iter().enumerate() {
            let len = m.chunk_len(i);
            if previous != Some((chunk, len)) && !self.valid_part(chunk, len, protect)? {
                return Ok(false);
            }
            previous = Some((chunk, len));
        }
        Ok(true)
    }

    fn valid_part(&self, hash: &ContentHash, len: u64, _protect: bool) -> Result<bool> {
        let path = self.object_path(hash);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() && meta.len() == len => meta,
            Ok(_) => return Ok(false),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        #[cfg(not(unix))]
        if _protect {
            crate::cas::protect_existing(&path, &meta)?;
        }
        #[cfg(unix)]
        let _ = meta;
        Ok(true)
    }

    // Mutating callers only. Read-only availability checks must never change attributes.
    pub(crate) fn reuse_large(&self, hash: &ContentHash) -> Result<bool> {
        if crate::cas::reusable_object(&self.object_path(hash))? {
            return Ok(true);
        }
        let Ok(Some(m)) = self.load_manifest(hash) else {
            return Ok(false);
        };
        if !self.reuse_manifest(hash, &m)? {
            return Ok(false);
        }
        // A repair can have linked a missing chunk after publishing the original manifest.
        self.sync_chunk_shards(&m.chunks)?;
        Ok(true)
    }

    fn sync_chunk_shards(&self, chunks: &[ContentHash]) -> Result<()> {
        let shards: BTreeSet<u8> = chunks.iter().map(|c| c.as_bytes()[0]).collect();
        for shard in shards {
            self.sync_shard(shard)?;
        }
        Ok(())
    }

    fn reuse_manifest(&self, _hash: &ContentHash, m: &ChunkManifest) -> Result<bool> {
        #[cfg(not(unix))]
        if !crate::cas::reusable_object(&self.manifest_path(_hash))? {
            return Ok(false);
        }
        self.check_parts(m, true)
    }

    /// Opens `hash` for sequential reading without assembling a chunked object first.
    pub(crate) fn open_reader(&self, hash: &ContentHash) -> Result<ObjectReader> {
        match self.open_single(hash) {
            Ok(file) => Ok(ObjectReader::Single(file)),
            Err(EpochError::NotFound(msg)) => match self.load_manifest(hash)? {
                Some(manifest) => Ok(ObjectReader::Chunked(ChunkReader {
                    cas: self.clone(),
                    manifest,
                    next: 0,
                    chunk: Vec::new(),
                    pos: 0,
                })),
                None => Err(EpochError::NotFound(msg)),
            },
            Err(err) => Err(err),
        }
    }

    /// Copies a chunked object into an unnamed temporary file, for callers that need random access.
    pub(crate) fn assemble(&self, hash: &ContentHash, mut reader: ChunkReader) -> Result<File> {
        let (path, mut file) = self.create_tmp_part()?;
        let mut guard = TempPartGuard::new(path);
        let mut hasher = blake3::Hasher::new();
        while reader.next < reader.manifest.chunks.len() {
            reader.load_next()?;
            hasher.update(&reader.chunk);
            file.write_all(&reader.chunk)?;
        }
        if hasher.finalize().as_bytes() != hash.as_bytes() {
            return Err(damaged(hash, "its chunks do not add up to the file"));
        }
        file.seek(SeekFrom::Start(0))?;
        guard.remove_now()?;
        Ok(file)
    }

    /// Stores everything `src` yields as chunks plus a manifest, all durable on return.
    pub(crate) fn put_chunked(&self, src: &mut impl Read) -> Result<PutOutcome> {
        let chunk_size = self.config().chunk_size.clamp(1, MAX_CHUNK_SIZE);
        let mut whole = blake3::Hasher::new();
        let mut total_len = 0u64;
        let mut chunks = Vec::new();
        let mut seen: HashSet<ContentHash> = HashSet::new();
        let mut pending: Vec<PendingChunk> = Vec::new();
        let mut pending_bytes = 0u64;
        let mut buf = Vec::with_capacity(chunk_size as usize);
        loop {
            buf.clear();
            src.by_ref()
                .take(u64::from(chunk_size))
                .read_to_end(&mut buf)?;
            if buf.is_empty() {
                break;
            }
            whole.update(&buf);
            let len = buf.len() as u64;
            total_len += len;
            let hash = ContentHash::of(&buf);
            chunks.push(hash);
            if seen.insert(hash) && !self.valid_part(&hash, len, true)? {
                let (path, mut file) = self.create_tmp_part()?;
                let guard = TempPartGuard::new(path);
                file.write_all(&buf)?;
                start_writeback(&file);
                pending.push(PendingChunk {
                    file,
                    guard,
                    hash,
                    len,
                });
                pending_bytes += len;
                if pending_bytes >= SYNC_BATCH_BYTES || pending.len() >= SYNC_BATCH_CHUNKS {
                    self.publish_chunks(&mut pending)?;
                    pending_bytes = 0;
                }
            }
            if len < u64::from(chunk_size) {
                break;
            }
        }
        self.publish_chunks(&mut pending)?;

        let file_hash = ContentHash::from_bytes(*whole.finalize().as_bytes());
        // Also for chunks that were already there: whoever linked them may not have synced the
        // directory yet, and the manifest must not become durable before they are.
        self.sync_chunk_shards(&chunks)?;
        failpoint::hit(failpoint::CHUNK_BEFORE_MANIFEST);

        let manifest = ChunkManifest {
            file_hash,
            total_len,
            chunk_size,
            chunks,
        };
        let deduped = self.publish_manifest(&manifest)?;
        failpoint::hit(failpoint::CHUNK_AFTER_MANIFEST);
        Ok(PutOutcome::stored(file_hash, total_len, deduped))
    }

    fn publish_chunks(&self, pending: &mut Vec<PendingChunk>) -> Result<()> {
        for chunk in pending.drain(..) {
            let PendingChunk {
                file,
                mut guard,
                hash,
                len,
            } = chunk;
            failpoint::hit(failpoint::CHUNK_TMP_PARTIAL);
            self.seal_tmp(file)?;
            self.link_tmp(
                &mut guard,
                &self.object_path(&hash),
                hash.as_bytes()[0],
                |existing| existing.len() == len,
            )?;
            // The complete shard set is synced before the manifest, independently
            // of any WAL group that might also need one of those directories.
            failpoint::hit(failpoint::CHUNK_LINKED);
        }
        Ok(())
    }

    /// Returns `true` if a usable manifest for the same file was already there.
    fn publish_manifest(&self, manifest: &ChunkManifest) -> Result<bool> {
        let hash = &manifest.file_hash;
        // A damaged manifest is replaced even if a single object makes it redundant: it blocks gc.
        let existed = match self.load_manifest(hash) {
            Ok(Some(m)) => {
                let reusable = self.reuse_manifest(hash, &m)?;
                if reusable && m.chunks != manifest.chunks {
                    self.sync_chunk_shards(&m.chunks)?;
                }
                reusable
            }
            Ok(None) => crate::cas::reusable_object(&self.object_path(hash))?,
            Err(_) => false,
        };
        if !existed {
            let (path, mut file) = self.create_tmp_part()?;
            let mut guard = TempPartGuard::new(path);
            let bytes = manifest.encode();
            file.write_all(&bytes)?;
            failpoint::hit(failpoint::CHUNK_MANIFEST_PARTIAL);
            self.seal_tmp(file)?;
            // Whatever has this name now is unusable, unless another writer was faster.
            self.link_tmp(
                &mut guard,
                &self.manifest_path(hash),
                hash.as_bytes()[0],
                |_| {
                    self.load_manifest(hash).is_ok_and(|manifest| {
                        manifest.is_some_and(|m| self.check_parts(&m, false).unwrap_or(false))
                    })
                },
            )?;
        }
        self.sync_shard(hash.as_bytes()[0])?;
        Ok(existed)
    }

    /// Whether any chunk manifest exists. Such a workspace cannot be converted back to v2.
    pub fn has_chunked_objects(&self) -> Result<bool> {
        Ok(!self.list_manifests()?.is_empty())
    }

    /// Hashes of all files that have a manifest, readable or not.
    pub(crate) fn list_manifests(&self) -> Result<Vec<ContentHash>> {
        let mut out = Vec::new();
        if !fsutil::is_real_dir(self.cas_dir())? {
            return Ok(out);
        }
        for shard in fs::read_dir(self.cas_dir())? {
            let shard = shard?;
            let is_shard = shard
                .file_name()
                .to_str()
                .is_some_and(|n| n.len() == 2 && n.bytes().all(|b| b.is_ascii_hexdigit()));
            if !is_shard || !shard.file_type()?.is_dir() {
                continue;
            }
            for entry in fs::read_dir(shard.path())? {
                let entry = entry?;
                if let Some(hash) = entry.file_name().to_str().and_then(manifest_name_hash)
                    && entry.file_type()?.is_file()
                {
                    out.push(hash);
                }
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// The chunks each manifest on disk refers to, `Err` for a manifest that cannot be read.
    pub(crate) fn chunk_references(&self) -> Result<Vec<(ContentHash, Result<ChunkManifest>)>> {
        Ok(self
            .list_manifests()?
            .into_iter()
            .map(|hash| {
                let manifest = self.load_manifest(&hash).and_then(|m| {
                    m.ok_or_else(|| damaged(&hash, "it disappeared while being read"))
                });
                (hash, manifest)
            })
            .collect())
    }
}

/// Parses `<64 hex>.chunks`.
fn manifest_name_hash(name: &str) -> Option<ContentHash> {
    let hex = name.strip_suffix(MANIFEST_SUFFIX)?;
    (hex.len() == 64)
        .then(|| ContentHash::from_str(hex).ok())
        .flatten()
}

fn manifest_path_in(cas_dir: &Path, hash: &ContentHash) -> PathBuf {
    let hex = hash.to_hex();
    cas_dir
        .join(&hex[..2])
        .join(format!("{hex}{MANIFEST_SUFFIX}"))
}

pub(crate) fn has_manifest_in(cas_dir: &Path, hash: &ContentHash) -> bool {
    fsutil::is_regular_file(&manifest_path_in(cas_dir, hash)).unwrap_or(false)
}

fn load_manifest_in(cas_dir: &Path, hash: &ContentHash) -> Result<Option<ChunkManifest>> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let mut file = match opts.open(manifest_path_in(cas_dir, hash)) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(EpochError::Io(e)),
    };
    if !file.metadata()?.is_file() {
        return Err(damaged(hash, "not a regular file"));
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    ChunkManifest::decode(&bytes, hash).map(Some)
}

fn open_meta(cas: &CasStore) -> Result<Option<MetaDb>> {
    let Some(state_dir) = cas.cas_dir().parent() else {
        return Ok(None);
    };
    let path = state_dir.join("meta.db");
    match MetaDb::open_read_only(&path) {
        Ok(db) => Ok(Some(db)),
        Err(EpochError::NotFound(_)) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Starts writing the file's pages out, so that the sync that follows has less to wait for.
fn start_writeback(file: &File) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // Only a hint: `sync_all` is what makes the data durable and reports errors.
        unsafe {
            libc::sync_file_range(file.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
}

/// Shared slot behind [`CasStore::large_files`].
pub(crate) type LargeFilesCell = Arc<std::sync::OnceLock<LargeFiles>>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas::CasConfig;
    use tempfile::TempDir;

    const CONFIG: CasConfig = CasConfig {
        large_file_threshold: 8,
        chunk_size: 4,
    };

    #[cfg(windows)]
    #[test]
    fn dedup_reprotects_chunks_and_manifest_but_read_checks_do_not() {
        let (dir, cas) = v3();
        let data = b"aaaabbbbaaaadd";
        let source = dir.path().join("input");
        fs::write(&source, data).unwrap();
        let hash = cas.put_bytes(data).unwrap().hash;
        let paths = [
            cas.object_path(&ContentHash::of(b"aaaa")),
            cas.manifest_path(&hash),
        ];
        let readonly = |p: &PathBuf| fs::metadata(p).unwrap().permissions().readonly();
        for hinted in [false, true] {
            for p in &paths {
                assert!(readonly(p));
                fsutil::set_path_mode(p, 0o644).unwrap();
            }
            let outside = dir.path().join(format!("outside-{hinted}"));
            fs::hard_link(&paths[0], &outside).unwrap();
            assert!(cas.is_complete(&hash));
            assert!(paths.iter().all(|p| !readonly(p)));
            let out = if hinted {
                cas.put_file_with_hint(&source, Some((hash, data.len() as u64)))
                    .unwrap()
            } else {
                cas.put_bytes(data).unwrap()
            };
            assert!(out.deduped);
            assert!(paths.iter().all(readonly));
            assert!(!readonly(&outside));
            fs::write(outside, b"edit").unwrap();
            assert_eq!(cas.get(&hash).unwrap(), data);
        }
    }

    #[test]
    fn successful_chunk_sync_does_not_enqueue_a_redundant_group_sync() {
        let (_dir, cas) = v3();
        cas.put_bytes(b"aaaabbbbaaaadd").unwrap();
        let chunk = cas.object_path(&ContentHash::of(b"aaaa"));
        fsutil::FAIL_DIR_SYNC.set(Some(chunk.parent().unwrap().to_owned()));
        let group = cas.sync_dirty_shards();
        fsutil::FAIL_DIR_SYNC.set(None);
        group.unwrap();
    }

    #[test]
    fn hinted_manifest_reuse_syncs_visible_chunks_before_returning() {
        let (dir, cas) = v3();
        let data = b"aaaabbbbaaaadd";
        let out = cas.put_bytes(data).unwrap();
        let part = cas.object_path(&ContentHash::of(b"aaaa"));
        assert_ne!(part.parent(), cas.manifest_path(&out.hash).parent());
        // The existing manifest can be older than a replacement for a missing part.
        let absent = dir.path().join("no-source-needed");
        let hint = Some((out.hash, out.size));
        fsutil::FAIL_DIR_SYNC.set(Some(part.parent().unwrap().to_owned()));
        let reuse = cas.put_file_with_hint(&absent, hint);
        fsutil::FAIL_DIR_SYNC.set(None);
        assert!(reuse.is_err());
        assert!(cas.put_file_with_hint(&absent, hint).unwrap().deduped);
    }

    #[test]
    fn repeated_chunks_still_check_the_short_tail_and_missing_parts() {
        let (_dir, cas) = v3();
        let data = b"aaaaaaaaaaaaaa";
        let hash = cas.put_bytes(data).unwrap().hash;
        assert!(cas.is_complete(&hash));
        assert_eq!(cas.get(&hash).unwrap(), data);
        let mut manifest = cas.load_manifest(&hash).unwrap().unwrap();
        *manifest.chunks.last_mut().unwrap() = manifest.chunks[0];
        let path = cas.manifest_path(&hash);
        fsutil::set_path_mode(&path, 0o600).unwrap();
        fs::write(&path, manifest.encode()).unwrap();
        assert!(!cas.is_complete(&hash));
        assert!(cas.get(&hash).is_err());
        cas.put_bytes(data).unwrap();
        assert!(cas.is_complete(&hash));
        assert_eq!(cas.get(&hash).unwrap(), data);
    }

    fn v3() -> (TempDir, CasStore) {
        let dir = tempfile::tempdir().unwrap();
        MetaDb::open(dir.path().join("meta.db"))
            .unwrap()
            .upgrade_schema_to_v3(0)
            .unwrap();
        let cas = CasStore::open(dir.path(), CONFIG).unwrap();
        (dir, cas)
    }

    /// Paths of all files below `cas/`, relative to it.
    fn files(cas: &CasStore) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for shard in fs::read_dir(cas.cas_dir()).unwrap() {
            for entry in fs::read_dir(shard.unwrap().path()).unwrap() {
                out.insert(entry.unwrap().file_name().into_string().unwrap());
            }
        }
        out
    }

    fn overwrite(path: &Path, bytes: &[u8]) {
        fsutil::remove_if_exists(path).unwrap();
        fs::write(path, bytes).unwrap();
    }

    #[test]
    fn large_content_round_trips_and_keeps_the_whole_file_hash() {
        let (dir, cas) = v3();
        for data in [
            &b"123456789"[..],
            b"0123456789ab",
            b"aaaaaaaaaaaaaaaaaaaa",
            b"aaaabbbbaaaabbbbc",
        ] {
            let path = dir.path().join("src");
            fs::write(&path, data).unwrap();
            let out = cas.put_file(&path).unwrap();
            assert!(out.stored && !out.deduped);
            assert_eq!(
                (out.hash, out.size),
                (ContentHash::of(data), data.len() as u64)
            );
            assert!(!cas.has_single(&out.hash) && cas.contains(&out.hash));
            assert!(cas.is_complete(&out.hash) && cas.verify(&out.hash).unwrap());
            assert_eq!(cas.get(&out.hash).unwrap(), data);
            let mut file = cas.open_object(&out.hash).unwrap();
            file.seek(SeekFrom::Start(3)).unwrap();
            let mut tail = Vec::new();
            file.read_to_end(&mut tail).unwrap();
            assert_eq!(tail, &data[3..]);

            assert!(cas.put_bytes(data).unwrap().deduped);
            let hint = Some((out.hash, out.size));
            assert!(cas.put_file_with_hint(&path, hint).unwrap().deduped);
        }
        assert_eq!(fs::read_dir(cas.tmp_dir()).unwrap().count(), 0);
    }

    #[test]
    fn content_up_to_the_threshold_stays_a_single_object() {
        let (_dir, cas) = v3();
        let out = cas.put_bytes(b"12345678").unwrap();
        assert!(cas.has_single(&out.hash) && !cas.has_chunked_objects().unwrap());
        assert_eq!(files(&cas).len(), 1);
    }

    #[test]
    fn v2_workspace_and_missing_database_still_only_hash_large_content() {
        for with_db in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            if with_db {
                MetaDb::open(dir.path().join("meta.db")).unwrap();
            }
            let cas = CasStore::open(dir.path(), CONFIG).unwrap();
            let out = cas.put_bytes(b"123456789").unwrap();
            assert!(!out.stored && !cas.contains(&out.hash));
            assert_eq!(out.hash, ContentHash::of(b"123456789"));
            assert!(files(&cas).is_empty());
            assert!(cas.is_never_stored(&out.hash, 9));
        }
    }

    #[test]
    fn appending_adds_only_the_last_chunk_and_a_manifest() {
        let (_dir, cas) = v3();
        cas.put_bytes(b"aaaabbbbccccdd").unwrap();
        let before = files(&cas);
        let out = cas.put_bytes(b"aaaabbbbccccddE").unwrap();
        let added: Vec<String> = files(&cas).difference(&before).cloned().collect();
        let mut expected = vec![
            ContentHash::of(b"ddE").to_hex(),
            format!("{}{MANIFEST_SUFFIX}", out.hash.to_hex()),
        ];
        expected.sort();
        assert_eq!(added, expected);
    }

    #[test]
    fn missing_and_damaged_parts_are_errors_but_never_not_found() {
        let (_dir, cas) = v3();
        let data = b"aaaabbbbccccdd";
        let hash = cas.put_bytes(data).unwrap().hash;
        let chunk = cas.object_path(&ContentHash::of(b"bbbb"));
        let manifest = cas.manifest_path(&hash);
        for path in [&chunk, &manifest] {
            assert!(fs::metadata(path).unwrap().permissions().readonly());
        }
        let good = fs::read(&manifest).unwrap();
        let storage_error = |cas: &CasStore| {
            assert!(cas.contains(&hash), "a broken file is not an absent one");
            for err in [
                cas.get(&hash).unwrap_err(),
                cas.open_object(&hash).unwrap_err(),
                cas.verify(&hash).unwrap_err(),
            ] {
                assert!(
                    !matches!(err, EpochError::NotFound(_)),
                    "must not look absent: {err}"
                );
            }
        };

        // Same length, so only reading the content can tell.
        overwrite(&chunk, b"bbbX");
        assert!(cas.is_complete(&hash));
        storage_error(&cas);
        overwrite(&chunk, b"bbb");
        assert!(!cas.is_complete(&hash));
        storage_error(&cas);
        fs::remove_file(&chunk).unwrap();
        assert!(!cas.is_complete(&hash));
        storage_error(&cas);
        // Storing the content again repairs it.
        assert!(cas.put_bytes(data).unwrap().stored);
        assert_eq!(cas.get(&hash).unwrap(), data);

        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 1;
            assert!(ChunkManifest::decode(&bad, &hash).is_err(), "byte {at}");
            assert!(ChunkManifest::decode(&good[..at], &hash).is_err());
        }
        overwrite(&manifest, &good[..40]);
        fsutil::set_path_mode(&manifest, 0o400).unwrap();
        assert!(!cas.is_complete(&hash));
        storage_error(&cas);
        assert!(!cas.put_bytes(data).unwrap().deduped);
        assert!(fs::metadata(&manifest).unwrap().permissions().readonly());
        assert_eq!(cas.get(&hash).unwrap(), data);
        assert_eq!(fs::read(&manifest).unwrap(), good);
    }

    #[test]
    fn manifest_of_a_newer_version_asks_for_an_upgrade() {
        let (_dir, cas) = v3();
        let hash = cas.put_bytes(b"aaaabbbbc").unwrap().hash;
        let bytes = fs::read(cas.manifest_path(&hash)).unwrap();
        for (at, value) in [(8, 2), (10, 9)] {
            let body_len = bytes.len() - HASH_LEN;
            let mut newer = bytes[..body_len].to_vec();
            newer[at] = value;
            let sum = ContentHash::of(&newer);
            newer.extend_from_slice(sum.as_bytes());
            let err = ChunkManifest::decode(&newer, &hash)
                .unwrap_err()
                .to_string();
            assert!(err.contains("upgrade"), "{err}");
        }
    }

    #[test]
    fn limit_leaves_out_larger_files_and_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = MetaDb::open(dir.path().join("meta.db")).unwrap();
        db.upgrade_schema_to_v3(0).unwrap();
        assert!(db.set_large_file_limit(Some(10)).is_err());
        let limit = crate::cas::DEFAULT_LARGE_FILE_THRESHOLD;
        db.set_large_file_limit(Some(limit)).unwrap();
        let cas = CasStore::open(dir.path(), CONFIG).unwrap();
        assert!(cas.stores_size(limit).unwrap() && !cas.stores_size(limit + 1).unwrap());

        let path = dir.path().join("sparse");
        File::create(&path).unwrap().set_len(limit + 1).unwrap();
        let out = cas.put_file(&path).unwrap();
        assert!(!out.stored && !cas.contains(&out.hash));
        // Nothing says yet that this was intended.
        assert!(!cas.is_never_stored(&out.hash, out.size));

        db.set_large_file_limit(None).unwrap();
        let cas = CasStore::open(dir.path(), CONFIG).unwrap();
        assert!(cas.put_file(&path).unwrap().stored);
    }

    #[test]
    fn concurrent_writers_of_overlapping_content_all_succeed() {
        let (_dir, cas) = v3();
        std::thread::scope(|s| {
            for i in 0..8u8 {
                let cas = &cas;
                s.spawn(move || {
                    for round in 0..20u8 {
                        let mut data = b"aaaabbbbccccdddd".to_vec();
                        data.push(b'0' + (i + round) % 5);
                        let out = cas.put_bytes(&data).unwrap();
                        assert_eq!(cas.get(&out.hash).unwrap(), data);
                    }
                });
            }
        });
        assert_eq!(fs::read_dir(cas.tmp_dir()).unwrap().count(), 0);
    }
}
