//! Snapshots of `meta.db`, cutting the v3 log at a snapshot, and rebuilding `meta.db` from one.
//!
//! At any time there are two complete copies of the workspace metadata: `meta.db`, and the snapshot
//! named in the `MANIFEST` together with the segments after it. `docs/format-v3.md` section 4 has the
//! argument for each step.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::failpoint;
use crate::fsutil;
use crate::model::{BranchId, ContentHash, EpochError, Result, Seq, TxId};

use super::frame::{FrameCodec, FrameKind, FrameSeq, LogId, SegmentId, TailState};
use super::journal::{Journal, PrepareIntent, acquire_commit_lock, acquire_state_lock};
use super::migrate::find_backup;
use super::recovery::{clean_unmount_seal_evidence, touch_needs_sync};
use super::repair::{Salvage, WalRebuildReport, detect_wal_damage, find_gaps, salvage_frames};
use super::segment::{
    FileDigest, LogLayout, Manifest, ManifestState, SEGMENT_HEADER_LEN, Seal, SegmentHeader,
    SnapshotRef, scan_log, scan_sealed, segment_name, v3_dir,
};
use super::sqlite::{MetaDb, ReadsetGapReason, is_newer_version_error, newer_version_error};

const SNAPSHOT_MAGIC: [u8; 8] = *b"EPOCHSNP";
const FORMAT: u32 = 3;
const SNAPSHOT_HEADER_LEN: usize = 160;
const HEADER_CRC_AT: usize = SNAPSHOT_HEADER_LEN - 4;
#[cfg(unix)]
const FILE_MODE: u32 = 0o600;
const DIR_MODE: u32 = 0o700;
const BUF_LEN: usize = 256 * 1024;
/// Copies in the making. They hold no unique data and are deleted when found.
const COPY_TMP: &str = "snapshot-db.tmp";
const SNAP_TMP: &str = "snapshot.tmp";
const REBUILD_TMP: &str = "meta.db.rebuild";
const MAX_LISTED: usize = 20;
/// An unmount does not cut a log shorter than this.
const MIN_CUT_LEN: u64 = 1024 * 1024;

/// Held while a snapshot, a rebuild, or a migration runs.
///
/// Order: `snapshot.lock`, engine locks, `journal`, `commit.lock`. It is only ever tried, so taking it
/// while holding a later lock cannot deadlock.
#[derive(Debug)]
pub(super) struct SnapshotLock {
    _file: File,
}

impl SnapshotLock {
    /// `None` if another process holds it.
    pub(super) fn try_acquire(state_dir: &Path) -> Result<Option<Self>> {
        let wal_dir = state_dir.join("wal");
        fsutil::ensure_private_dir(&wal_dir, DIR_MODE)?;
        match acquire_state_lock(&wal_dir.join("snapshot.lock"), &wal_dir) {
            Ok(file) => Ok(Some(Self { _file: file })),
            Err(EpochError::Conflict(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

/// What a finished snapshot did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotReport {
    pub cut_seq: Seq,
    pub snapshot_bytes: u64,
    pub removed_segments: usize,
    pub removed_segment_bytes: u64,
    pub duration_ms: u64,
}

/// A snapshot whose cut has been made, see [`Journal::begin_snapshot`].
#[derive(Debug)]
pub struct SnapshotJob {
    state_dir: PathBuf,
    _lock: SnapshotLock,
    manifest: Manifest,
    cut_seq: Seq,
    next_tx: TxId,
    next_frame_seq: FrameSeq,
    oldest_gen: u64,
}

impl SnapshotJob {
    /// `header` belongs to the first segment that the snapshot does not cover.
    pub(super) fn new(
        state_dir: &Path,
        lock: SnapshotLock,
        manifest: Manifest,
        header: &SegmentHeader,
    ) -> Self {
        Self {
            state_dir: state_dir.to_path_buf(),
            _lock: lock,
            manifest,
            cut_seq: header.first_event_seq - 1,
            next_tx: header.first_tx,
            next_frame_seq: header.first_frame_seq,
            oldest_gen: header.id.generation,
        }
    }

    /// Writes the snapshot, makes it the start of the log, and deletes the segments before the cut.
    ///
    /// Takes `commit.lock` only to replace the `MANIFEST`. On error the old state stays valid.
    pub fn run(self) -> Result<SnapshotReport> {
        let start = Instant::now();
        let state_dir = &self.state_dir;
        clean_unreferenced(state_dir, &self.manifest)?;

        // The segments are the only other copy of these events, so look at them before deleting.
        for generation in self.manifest.oldest_gen..self.oldest_gen {
            let id = SegmentId {
                log_id: self.manifest.log_id,
                generation,
            };
            scan_sealed(state_dir, &SegmentHeader::read(state_dir, id)?)?;
        }
        let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
        let snapshot = write_snapshot(
            state_dir,
            &db,
            self.manifest.log_id,
            self.manifest.epoch + 1,
            self.cut_seq,
            self.next_tx - 1,
        )?;
        drop(db);

        make_durable(state_dir, &snapshot)?;

        let old = &self.manifest;
        {
            let _commit_lock = acquire_commit_lock(state_dir)?;
            if Manifest::read(state_dir)?.as_ref() != Some(old) {
                return Err(EpochError::Conflict(
                    "the log changed while a snapshot was taken; nothing was changed".into(),
                ));
            }
            let mut new = old.clone();
            new.snapshot = snapshot.clone();
            new.next_tx = self.next_tx;
            new.next_frame_seq = self.next_frame_seq;
            new.oldest_gen = self.oldest_gen;
            new.replace(state_dir)?;
        }
        failpoint::hit(failpoint::SNAPSHOT_COMMITTED);

        let mut removed_segment_bytes = 0;
        let dir = v3_dir(state_dir);
        for generation in old.oldest_gen..self.oldest_gen {
            let path = dir.join(segment_name(generation));
            removed_segment_bytes += fs::metadata(&path).map_or(0, |m| m.len());
            fsutil::remove_if_exists(&path)?;
            failpoint::hit(failpoint::SNAPSHOT_MID_DELETE);
        }
        fsutil::remove_if_exists(&dir.join(&old.snapshot.file))?;
        fsutil::fsync_dir(&dir)?;
        Ok(SnapshotReport {
            cut_seq: self.cut_seq,
            snapshot_bytes: snapshot.digest.len,
            removed_segments: usize::try_from(self.oldest_gen - old.oldest_gen)
                .unwrap_or(usize::MAX),
            removed_segment_bytes,
            duration_ms: u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
        })
    }
}

fn snapshot_name(epoch: u64) -> String {
    format!("snap-{epoch:020}.snap")
}

/// Deletes files in `wal/v3` that `manifest` does not refer to. Needs `snapshot.lock`, because a
/// snapshot in progress has such files too.
pub(super) fn clean_unreferenced(state_dir: &Path, manifest: &Manifest) -> Result<()> {
    let dir = v3_dir(state_dir);
    let oldest = segment_name(manifest.oldest_gen);
    for entry in fs::read_dir(&dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        let obsolete = name == COPY_TMP
            || name.starts_with(&format!("{COPY_TMP}-"))
            || name == SNAP_TMP
            || name.starts_with(".MANIFEST.tmp.")
            || (name.starts_with("snap-") && name != manifest.snapshot.file)
            // Fixed-width numbers, so names compare like generations.
            || (name.starts_with("seg-") && name.ends_with(".wal") && name < oldest.as_str());
        if obsolete {
            fsutil::remove_if_exists(&dir.join(name))?;
        }
    }
    fsutil::remove_if_exists(&state_dir.join(REBUILD_TMP))
}

/// Copies `db`, checks the copy, and stores it compressed as the snapshot of `epoch`.
pub(super) fn write_snapshot(
    state_dir: &Path,
    db: &MetaDb,
    log_id: LogId,
    epoch: u64,
    cut_seq: Seq,
    cut_tx: TxId,
) -> Result<SnapshotRef> {
    let dir = v3_dir(state_dir);
    let copy = dir.join(COPY_TMP);
    let tmp = dir.join(SNAP_TMP);
    fsutil::remove_if_exists(&copy)?;
    fsutil::remove_if_exists(&tmp)?;
    let res = (|| {
        db.vacuum_into(&copy)?;
        failpoint::hit(failpoint::SNAPSHOT_COPIED);
        {
            let copied = MetaDb::open_read_only_offline(&copy)?;
            let max_seq = copied.max_seq()?.unwrap_or(0);
            let mut problems = metadata_problems(&copied)?;
            if max_seq < cut_seq {
                problems.push(format!("events end at seq {max_seq}, expected {cut_seq}"));
            }
            if !problems.is_empty() {
                return Err(EpochError::Storage(format!(
                    "meta.db is inconsistent, no snapshot was taken: {}",
                    problems.join("; ")
                )));
            }
        }
        let file = snapshot_name(epoch);
        let header = compress(&copy, &tmp, log_id, epoch, cut_seq)?;
        // Read back what is on disk before any segment is given up for it.
        decompress(&tmp, &mut std::io::sink(), &header)?;
        let digest = FileDigest::of(&tmp)?;
        failpoint::hit(failpoint::SNAPSHOT_FILE_WRITTEN);
        fs::rename(&tmp, dir.join(&file))?;
        fsutil::fsync_dir(&dir)?;
        failpoint::hit(failpoint::SNAPSHOT_FILE_READY);
        Ok(SnapshotRef {
            file,
            digest,
            cut_seq,
            cut_tx,
        })
    })();
    let _ = fsutil::remove_if_exists(&copy);
    if res.is_err() {
        let _ = fsutil::remove_if_exists(&tmp);
    }
    res
}

/// Structural checks that need no other file: SQLite integrity, events without holes, branch roots.
pub(super) fn metadata_problems(db: &MetaDb) -> Result<Vec<String>> {
    let mut problems = Vec::new();
    let mut stmt = db
        .conn()
        .prepare(&format!("PRAGMA integrity_check({MAX_LISTED})"))?;
    for row in stmt.query_map([], |r| r.get::<_, String>(0))? {
        let msg = row?;
        if msg != "ok" {
            problems.push(format!("meta.db integrity check: {msg}"));
        }
    }
    if !problems.is_empty() {
        return Ok(problems);
    }
    // Event seqs are assigned without holes, so a hole is a lost event.
    let mut stmt = db.conn().prepare(
        "SELECT prev + 1, seq - 1 FROM (SELECT seq, LAG(seq, 1, 0) OVER (ORDER BY seq) AS prev FROM events) WHERE seq <> prev + 1 LIMIT ?1",
    )?;
    for row in stmt.query_map([MAX_LISTED as i64], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
    })? {
        let (from, to) = row?;
        problems.push(format!("meta.db has no events for seq {from}..={to}"));
    }
    let mut stmt = db.conn().prepare(
        "SELECT DISTINCT branch_id FROM events WHERE branch_id <> 'main' AND branch_id NOT IN (SELECT branch_id FROM branches)",
    )?;
    for row in stmt.query_map([], |r| r.get::<_, String>(0))? {
        problems.push(format!("branch '{}' has events but no record", row?));
    }
    for b in db.list_branches()? {
        if b.branch_id.as_str() != "main" && db.compute_tree_root(&b.branch_id)? != b.head_tree_root
        {
            problems.push(format!(
                "file tree of branch '{}' does not match its recorded root",
                b.branch_id
            ));
        }
    }
    Ok(problems)
}

struct SnapshotHeader {
    log_id: LogId,
    epoch: u64,
    cut_seq: Seq,
    raw: FileDigest,
    packed: FileDigest,
}

impl SnapshotHeader {
    fn encode(&self) -> [u8; SNAPSHOT_HEADER_LEN] {
        let mut buf = Vec::with_capacity(SNAPSHOT_HEADER_LEN);
        buf.extend_from_slice(&SNAPSHOT_MAGIC);
        buf.extend_from_slice(&FORMAT.to_le_bytes());
        buf.extend_from_slice(&(SNAPSHOT_HEADER_LEN as u32).to_le_bytes());
        buf.extend_from_slice(&self.log_id.0);
        for v in [self.epoch, self.cut_seq, self.raw.len, self.packed.len] {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf.extend_from_slice(self.raw.blake3.as_bytes());
        buf.extend_from_slice(self.packed.blake3.as_bytes());
        buf.resize(HEADER_CRC_AT, 0);
        buf.extend_from_slice(&crc32c::crc32c(&buf).to_le_bytes());
        buf.try_into().expect("header length")
    }

    fn read(file: &mut File) -> Result<Self> {
        let damaged = || EpochError::Storage("snapshot has a damaged header".into());
        let mut buf = [0u8; SNAPSHOT_HEADER_LEN];
        file.seek(SeekFrom::Start(0))?;
        match file.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Err(damaged()),
            Err(e) => return Err(EpochError::Io(e)),
        }
        let u32_at = |at: usize| u32::from_le_bytes(buf[at..at + 4].try_into().expect("4 bytes"));
        let u64_at = |at: usize| u64::from_le_bytes(buf[at..at + 8].try_into().expect("8 bytes"));
        let hash_at =
            |at: usize| ContentHash::from_bytes(buf[at..at + 32].try_into().expect("32 bytes"));
        if buf[0..8] != SNAPSHOT_MAGIC
            || u32_at(HEADER_CRC_AT) != crc32c::crc32c(&buf[..HEADER_CRC_AT])
        {
            return Err(damaged());
        }
        if u32_at(8) != FORMAT || u32_at(12) as usize != SNAPSHOT_HEADER_LEN {
            return Err(newer_version_error("the snapshot of this workspace"));
        }
        Ok(Self {
            log_id: LogId(buf[16..32].try_into().expect("16 bytes")),
            epoch: u64_at(32),
            cut_seq: u64_at(40),
            raw: FileDigest {
                len: u64_at(48),
                blake3: hash_at(64),
            },
            packed: FileDigest {
                len: u64_at(56),
                blake3: hash_at(96),
            },
        })
    }
}

/// Writer or reader adapter that hashes what passes through.
struct Hashing<T> {
    inner: T,
    hasher: blake3::Hasher,
    len: u64,
}

impl<T> Hashing<T> {
    fn new(inner: T) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
            len: 0,
        }
    }

    fn digest(&self) -> FileDigest {
        FileDigest {
            len: self.len,
            blake3: ContentHash::from_bytes(*self.hasher.finalize().as_bytes()),
        }
    }

    fn add(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
        self.len += bytes.len() as u64;
    }
}

impl<T: Write> Write for Hashing<T> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.add(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<T: Read> Read for Hashing<T> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.add(&buf[..n]);
        Ok(n)
    }
}

fn create_private(path: &Path) -> Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(FILE_MODE);
    }
    Ok(opts.open(path)?)
}

fn copy_all(from: &mut impl Read, to: &mut impl Write) -> Result<()> {
    let mut buf = vec![0u8; BUF_LEN];
    loop {
        match from.read(&mut buf)? {
            0 => return Ok(()),
            n => to.write_all(&buf[..n])?,
        }
    }
}

fn compress(
    raw: &Path,
    dst: &Path,
    log_id: LogId,
    epoch: u64,
    cut_seq: Seq,
) -> Result<SnapshotHeader> {
    let mut file = create_private(dst)?;
    file.write_all(&[0u8; SNAPSHOT_HEADER_LEN])?;
    let mut src = Hashing::new(File::open(raw)?);
    let mut packer = ZlibEncoder::new(
        Hashing::new(std::io::BufWriter::with_capacity(BUF_LEN, file)),
        Compression::new(6),
    );
    copy_all(&mut src, &mut packer)?;
    let out = packer.finish()?;
    let header = SnapshotHeader {
        log_id,
        epoch,
        cut_seq,
        raw: src.digest(),
        packed: out.digest(),
    };
    let mut file = out
        .inner
        .into_inner()
        .map_err(|e| EpochError::Io(e.into_error()))?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header.encode())?;
    file.sync_all()?;
    Ok(header)
}

/// Unpacks `path` into `out`, checking both digests.
fn decompress(path: &Path, out: &mut impl Write, header: &SnapshotHeader) -> Result<()> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(SNAPSHOT_HEADER_LEN as u64))?;
    let mut unpacker = ZlibDecoder::new(Hashing::new(file));
    let mut raw = Hashing::new(out);
    let damaged = || EpochError::Storage("snapshot is damaged".into());
    copy_all(&mut unpacker, &mut raw).map_err(|e| match e {
        EpochError::Io(io)
            if matches!(
                io.kind(),
                ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::UnexpectedEof
            ) =>
        {
            damaged()
        }
        other => other,
    })?;
    raw.flush()?;
    if raw.digest() != header.raw || unpacker.get_ref().digest() != header.packed {
        return Err(damaged());
    }
    Ok(())
}

/// Checks that the snapshot named in `manifest` is the file it should be.
pub(super) fn verify_snapshot(state_dir: &Path, manifest: &Manifest) -> Result<()> {
    let path = v3_dir(state_dir).join(&manifest.snapshot.file);
    if !fsutil::is_regular_file(&path)? {
        return Err(EpochError::Storage("snapshot is missing".into()));
    }
    let header = SnapshotHeader::read(&mut File::open(&path)?)?;
    if header.log_id != manifest.log_id
        || header.cut_seq != manifest.snapshot.cut_seq
        || snapshot_name(header.epoch) != manifest.snapshot.file
        || FileDigest::of(&path)? != manifest.snapshot.digest
    {
        return Err(EpochError::Storage(
            "snapshot does not match the MANIFEST".into(),
        ));
    }
    Ok(())
}

/// Opens `meta.db` of a v3 workspace, first rebuilding it if it is missing or older than the snapshot.
///
/// A damaged `meta.db` is not replaced here: it may hold data that can still be saved, so that is left
/// to `fsck`. Needs `commit.lock`.
pub(super) fn meta_db_or_rebuild(
    state_dir: &Path,
    manifest: Manifest,
    own_branch: Option<&BranchId>,
) -> Result<(MetaDb, Manifest)> {
    let path = state_dir.join("meta.db");
    let reason = if fsutil::is_regular_file(&path)? {
        let db = MetaDb::open(&path)?;
        let max_seq = db.max_seq()?.unwrap_or(0);
        if max_seq >= manifest.snapshot.cut_seq {
            if let Some(_lock) = SnapshotLock::try_acquire(state_dir)? {
                clean_unreferenced(state_dir, &manifest)?;
            }
            return Ok((db, manifest));
        }
        "ends before the start of the log"
    } else {
        "is missing"
    };
    let manifest = rebuild_meta_db(state_dir, manifest, own_branch)?;
    eprintln!(
        "epochfs: warning: meta.db {reason}; rebuilt it from the snapshot and the log. ReadSet records and claims made after seq {} are lost",
        manifest.snapshot.cut_seq
    );
    Ok((MetaDb::open(&path)?, manifest))
}

/// Replaces `meta.db` by the snapshot plus the segments after it. Needs `commit.lock` and that no
/// other process uses the workspace. What is left of the old database is kept in `recovery/`.
pub(super) fn rebuild_meta_db(
    state_dir: &Path,
    manifest: Manifest,
    own_branch: Option<&BranchId>,
) -> Result<Manifest> {
    let busy = || {
        EpochError::Conflict(
            "meta.db must be rebuilt, but another process uses this workspace; unmount all branches first"
                .into(),
        )
    };
    let _lock = SnapshotLock::try_acquire(state_dir)?.ok_or_else(busy)?;
    if Journal::other_lock_held(state_dir, own_branch)? {
        return Err(busy());
    }
    clean_unreferenced(state_dir, &manifest)?;
    verify_snapshot(state_dir, &manifest)?;

    let tmp = state_dir.join(REBUILD_TMP);
    let snap = v3_dir(state_dir).join(&manifest.snapshot.file);
    let header = SnapshotHeader::read(&mut File::open(&snap)?)?;
    let mut out = create_private(&tmp)?;
    decompress(&snap, &mut out, &header)?;
    drop(out);

    let mut db = MetaDb::open(&tmp)?;
    let scan = scan_log(state_dir, db.max_seq()?, None)?
        .ok_or_else(|| EpochError::Storage("the log is missing".into()))?;
    if let TailState::Corrupt { offset, reason } = scan.tail.tail {
        return Err(EpochError::Storage(format!(
            "meta.db cannot be rebuilt: the log is damaged at offset {offset} ({reason:?})"
        )));
    }
    for report in scan.reports() {
        db.apply_committed(report)?;
    }
    let problems = metadata_problems(&db)?;
    if !problems.is_empty() {
        return Err(EpochError::Storage(format!(
            "the rebuilt meta.db is inconsistent, the old one was left in place: {}",
            problems.join("; ")
        )));
    }
    let (cut, max_seq) = (manifest.snapshot.cut_seq, db.max_seq()?.unwrap_or(0));
    db.durable_tx(|tx| {
        tx.execute(
            "INSERT INTO readset_gaps (branch_id, start_seq, end_seq, start_ns, end_ns, reason) \
             SELECT b.branch_id, ?1, ?2, COALESCE((SELECT timestamp_ns FROM events WHERE seq = ?1), 0), ?3, ?4 \
             FROM (SELECT 'main' AS branch_id UNION SELECT branch_id FROM branches) b",
            params![
                i64::try_from(cut).unwrap_or(i64::MAX),
                i64::try_from(max_seq).unwrap_or(i64::MAX),
                fsutil::now_unix_ns(),
                ReadsetGapReason::RebuiltFromSnapshot.as_str()
            ],
        )?;
        Ok(())
    })?;
    db.checkpoint_wal_truncate()?;
    drop(db);
    fsutil::sync_existing_file(&tmp)?;
    failpoint::hit(failpoint::REBUILD_DB_READY);

    let mut manifest = manifest;
    manifest.db_generation += 1;
    let manifest = manifest.replace(state_dir)?;
    move_meta_db_away(state_dir)?;
    failpoint::hit(failpoint::REBUILD_DB_MOVED);
    fs::rename(&tmp, state_dir.join("meta.db"))?;
    failpoint::hit(failpoint::REBUILD_DB_INSTALLED);
    fsutil::fsync_dir(state_dir)?;
    Ok(manifest)
}

/// Moves `meta.db` and its SQLite files into `recovery/`. The `-wal` goes first: left behind, it would
/// be applied to the database that takes the place of the old one.
pub(super) fn move_meta_db_away(state_dir: &Path) -> Result<()> {
    let rec_dir = state_dir.join("recovery");
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let dir = rec_dir.join(format!("meta-db-{}", fsutil::now_unix_ns()));
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    for name in ["meta.db-wal", "meta.db-shm", "meta.db"] {
        match fs::rename(state_dir.join(name), dir.join(name)) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(EpochError::Io(e)),
        }
    }
    fsutil::fsync_dir(&dir)?;
    fsutil::fsync_dir(&rec_dir)?;
    fsutil::fsync_dir(state_dir)
}

/// Recreates a lost or damaged `MANIFEST` from a snapshot that verifies and the segments after it.
/// Needs `commit.lock`; `Err` if no snapshot fits the segments on disk.
pub(super) fn rebuild_manifest(state_dir: &Path) -> Result<Manifest> {
    let dir = v3_dir(state_dir);
    let mut candidates = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let name = entry?.file_name();
        if let Some(name) = name.to_str().filter(|n| n.starts_with("snap-")) {
            candidates.push(name.to_owned());
        }
    }
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    for file in candidates {
        let path = dir.join(&file);
        let Ok(header) = SnapshotHeader::read(&mut File::open(&path)?) else {
            continue;
        };
        if snapshot_name(header.epoch) != file
            || decompress(&path, &mut std::io::sink(), &header).is_err()
        {
            continue;
        }
        let Some(first) = segment_after(state_dir, header.log_id, header.cut_seq)? else {
            continue;
        };
        let snapshot = SnapshotRef {
            file,
            digest: FileDigest::of(&path)?,
            cut_seq: header.cut_seq,
            cut_tx: first.first_tx - 1,
        };
        let mut manifest = Manifest::new(header.log_id, snapshot, ManifestState::Active);
        manifest.epoch = header.epoch + 1;
        manifest.next_frame_seq = first.first_frame_seq;
        manifest.oldest_gen = first.id.generation;
        manifest.v2 = find_backup(state_dir);
        manifest.write(state_dir)?;
        return Ok(manifest);
    }
    Err(EpochError::Storage(
        "wal/v3/MANIFEST cannot be rebuilt: no intact snapshot continues into the log segments"
            .into(),
    ))
}

fn segment_after(state_dir: &Path, log_id: LogId, cut_seq: Seq) -> Result<Option<SegmentHeader>> {
    let mut found: Option<SegmentHeader> = None;
    for entry in fs::read_dir(v3_dir(state_dir))? {
        let name = entry?.file_name();
        let Some(generation) = name
            .to_str()
            .and_then(|n| n.strip_prefix("seg-")?.strip_suffix(".wal")?.parse().ok())
        else {
            continue;
        };
        let id = SegmentId { log_id, generation };
        // Several segments start at the same event if the ones between hold none; take the first.
        if let Ok(h) = SegmentHeader::read(state_dir, id)
            && h.first_event_seq == cut_seq + 1
            && found
                .as_ref()
                .is_none_or(|f| h.id.generation < f.id.generation)
        {
            found = Some(h);
        }
    }
    Ok(found)
}

/// Layout check for callers that only work on a settled v3 workspace.
pub(super) fn active_manifest(state_dir: &Path) -> Result<Option<Manifest>> {
    match LogLayout::read(state_dir)? {
        LogLayout::V3(m) => Ok(Some(*m)),
        _ => Ok(None),
    }
}

/// Replaces a damaged v3 log by a snapshot of `meta.db` and an empty segment, or lists in
/// `report.gaps` what `meta.db` cannot vouch for and changes nothing.
///
/// Needs `commit.lock` and that no branch is mounted. The old files are kept in `recovery/`.
pub(super) fn rebuild_log(
    state_dir: &Path,
    mut report: WalRebuildReport,
) -> Result<WalRebuildReport> {
    let _lock = SnapshotLock::try_acquire(state_dir)?.ok_or_else(|| {
        EpochError::Conflict("another process is taking a snapshot of this workspace".into())
    })?;
    let manifest = match Manifest::read(state_dir) {
        Ok(Some(m)) => Some(m),
        _ => rebuild_manifest(state_dir).ok(),
    };
    if manifest.is_some() && detect_wal_damage(state_dir)?.is_none() {
        report.rebuilt = true;
        return Ok(report);
    }
    let db = match MetaDb::open(state_dir.join("meta.db")) {
        Ok(db) => db,
        Err(err) => {
            report.gaps.push(format!("meta.db cannot be opened: {err}"));
            return Ok(report);
        }
    };
    let remains = LogRemains::collect(state_dir, manifest.as_ref())?;
    report.gaps = remains.gaps(state_dir, &db)?;
    if !report.gaps.is_empty() {
        return Ok(report);
    }

    let cut_seq = db.max_seq()?.unwrap_or(0);
    let max_db_tx: i64 =
        db.conn()
            .query_row("SELECT COALESCE(MAX(tx_id), 0) FROM events", [], |r| {
                r.get(0)
            })?;
    let next_tx = 1 + remains
        .max_tx
        .max(u64::try_from(max_db_tx).unwrap_or(0))
        .max(db.last_applied_tx()?.unwrap_or(0));
    // An unfinished restore or merge may have changed the work directory. Its frames are not copied, so
    // have the next mount converge the branch instead.
    for branch in remains.unfinished_branches(&db)? {
        touch_needs_sync(state_dir, &branch)?;
    }

    let dir = v3_dir(state_dir);
    let files = files_in(&dir)?;
    let backup_dir = link_into_recovery(state_dir, &files)?;
    let (log_id, epoch) = match &manifest {
        Some(m) => (m.log_id, m.epoch + 1),
        None => (
            remains.log_id.map_or_else(new_log_id, Ok)?,
            remains.max_epoch + 1,
        ),
    };
    let first = SegmentHeader {
        id: SegmentId {
            log_id,
            generation: remains.max_generation + 1,
        },
        first_frame_seq: remains.max_frame_seq + 1,
        first_tx: next_tx,
        first_event_seq: cut_seq + 1,
        prev: (0, 0, [0; 32]),
    };
    first.create(state_dir)?;
    let snapshot = write_snapshot(state_dir, &db, log_id, epoch, cut_seq, next_tx - 1)?;
    make_durable(state_dir, &snapshot)?;
    let mut new = Manifest::new(log_id, snapshot, ManifestState::Active);
    new.epoch = epoch;
    new.next_frame_seq = first.first_frame_seq;
    new.oldest_gen = first.id.generation;
    if let Some(m) = manifest {
        new.db_generation = m.db_generation;
        new.v2 = m.v2;
    }
    new.write(state_dir)?;
    clean_unreferenced(state_dir, &new)?;

    report.rebuilt = true;
    report.rebuilt_events = usize::try_from(db.event_count()?).unwrap_or(usize::MAX);
    report.rebuilt_txs = db
        .conn()
        .query_row("SELECT COUNT(DISTINCT tx_id) FROM events", [], |r| {
            r.get::<_, i64>(0)
        })
        .map(|n| usize::try_from(n).unwrap_or(0))?;
    report.backup_dir = Some(backup_dir.display().to_string());
    Ok(report)
}

/// Everything that can still be read from the files of a damaged v3 log.
#[derive(Default)]
struct LogRemains {
    log_id: Option<LogId>,
    max_generation: u64,
    max_epoch: u64,
    max_frame_seq: FrameSeq,
    max_tx: TxId,
    /// Highest event that some intact header or seal says exists.
    max_event_seq: Seq,
    /// Newest segment with its content, the only one that may hold what `meta.db` lacks.
    last: Option<(SegmentId, Vec<u8>)>,
    unreadable: Vec<String>,
}

impl LogRemains {
    fn collect(state_dir: &Path, manifest: Option<&Manifest>) -> Result<Self> {
        let mut out = Self {
            log_id: manifest.map(|m| m.log_id),
            ..Self::default()
        };
        if let Some(m) = manifest {
            out.max_event_seq = m.snapshot.cut_seq;
            out.max_tx = m.next_tx - 1;
            out.max_frame_seq = m.next_frame_seq - 1;
            out.max_epoch = m.epoch;
        }
        let mut segments = Vec::new();
        for path in files_in(&v3_dir(state_dir))? {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if let Some(epoch) = number_in(name, "snap-", ".snap") {
                out.max_epoch = out.max_epoch.max(epoch);
            } else if let Some(generation) = number_in(name, "seg-", ".wal") {
                segments.push((generation, path));
            }
        }
        segments.sort_unstable();
        for (i, (generation, path)) in segments.iter().enumerate() {
            out.max_generation = *generation;
            let header = SegmentHeader::read_any(path)?;
            if let Some(h) = &header {
                out.log_id.get_or_insert(h.id.log_id);
                out.max_event_seq = out.max_event_seq.max(h.first_event_seq - 1);
                out.max_tx = out.max_tx.max(h.first_tx - 1);
                out.max_frame_seq = out.max_frame_seq.max(h.first_frame_seq - 1);
                if let Ok(seal) = Seal::read(state_dir, h) {
                    out.max_event_seq = out.max_event_seq.max(seal.last_event_seq);
                    out.max_tx = out.max_tx.max(seal.max_tx);
                }
            }
            if i + 1 == segments.len() {
                let Some(log_id) = out.log_id else {
                    out.unreadable.push(format!(
                        "log segment {generation} cannot be read without its log id"
                    ));
                    continue;
                };
                let id = SegmentId {
                    log_id,
                    generation: *generation,
                };
                out.last = Some((id, fs::read(path)?));
            }
        }
        Ok(out)
    }

    fn salvage(&self) -> Option<(SegmentId, Salvage)> {
        let (id, bytes) = self.last.as_ref()?;
        let codec = FrameCodec::segment(*id, SEGMENT_HEADER_LEN);
        Some((*id, salvage_frames(bytes, &codec)))
    }

    fn gaps(&self, state_dir: &Path, db: &MetaDb) -> Result<Vec<String>> {
        let mut gaps = self.unreadable.clone();
        let Some((id, salvage)) = self.salvage() else {
            gaps.push("no log segment is left".into());
            return Ok(gaps);
        };
        let mut seals = clean_unmount_seal_evidence(state_dir)?;
        for seal in &mut seals {
            if seal.segment != Some(id) {
                seal.wal_len = 0;
            }
        }
        gaps.extend(find_gaps(db, &salvage, &seals)?);
        let max_seq = db.max_seq()?.unwrap_or(0);
        if max_seq < self.max_event_seq {
            gaps.push(format!(
                "the log had events up to seq {} but meta.db ends at seq {max_seq}",
                self.max_event_seq
            ));
        }
        Ok(gaps)
    }

    /// Branches whose work directory an unfinished transaction may have changed.
    fn unfinished_branches(&self, db: &MetaDb) -> Result<Vec<BranchId>> {
        let Some((_, salvage)) = self.salvage() else {
            return Ok(Vec::new());
        };
        let bytes = self.last.as_ref().map_or(&[][..], |(_, b)| b);
        let mut open = std::collections::BTreeMap::new();
        for frame in &salvage.frames {
            match frame.kind {
                FrameKind::Prepare => {
                    open.insert(frame.tx_id, PrepareIntent::decode(frame.payload(bytes))?);
                }
                FrameKind::Commit | FrameKind::Abort => {
                    open.remove(&frame.tx_id);
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        for (tx_id, intent) in open {
            if db.tx_exists(tx_id)? {
                continue;
            }
            match intent {
                Some(intent) => out.push(intent.branch_id().clone()),
                // A plain commit does not touch the work directory, but which branch it was for is only
                // in its payload, so be safe.
                None => {
                    out.push(BranchId::new("main"));
                    out.extend(db.list_branches()?.into_iter().map(|b| b.branch_id));
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }
}

fn number_in(name: &str, prefix: &str, suffix: &str) -> Option<u64> {
    name.strip_prefix(prefix)?
        .strip_suffix(suffix)?
        .parse()
        .ok()
}

fn files_in(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if fsutil::is_regular_file(&path)? {
            out.push(path);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// Keeps `files` reachable from a new directory in `recovery/` after they are deleted.
fn link_into_recovery(state_dir: &Path, files: &[PathBuf]) -> Result<PathBuf> {
    let rec_dir = state_dir.join("recovery");
    fsutil::ensure_private_dir(&rec_dir, DIR_MODE)?;
    let dir = rec_dir.join(format!("wal-backup-{}", fsutil::now_unix_ns()));
    fsutil::ensure_private_dir(&dir, DIR_MODE)?;
    for path in files {
        let Some(name) = path.file_name() else {
            continue;
        };
        if fs::hard_link(path, dir.join(name)).is_err() {
            fs::copy(path, dir.join(name))?;
            fsutil::sync_existing_file(&dir.join(name))?;
        }
    }
    fsutil::fsync_dir(&dir)?;
    fsutil::fsync_dir(&rec_dir)?;
    Ok(dir)
}

/// A random log id.
pub(super) fn new_log_id() -> Result<LogId> {
    let mut id = [0u8; 16];
    #[cfg(unix)]
    File::open("/dev/urandom")?.read_exact(&mut id)?;
    #[cfg(not(unix))]
    {
        // `RandomState` is seeded by the operating system.
        use std::hash::{BuildHasher, Hasher};
        for half in id.chunks_mut(8) {
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_i64(fsutil::now_unix_ns());
            half.copy_from_slice(&h.finish().to_le_bytes());
        }
    }
    Ok(LogId(id))
}

/// Makes everything in `meta.db` durable, so that the log before `snapshot` is not needed any more
/// even if the power fails.
pub(super) fn make_durable(state_dir: &Path, snapshot: &SnapshotRef) -> Result<()> {
    let mut db = MetaDb::open(state_dir.join("meta.db"))?;
    db.durable_tx(|tx| {
        tx.execute(
            "INSERT INTO meta_kv(key, value) VALUES ('snapshot_barrier', ?1) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![snapshot.file],
        )?;
        Ok(())
    })?;
    drop(db);
    fsutil::fsync_dir(state_dir)?;
    failpoint::hit(failpoint::SNAPSHOT_BARRIER);
    Ok(())
}

/// Rebuilds a damaged or missing `meta.db` of a v3 workspace whose log is intact. Returns what was
/// wrong with it, `None` if nothing was or this is not a v3 workspace.
pub fn rebuild_damaged_meta_db(state_dir: &Path) -> Result<Option<String>> {
    let Some(manifest) = active_manifest(state_dir)? else {
        return Ok(None);
    };
    let path = state_dir.join("meta.db");
    let problem = match MetaDb::open_read_only(&path) {
        Ok(db) => match metadata_problems(&db) {
            Ok(p) if p.is_empty() => return Ok(None),
            Ok(p) => p.join("; "),
            Err(err) => err.to_string(),
        },
        Err(err) if is_newer_version_error(&err) => return Err(err),
        Err(err) => err.to_string(),
    };
    let _commit_lock = acquire_commit_lock(state_dir)?;
    rebuild_meta_db(state_dir, manifest, None)?;
    Ok(Some(problem))
}

/// Cuts the log when the last branch is unmounted, if that is worth the time: the log must have
/// grown by a quarter of the snapshot. Never an error, because the unmount itself succeeded.
pub(super) fn snapshot_on_unmount(state_dir: &Path) {
    let res = (|| {
        let Some(manifest) = active_manifest(state_dir)? else {
            return Ok(());
        };
        if Journal::any_lock_held(state_dir)?
            || log_len(state_dir, &manifest)? < (manifest.snapshot.digest.len / 4).max(MIN_CUT_LEN)
        {
            return Ok(());
        }
        Journal::open_shared_writer(state_dir)?.0.take_snapshot()?;
        Ok::<_, EpochError>(())
    })();
    if let Err(err) = res {
        eprintln!("epochfs: warning: no snapshot was taken, the log keeps growing: {err}");
    }
}

fn log_len(state_dir: &Path, manifest: &Manifest) -> Result<u64> {
    let mut len = 0;
    for entry in fs::read_dir(v3_dir(state_dir))? {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(|n| {
            n >= segment_name(manifest.oldest_gen).as_str() && n.starts_with("seg-")
        }) {
            len += entry.metadata()?.len();
        }
    }
    Ok(len)
}

impl Journal {
    /// Takes a snapshot and drops the log before it. `None` for v2 workspaces and while another
    /// process is doing the same.
    pub fn take_snapshot(&mut self) -> Result<Option<SnapshotReport>> {
        self.begin_snapshot()?.map(SnapshotJob::run).transpose()
    }
}
