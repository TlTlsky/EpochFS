//! BLAKE3 content-addressed object store (`zone_a`, `H-03` compliant).

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::fault_point;
use crate::traits::{BasicPathSensitiveFilter, CasStore, SensitiveFilterEngine};
use crate::types::{
    now_ms, BlobHash, CasCompression, CasObjectMeta, EpochError, EpochResult, SensitiveVerdict,
};

/// Default zstd compression level used for eligible CAS payloads.
pub const DEFAULT_CAS_ZSTD_LEVEL: i32 = zstd::DEFAULT_COMPRESSION_LEVEL;

const HEADER_SAMPLE_BYTES: usize = 4096;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// Computes the canonical 64-char lowercase hex BLAKE3 digest for a byte slice.
pub fn hash_bytes(data: &[u8]) -> BlobHash {
    BlobHash::new(blake3::hash(data).to_hex().to_string())
}

/// Filesystem-backed BLAKE3 CAS store managing `cas/staging/` and `cas/blobs/<prefix>/<hash>`.
pub struct FsCasStore {
    cas_root: PathBuf,
    blobs_dir: PathBuf,
    staging_dir: PathBuf,
    compression: CasCompression,
    zstd_level: i32,
    filter: Arc<dyn SensitiveFilterEngine>,
}

impl std::fmt::Debug for FsCasStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FsCasStore")
            .field("cas_root", &self.cas_root)
            .field("compression", &self.compression)
            .field("zstd_level", &self.zstd_level)
            .finish()
    }
}

impl FsCasStore {
    /// Creates an `FsCasStore` rooted at `cas_root` (typically `<workspace>/.epoch/cas`).
    pub fn new(cas_root: impl AsRef<Path>) -> Self {
        let cas_root = cas_root.as_ref().to_path_buf();
        Self {
            blobs_dir: cas_root.join("blobs"),
            staging_dir: cas_root.join("staging"),
            cas_root,
            compression: CasCompression::Zstd,
            zstd_level: DEFAULT_CAS_ZSTD_LEVEL,
            filter: Arc::new(BasicPathSensitiveFilter),
        }
    }

    /// Creates an `FsCasStore` for `<workspace_root>/.epoch/cas`.
    pub fn from_workspace(workspace_root: impl AsRef<Path>) -> Self {
        Self::new(workspace_root.as_ref().join(".epoch").join("cas"))
    }

    /// Overrides the CAS compression mode (`CasCompression::None` or `CasCompression::Zstd`).
    pub fn with_compression(mut self, compression: CasCompression) -> Self {
        self.compression = compression;
        self
    }

    /// Overrides the `SensitiveFilterEngine` enforcing `H-03`.
    pub fn with_filter(mut self, filter: Arc<dyn SensitiveFilterEngine>) -> Self {
        self.filter = filter;
        self
    }

    /// Ensures `cas/blobs` and `cas/staging` exist on disk.
    pub fn ensure_dirs(&self) -> EpochResult<()> {
        fs::create_dir_all(&self.blobs_dir)?;
        fs::create_dir_all(&self.staging_dir)?;
        Ok(())
    }

    pub fn cas_root(&self) -> &Path {
        &self.cas_root
    }

    pub fn blobs_dir(&self) -> &Path {
        &self.blobs_dir
    }

    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    /// Resolves the physical shard path `blobs/<2-char-prefix>/<blake3_hex>`.
    pub fn blob_path(&self, blob_hash: &BlobHash) -> EpochResult<PathBuf> {
        if !blob_hash.is_valid_hex() {
            return Err(EpochError::InvalidArgument(format!(
                "invalid BLAKE3 blob_hash '{}'",
                blob_hash.as_str()
            )));
        }
        let hex = blob_hash.as_str();
        Ok(self.blobs_dir.join(&hex[..2]).join(hex))
    }

    /// Reads and decompresses a stored blob by `blob_hash`, verifying its BLAKE3 integrity.
    pub fn get_blob(&self, blob_hash: &BlobHash) -> EpochResult<Vec<u8>> {
        self.get_bytes(blob_hash)
    }

    fn enforce_sensitive_policy(
        &self,
        rel_path: &Path,
        header_sample: Option<&[u8]>,
    ) -> EpochResult<()> {
        if let SensitiveVerdict::Sensitive { rule_id, reason } =
            self.filter.inspect(rel_path, header_sample)
        {
            tracing::warn!(
                rel_path = %rel_path.display(),
                rule_id = %rule_id,
                reason = %reason,
                "blocked sensitive file from plaintext CAS archival (H-03)"
            );
            return Err(EpochError::SensitiveFileBlocked);
        }
        Ok(())
    }

    fn encode_payload(&self, raw: &[u8]) -> EpochResult<(Vec<u8>, CasCompression)> {
        match self.compression {
            CasCompression::None => Ok((raw.to_vec(), CasCompression::None)),
            CasCompression::Zstd => {
                let encoded = zstd::stream::encode_all(raw, self.zstd_level)?;
                Ok((encoded, CasCompression::Zstd))
            }
        }
    }

    fn write_blob_atomically(&self, blob_path: &Path, payload: &[u8]) -> EpochResult<()> {
        self.ensure_dirs()?;
        let parent = blob_path.parent().ok_or_else(|| {
            EpochError::Internal(format!("blob path '{}' has no parent", blob_path.display()))
        })?;
        fs::create_dir_all(parent)?;

        let seq = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
        let file_name = blob_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("blob");
        let staging_path =
            self.staging_dir
                .join(format!("{file_name}.{}.{}.tmp", std::process::id(), seq));

        let write_result = (|| -> EpochResult<()> {
            {
                let mut f = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&staging_path)?;
                f.write_all(payload)?;
                f.flush()?;
                f.sync_all()?;
            }
            fault_point::check("cas_before_rename")?;
            fs::rename(&staging_path, blob_path)?;
            sync_dir(parent)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&staging_path);
        }
        write_result
    }
}

impl CasStore for FsCasStore {
    fn put_bytes(&self, rel_path: &Path, data: &[u8]) -> EpochResult<CasObjectMeta> {
        let header_len = data.len().min(HEADER_SAMPLE_BYTES);
        self.enforce_sensitive_policy(rel_path, Some(&data[..header_len]))?;

        let blob_hash = hash_bytes(data);
        let blob_path = self.blob_path(&blob_hash)?;
        let raw_size = data.len() as u64;

        if blob_path.exists() {
            let meta = fs::metadata(&blob_path)?;
            return Ok(CasObjectMeta {
                blob_hash,
                raw_size,
                stored_size: meta.len(),
                compression: self.compression,
                created_at_ms: now_ms(),
                ref_count: 1,
            });
        }

        let (payload, compression) = self.encode_payload(data)?;
        let stored_size = payload.len() as u64;
        self.write_blob_atomically(&blob_path, &payload)?;

        Ok(CasObjectMeta {
            blob_hash,
            raw_size,
            stored_size,
            compression,
            created_at_ms: now_ms(),
            ref_count: 1,
        })
    }

    fn put_file(&self, rel_path: &Path, src_path: &Path) -> EpochResult<CasObjectMeta> {
        // Fast-path path-only check before even opening the source file (`H-03`).
        self.enforce_sensitive_policy(rel_path, None)?;

        let mut file = File::open(src_path)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        self.put_bytes(rel_path, &data)
    }

    fn get_bytes(&self, blob_hash: &BlobHash) -> EpochResult<Vec<u8>> {
        let blob_path = self.blob_path(blob_hash)?;
        if !blob_path.exists() {
            return Err(EpochError::NotFound(format!(
                "CAS blob '{}' not found",
                blob_hash.as_str()
            )));
        }

        let disk_bytes = fs::read(&blob_path)?;
        if disk_bytes.starts_with(&ZSTD_MAGIC) {
            if let Ok(decoded) = zstd::stream::decode_all(disk_bytes.as_slice()) {
                if hash_bytes(&decoded) == *blob_hash {
                    return Ok(decoded);
                }
            }
        }

        if hash_bytes(&disk_bytes) == *blob_hash {
            return Ok(disk_bytes);
        }

        Err(EpochError::CorruptedCasObject {
            blob_hash: blob_hash.as_str().to_owned(),
            reason: "BLAKE3 digest mismatch on read".to_owned(),
        })
    }

    fn exists(&self, blob_hash: &BlobHash) -> EpochResult<bool> {
        Ok(self.blob_path(blob_hash)?.is_file())
    }

    fn verify_blob(&self, blob_hash: &BlobHash) -> EpochResult<bool> {
        if !self.exists(blob_hash)? {
            return Ok(false);
        }
        let _ = self.get_bytes(blob_hash)?;
        Ok(true)
    }
}

fn sync_dir(dir: &Path) -> EpochResult<()> {
    match File::open(dir) {
        Ok(d) => match d.sync_all() {
            Ok(()) => Ok(()),
            Err(err) if err.raw_os_error() == Some(libc::EINVAL) => Ok(()),
            Err(err) => Err(err.into()),
        },
        Err(err) => Err(err.into()),
    }
}

/// Alias preserved for compatibility with M1 compile stubs.
pub type LocalCasStore = FsCasStore;

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn cas_stores_and_reads_zstd_and_raw_blobs_with_blake3_verification() {
        let dir = tempdir().expect("create tempdir");
        let cas_zstd =
            FsCasStore::from_workspace(dir.path()).with_compression(CasCompression::Zstd);
        let sample = b"epochfs deterministic cas content\n".repeat(16);

        let meta = cas_zstd
            .put_bytes(Path::new("src/main.rs"), &sample)
            .expect("put zstd blob");
        assert_eq!(meta.compression, CasCompression::Zstd);
        assert_eq!(meta.raw_size, sample.len() as u64);
        assert!(cas_zstd.exists(&meta.blob_hash).unwrap());
        assert!(cas_zstd.verify_blob(&meta.blob_hash).unwrap());

        let blob_path = cas_zstd.blob_path(&meta.blob_hash).unwrap();
        let hex = meta.blob_hash.as_str();
        assert!(blob_path.ends_with(format!("blobs/{}/{}", &hex[..2], hex)));
        assert_eq!(
            fs::read_dir(cas_zstd.staging_dir()).unwrap().count(),
            0,
            "staging directory must be empty after atomic rename"
        );

        let loaded = cas_zstd.get_blob(&meta.blob_hash).unwrap();
        assert_eq!(loaded, sample);

        // Raw storage in a fresh CAS root
        let raw_dir = tempdir().expect("create raw tempdir");
        let cas_raw =
            FsCasStore::from_workspace(raw_dir.path()).with_compression(CasCompression::None);
        let raw_meta = cas_raw
            .put_bytes(Path::new("README.md"), b"plain raw payload")
            .expect("put raw blob");
        assert_eq!(raw_meta.compression, CasCompression::None);
        assert_eq!(
            cas_raw.get_blob(&raw_meta.blob_hash).unwrap(),
            b"plain raw payload"
        );
    }

    #[test]
    fn h03_sensitive_files_are_blocked_before_writing_to_staging_or_blobs() {
        let dir = tempdir().expect("create tempdir");
        let cas = FsCasStore::from_workspace(dir.path());

        let secret_bytes = b"API_KEY=super_secret_token\n";
        let err = cas
            .put_bytes(Path::new(".env"), secret_bytes)
            .expect_err(".env must be blocked by H-03");
        assert!(matches!(err, EpochError::SensitiveFileBlocked));

        let pem_bytes = b"-----BEGIN OPENSSH PRIVATE KEY-----\nAAAA...\n";
        let err2 = cas
            .put_bytes(Path::new("config/secret.txt"), pem_bytes)
            .expect_err("PEM private key header must be blocked by H-03");
        assert!(matches!(err2, EpochError::SensitiveFileBlocked));

        // Verify neither blob nor staging files were ever written on disk.
        let secret_hash = hash_bytes(secret_bytes);
        let pem_hash = hash_bytes(pem_bytes);
        assert!(!cas.exists(&secret_hash).unwrap());
        assert!(!cas.exists(&pem_hash).unwrap());
        if cas.staging_dir().exists() {
            assert_eq!(fs::read_dir(cas.staging_dir()).unwrap().count(), 0);
        }
    }

    #[test]
    fn corrupted_cas_blob_is_detected_by_blake3_check() {
        let dir = tempdir().expect("create tempdir");
        let cas = FsCasStore::from_workspace(dir.path()).with_compression(CasCompression::None);
        let meta = cas
            .put_bytes(Path::new("src/lib.rs"), b"pub fn ok() {}")
            .unwrap();
        let blob_path = cas.blob_path(&meta.blob_hash).unwrap();
        fs::write(&blob_path, b"corrupted bytes").unwrap();

        let err = cas.get_blob(&meta.blob_hash).unwrap_err();
        assert!(matches!(err, EpochError::CorruptedCasObject { .. }));
    }
}
