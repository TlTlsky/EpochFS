//! Read-only access to, and presence checks for, CAS content referenced by tree entries.

use std::fs::OpenOptions;
use std::io::{ErrorKind, Read};
use std::path::Path;

use crate::cas::CasStore;
use crate::fsutil;
use crate::model::{ContentHash, EpochError, FileKind, Result};
use crate::wal_meta::MetaDb;

use super::TreeEntry;

pub(super) fn read_cas_object_ro(cas_dir: &Path, hash: &ContentHash) -> Result<Vec<u8>> {
    let hex = hash.to_hex();
    let obj_path = cas_dir.join(&hex[..2]).join(&hex);
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    match opts.open(&obj_path) {
        Ok(mut file) => {
            if !file.metadata()?.is_file() {
                return Err(EpochError::Storage(format!(
                    "CAS object is not a regular file: {hash}"
                )));
            }
            let mut buf = Vec::new();
            file.read_to_end(&mut buf)?;
            Ok(buf)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            Err(EpochError::NotFound(format!("CAS object {hash}")))
        }
        Err(e) => Err(EpochError::Io(e)),
    }
}

/// Reads an optional CAS object read-only, substituting `b"[PURGED]\n"` when `hash` is tombstoned.
pub fn read_cas_or_tombstone_ro(
    state_dir: &Path,
    db: &MetaDb,
    hash: Option<&ContentHash>,
) -> Result<Vec<u8>> {
    let Some(h) = hash else {
        return Ok(Vec::new());
    };
    let cas_dir = state_dir.join("cas");
    match read_cas_object_ro(&cas_dir, h) {
        Ok(bytes) => Ok(bytes),
        Err(EpochError::NotFound(_)) if db.is_tombstoned(h)? => Ok(b"[PURGED]\n".to_vec()),
        Err(err) => Err(err),
    }
}

pub(super) fn verify_cas_for_entries(cas: &CasStore, entries: &[TreeEntry]) -> Result<()> {
    for entry in entries {
        if matches!(entry.kind, FileKind::File | FileKind::Symlink) {
            let hash = entry.content_hash.ok_or_else(|| {
                EpochError::Storage(format!(
                    "missing content_hash for {} '{}'",
                    match entry.kind {
                        FileKind::File => "file",
                        FileKind::Symlink => "symlink",
                        FileKind::Dir => "dir",
                    },
                    entry.rel_path
                ))
            })?;
            if !cas.verify(&hash)? {
                return Err(EpochError::Storage(format!(
                    "CAS object integrity verification failed for '{}' ({hash})",
                    entry.rel_path
                )));
            }
        }
    }
    Ok(())
}
