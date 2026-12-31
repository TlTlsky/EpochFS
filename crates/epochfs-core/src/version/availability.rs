//! Read-only access to, and presence checks for, CAS content referenced by tree entries.

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read};
use std::path::Path;

use crate::cas::{CasConfig, CasStore};
use crate::chunk::has_manifest_in;
use crate::fsutil;
use crate::model::{ContentHash, EpochError, FileKind, RelPath, Result};
use crate::wal_meta::MetaDb;

use super::TreeEntry;
use super::diff::MAX_COMPARED_BYTES;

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

/// Content read for display.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredText {
    pub bytes: Vec<u8>,
    /// How many bytes follow that were not read, because the file is stored in chunks.
    pub unread: u64,
}

/// Reads the start of a chunked file, as much as the side-by-side diff looks at.
pub(super) fn read_large_prefix_ro(cas_dir: &Path, hash: &ContentHash) -> Result<StoredText> {
    let state_dir = cas_dir.parent().unwrap_or(cas_dir);
    let cas = CasStore::open_read_only(state_dir, CasConfig::default());
    let mut buf = Vec::new();
    cas.open_reader(hash)?
        .take(MAX_COMPARED_BYTES as u64)
        .read_to_end(&mut buf)?;
    // Do not let a character cut in half make text look like a binary file.
    if let Err(err) = std::str::from_utf8(&buf)
        && err.error_len().is_none()
    {
        buf.truncate(err.valid_up_to());
    }
    let size = cas.load_manifest(hash)?.map_or(0, |m| m.total_len());
    Ok(StoredText {
        unread: size.saturating_sub(buf.len() as u64),
        bytes: buf,
    })
}

/// Reads an optional CAS object read-only for display, substituting `b"[PURGED]\n"` when `hash` is
/// tombstoned. Of a file stored in chunks only the start is returned.
pub fn read_cas_or_tombstone_ro(
    state_dir: &Path,
    db: &MetaDb,
    hash: Option<&ContentHash>,
) -> Result<Vec<u8>> {
    Ok(read_stored_text_ro(state_dir, db, hash)?.bytes)
}

/// Like [`read_cas_or_tombstone_ro`], and tells how much of the file was not read.
pub fn read_stored_text_ro(
    state_dir: &Path,
    db: &MetaDb,
    hash: Option<&ContentHash>,
) -> Result<StoredText> {
    let Some(h) = hash else {
        return Ok(StoredText::default());
    };
    let whole = |bytes| StoredText { bytes, unread: 0 };
    let cas_dir = state_dir.join("cas");
    match read_cas_object_ro(&cas_dir, h) {
        Ok(bytes) => Ok(whole(bytes)),
        Err(EpochError::NotFound(_)) if has_manifest_in(&cas_dir, h) => {
            read_large_prefix_ro(&cas_dir, h)
        }
        Err(EpochError::NotFound(_)) if db.is_tombstoned(h)? => Ok(whole(b"[PURGED]\n".to_vec())),
        Err(err) => Err(err),
    }
}

/// Whether, and if not why not, the bytes behind a [`TreeEntry`] can be read back from CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentAvailability {
    /// Directories carry no content.
    NotNeeded,
    /// The object is present in CAS, for a large file with all its chunks. Its bytes are not
    /// re-hashed here; see [`CasStore::verify`].
    Stored,
    /// The object was removed on purpose by `gc` or `purge`.
    Tombstoned,
    /// Only the hash of this large file was ever recorded: the workspace has format v2 (or had it
    /// when the file was written), or the file is above the configured limit.
    NeverStored,
    /// The object should be in CAS but is not there.
    Missing,
    /// The object is in CAS but its bytes no longer match its hash.
    Damaged,
    /// The entry records no content hash.
    NoHash,
}

impl ContentAvailability {
    /// Returns `true` when nothing stands in the way of materializing the entry from CAS.
    #[must_use]
    pub const fn is_retrievable(self) -> bool {
        matches!(self, Self::NotNeeded | Self::Stored)
    }

    pub(super) const fn reason(self) -> &'static str {
        match self {
            Self::NotNeeded | Self::Stored => "available",
            Self::Tombstoned => "content was removed by gc or purge",
            Self::NeverStored => {
                "file is above the large-file limit, so this version was never stored"
            }
            Self::Missing => "CAS object is missing",
            Self::Damaged => "CAS object is damaged or unreadable",
            Self::NoHash => "no content hash was recorded",
        }
    }
}

/// Decides whether the content of `entry` can be read back from `cas`.
///
/// `tombstones` is [`MetaDb::tombstoned_hash_set`]. Presence in CAS wins over a tombstone, because
/// identical content may have been written again after it was collected.
#[must_use]
pub fn content_availability(
    cas: &CasStore,
    tombstones: &HashSet<ContentHash>,
    entry: &TreeEntry,
) -> ContentAvailability {
    if entry.kind == FileKind::Dir {
        return ContentAvailability::NotNeeded;
    }
    let Some(hash) = entry.content_hash else {
        return ContentAvailability::NoHash;
    };
    if cas.is_complete(&hash) {
        ContentAvailability::Stored
    } else if cas.has_manifest(&hash) {
        ContentAvailability::Damaged
    } else if tombstones.contains(&hash) {
        ContentAvailability::Tombstoned
    } else if entry.kind == FileKind::File && cas.is_never_stored(&hash, entry.size) {
        ContentAvailability::NeverStored
    } else {
        ContentAvailability::Missing
    }
}

/// Like [`content_availability`], and also re-hashes a stored object to detect damage.
pub(super) fn verified_content_availability(
    cas: &CasStore,
    tombstones: &HashSet<ContentHash>,
    entry: &TreeEntry,
) -> ContentAvailability {
    match (
        content_availability(cas, tombstones, entry),
        entry.content_hash,
    ) {
        (ContentAvailability::Stored, Some(hash)) => match cas.verify(&hash) {
            Ok(true) => ContentAvailability::Stored,
            Ok(false) | Err(_) => ContentAvailability::Damaged,
        },
        (state, _) => state,
    }
}

const MAX_LISTED_PATHS: usize = 20;

/// Builds the error for an operation refused because the content of some paths is gone.
///
/// It is `NotFound` on purpose: nothing has been changed yet, so a live engine must stay writable.
pub(super) fn unavailable_content_error(
    action: &str,
    paths: &[(RelPath, ContentAvailability)],
) -> EpochError {
    let mut msg = format!(
        "cannot {action}: the content of {} path(s) is not available, nothing was changed: ",
        paths.len()
    );
    for (i, (path, state)) in paths.iter().take(MAX_LISTED_PATHS).enumerate() {
        if i > 0 {
            msg.push_str("; ");
        }
        msg.push_str(&format!("'{path}' ({})", state.reason()));
    }
    if paths.len() > MAX_LISTED_PATHS {
        msg.push_str(&format!("; and {} more", paths.len() - MAX_LISTED_PATHS));
    }
    EpochError::NotFound(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::BranchId;

    #[test]
    fn availability_tells_apart_every_reason_content_can_be_gone() {
        let dir = tempfile::tempdir().unwrap();
        let cas = CasStore::open(dir.path(), CasConfig::new(8)).unwrap();
        let entry = |kind, data: &[u8]| TreeEntry {
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("p").unwrap(),
            kind,
            mode: 0o644,
            size: data.len() as u64,
            content_hash: Some(ContentHash::of(data)),
            updated_seq: 1,
        };
        let check = |e: &TreeEntry, t: &HashSet<ContentHash>| content_availability(&cas, t, e);
        let none = HashSet::new();
        cas.put_bytes(b"here").unwrap();

        let here = entry(FileKind::File, b"here");
        assert_eq!(check(&here, &none), ContentAvailability::Stored);
        // Written again after collection: the stale tombstone must not hide it.
        let tombs = HashSet::from([ContentHash::of(b"here"), ContentHash::of(b"gone")]);
        assert_eq!(check(&here, &tombs), ContentAvailability::Stored);

        let gone = entry(FileKind::File, b"gone");
        assert_eq!(check(&gone, &tombs), ContentAvailability::Tombstoned);
        assert_eq!(check(&gone, &none), ContentAvailability::Missing);
        let big = entry(FileKind::File, b"longer than eight");
        assert_eq!(check(&big, &none), ContentAvailability::NeverStored);
        // Symlink targets are always stored, whatever their length.
        let link = entry(FileKind::Symlink, b"longer than eight");
        assert_eq!(check(&link, &none), ContentAvailability::Missing);
        let mut bare = entry(FileKind::File, b"here");
        bare.content_hash = None;
        assert_eq!(check(&bare, &none), ContentAvailability::NoHash);
        assert!(check(&entry(FileKind::Dir, b""), &none).is_retrievable());

        let obj = cas.object_path(&ContentHash::of(b"here"));
        std::fs::remove_file(&obj).unwrap();
        std::fs::write(&obj, b"hurt").unwrap();
        assert_eq!(
            verified_content_availability(&cas, &none, &here),
            ContentAvailability::Damaged
        );
    }
}
