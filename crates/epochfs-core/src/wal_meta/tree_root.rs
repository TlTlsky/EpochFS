//! Canonical byte encoding of the logical tree root hash.
//!
//! The root is BLAKE3 over one record per entry, in ascending byte order of `rel_path`:
//! `rel_path NUL kind NUL octal(mode) NUL blake3_hex LF`, where `blake3_hex` is empty when the entry
//! has no content hash. An empty tree hashes to `blake3("")`. `size` and `updated_seq` are not covered.
//! Roots are persisted in `checkpoints`, `branches`, unmount seals and handoff bundles, so this
//! encoding is part of the on-disk format.

use std::fmt::Write as _;

use crate::model::{ContentHash, FileKind};
use crate::version::TreeEntry;

#[derive(Default)]
pub(super) struct TreeRootHasher {
    hasher: blake3::Hasher,
    record: String,
}

impl TreeRootHasher {
    /// Appends one entry. Callers must push entries in ascending byte order of `rel_path`.
    ///
    /// `kind` and `blake3_hex` are the stored text, so rows are hashed exactly as they are on disk.
    pub(super) fn push(&mut self, rel_path: &str, kind: &str, mode: u32, blake3_hex: &str) {
        self.record.clear();
        let _ = writeln!(self.record, "{rel_path}\0{kind}\0{mode:o}\0{blake3_hex}");
        self.hasher.update(self.record.as_bytes());
    }

    pub(super) fn finish(&self) -> ContentHash {
        ContentHash::from_bytes(*self.hasher.finalize().as_bytes())
    }
}

/// Root of an in-memory tree; `entries` must be in ascending order of `rel_path`.
pub(crate) fn tree_root_of_entries<'a>(
    entries: impl IntoIterator<Item = &'a TreeEntry>,
) -> ContentHash {
    let mut root = TreeRootHasher::default();
    for entry in entries {
        let kind = match entry.kind {
            FileKind::File => "File",
            FileKind::Dir => "Dir",
            FileKind::Symlink => "Symlink",
        };
        let hash_hex = entry.content_hash.as_ref().map(ContentHash::to_hex);
        root.push(
            entry.rel_path.as_str(),
            kind,
            entry.mode,
            hash_hex.as_deref().unwrap_or(""),
        );
    }
    root.finish()
}
