//! Workspace restore and branch fork primitives (`zone_a`, `H-03` compliant).

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::traits::SensitiveFilterEngine;
use crate::types::{EntryKind, EpochId, EpochTreeEntry, SensitiveVerdict};

pub use crate::recovery::WorkspaceLayout;

/// Entry skipped during `restore` or `fork` under `H-03` sensitive file policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedSensitiveEntry {
    pub rel_path: String,
    pub reason: String,
}

/// Planned materialization operations for a restore or fork against an epoch snapshot.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationPlan {
    pub target_epoch_id: EpochId,
    pub apply_entries: Vec<EpochTreeEntry>,
    pub skipped_sensitive: Vec<SkippedSensitiveEntry>,
}

/// Coordinates M1 restore/fork planning with `H-03` sensitive file exclusion.
#[derive(Debug, Default, Clone, Copy)]
pub struct RestoreForkCoordinator;

impl RestoreForkCoordinator {
    /// Plans a `restore` or `fork` from `entries`, filtering out sensitive entries (`H-03`).
    ///
    /// - On `restore`: local sensitive files are preserved untouched and logged in `skipped_sensitive`.
    /// - On `fork`: sensitive files are omitted from plaintext copying and logged in `skipped_sensitive`.
    pub fn plan_materialization(
        target_epoch_id: EpochId,
        entries: &[EpochTreeEntry],
        filter: &dyn SensitiveFilterEngine,
    ) -> MaterializationPlan {
        let mut plan = MaterializationPlan {
            target_epoch_id,
            apply_entries: Vec::new(),
            skipped_sensitive: Vec::new(),
        };

        for entry in entries {
            if entry.entry_kind == EntryKind::UnversionedDerived {
                continue;
            }
            let verdict = filter.inspect(Path::new(&entry.rel_path), None);
            if entry.is_sensitive || verdict.is_sensitive() {
                let reason = match verdict {
                    SensitiveVerdict::Sensitive { reason, .. } => reason,
                    SensitiveVerdict::Clean => {
                        "marked is_sensitive in epoch tree metadata (H-03)".to_owned()
                    }
                };
                plan.skipped_sensitive.push(SkippedSensitiveEntry {
                    rel_path: entry.rel_path.clone(),
                    reason,
                });
                continue;
            }
            plan.apply_entries.push(entry.clone());
        }

        plan
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traits::BasicPathSensitiveFilter;
    use crate::types::BlobHash;

    #[test]
    fn h03_plan_materialization_skips_sensitive_files_and_keeps_normal_files() {
        let entries = vec![
            EpochTreeEntry {
                epoch_id: 1,
                rel_path: "src/main.rs".into(),
                entry_kind: EntryKind::File,
                mode: 0o644,
                size: 12,
                mtime_ns: 100,
                blob_hash: Some(BlobHash::new("a".repeat(64))),
                symlink_target: None,
                is_sensitive: false,
            },
            EpochTreeEntry {
                epoch_id: 1,
                rel_path: ".env".into(),
                entry_kind: EntryKind::File,
                mode: 0o600,
                size: 0,
                mtime_ns: 100,
                blob_hash: None,
                symlink_target: None,
                is_sensitive: true,
            },
        ];

        let plan =
            RestoreForkCoordinator::plan_materialization(1, &entries, &BasicPathSensitiveFilter);
        assert_eq!(plan.apply_entries.len(), 1);
        assert_eq!(plan.apply_entries[0].rel_path, "src/main.rs");
        assert_eq!(plan.skipped_sensitive.len(), 1);
        assert_eq!(plan.skipped_sensitive[0].rel_path, ".env");
    }
}
