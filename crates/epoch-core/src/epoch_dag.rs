//! Epoch DAG queries and ancestor/LCA traversal (`zone_a`).

use std::collections::HashSet;

use rusqlite::params;

use crate::types::{EpochError, EpochId, EpochRecord, EpochResult};
use crate::wal_store::{parse_epoch_row, WalStore};

pub use crate::recovery::WorkspaceLayout;

/// Stateless Epoch DAG query helpers over a [`WalStore`].
#[derive(Debug, Default, Clone, Copy)]
pub struct EpochDag;

impl EpochDag {
    /// Returns the ancestry chain from `start_epoch_id` back to the root epoch
    /// (inclusive, ordered newest-to-oldest).
    pub fn ancestors(store: &WalStore, start_epoch_id: EpochId) -> EpochResult<Vec<EpochRecord>> {
        use crate::traits::EpochStorageEngine;

        let mut chain = Vec::new();
        let mut visited = HashSet::new();
        let mut cursor = Some(start_epoch_id);

        while let Some(epoch_id) = cursor {
            if !visited.insert(epoch_id) {
                return Err(EpochError::Internal(format!(
                    "cycle detected in epoch DAG at E#{epoch_id}"
                )));
            }
            let record = store.get_epoch(epoch_id)?.ok_or_else(|| {
                EpochError::NotFound(format!("epoch E#{epoch_id} not found in DAG"))
            })?;
            cursor = record.parent_epoch_id;
            chain.push(record);
        }

        Ok(chain)
    }

    /// Finds the lowest common ancestor (most recent shared `EpochId`) of `a` and `b`.
    pub fn find_lca(store: &WalStore, a: EpochId, b: EpochId) -> EpochResult<Option<EpochId>> {
        let ancestors_a: HashSet<EpochId> = Self::ancestors(store, a)?
            .into_iter()
            .map(|r| r.epoch_id)
            .collect();

        for record in Self::ancestors(store, b)? {
            if ancestors_a.contains(&record.epoch_id) {
                return Ok(Some(record.epoch_id));
            }
        }
        Ok(None)
    }

    /// Lists direct child epochs whose `parent_epoch_id == epoch_id`.
    pub fn children(store: &WalStore, epoch_id: EpochId) -> EpochResult<Vec<EpochRecord>> {
        let epoch_i64 = i64::try_from(epoch_id)
            .map_err(|_| EpochError::InvalidArgument("epoch_id exceeds i64 range".to_owned()))?;
        store.with_connection(|conn| {
            let mut stmt = conn.prepare(
                "SELECT epoch_id, parent_epoch_id, kind, status, summary, principal_id, created_at_ms, committed_at_ms
                 FROM epochs
                 WHERE parent_epoch_id = ?1
                 ORDER BY epoch_id ASC",
            )?;
            let mut rows = stmt.query(params![epoch_i64])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(parse_epoch_row(row)??);
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::traits::{EpochStorageEngine, NoopKnowledgeInvalidator};
    use crate::types::EpochKind;

    #[test]
    fn epoch_dag_ancestors_children_and_lca() {
        let dir = tempdir().expect("create tempdir");
        let layout = WorkspaceLayout::init(dir.path()).expect("init layout");
        let store = layout.open_wal_store().expect("open store");

        let e1 = store
            .commit_epoch(
                EpochKind::ManualCheckpoint,
                "e1",
                "user:dev",
                &[],
                &[],
                &NoopKnowledgeInvalidator,
            )
            .unwrap();
        let e2 = store
            .commit_epoch(
                EpochKind::MicroBurst,
                "e2",
                "agent:a",
                &[],
                &[],
                &NoopKnowledgeInvalidator,
            )
            .unwrap();
        let e3 = store
            .commit_epoch(
                EpochKind::MicroBurst,
                "e3",
                "agent:a",
                &[],
                &[],
                &NoopKnowledgeInvalidator,
            )
            .unwrap();

        let chain = EpochDag::ancestors(&store, e3.epoch_id).unwrap();
        let ids: Vec<EpochId> = chain.into_iter().map(|r| r.epoch_id).collect();
        assert_eq!(ids, vec![3, 2, 1]);
        assert_eq!(
            EpochDag::find_lca(&store, e2.epoch_id, e3.epoch_id).unwrap(),
            Some(2)
        );
        assert_eq!(EpochDag::children(&store, e1.epoch_id).unwrap().len(), 1);
    }
}
