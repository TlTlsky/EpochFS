//! `tree_entries`: applying events to the logical tree and computing its root.

use std::str::FromStr;

#[cfg(test)]
use rusqlite::types::FromSqlError;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use crate::model::{
    BranchId, ConflictStatus, ContentHash, EpochError, FileKind, FileState, OpKind, RelPath,
    Result, Seq, TreeItemSnapshot, WorkspaceEvent,
};
use crate::version::TreeEntry;
#[cfg(test)]
use crate::wal_meta::tree_root::TreeRootHasher;

use super::history::{insert_conflict_record, reconstruct_tree_at_seq_conn};
use super::{MetaDb, enum_to_str, from_i64, str_to_enum, to_i64, to_u32};

impl MetaDb {
    /// Returns `true` if `branch_id` has at least one materialized tree entry (`O(1)` index probe).
    pub fn has_any_tree_entries(&self, branch_id: &BranchId) -> Result<bool> {
        Ok(self
            .conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM tree_entries WHERE branch_id = ?1 LIMIT 1)",
            )?
            .query_row(params![branch_id.as_str()], |r| r.get(0))?)
    }

    /// Replaces all `tree_entries` for `branch_id` with `entries` inside a single `BEGIN IMMEDIATE` tx.
    pub fn replace_baseline_entries(
        &mut self,
        branch_id: &BranchId,
        entries: &[TreeEntry],
    ) -> Result<usize> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM tree_entries WHERE branch_id = ?1",
            params![branch_id.as_str()],
        )?;
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )?;
            for entry in entries {
                if &entry.branch_id != branch_id {
                    return Err(EpochError::InvalidArgument(format!(
                        "baseline entry branch '{}' does not match target '{}'",
                        entry.branch_id, branch_id
                    )));
                }
                let hash_hex = entry.content_hash.as_ref().map(ContentHash::to_hex);
                stmt.execute(params![
                    branch_id.as_str(),
                    entry.rel_path.as_str(),
                    enum_to_str(&entry.kind)?,
                    i64::from(entry.mode),
                    to_i64(entry.size, "size")?,
                    hash_hex.as_deref(),
                    to_i64(entry.updated_seq, "updated_seq")?,
                ])?;
            }
        }
        tx.commit()?;
        Ok(entries.len())
    }

    /// Fetches a single materialized tree entry for `(branch_id, rel_path)`.
    pub fn get_tree_entry(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<TreeEntry>> {
        get_tree_entry_conn(&self.conn, branch_id, rel_path)
    }

    /// Lists all materialized tree entries for `branch_id` ordered by `rel_path ASC`.
    pub fn list_tree_entries(&self, branch_id: &BranchId) -> Result<Vec<TreeEntry>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
            )?;
        let rows = stmt.query_map(params![branch_id.as_str()], |r| {
            Ok(decode_tree_entry_row(r))
        })?;
        rows.map(|r| r?).collect()
    }

    /// Computes the canonical BLAKE3 logical tree root hash for `branch_id`.
    pub fn compute_tree_root(&self, branch_id: &BranchId) -> Result<ContentHash> {
        compute_tree_root_conn(&self.conn, branch_id)
    }
}

#[derive(Debug)]
struct TreeDescendantRow {
    rel_path: String,
    kind: String,
    mode: i64,
    size: i64,
    blake3: Option<String>,
}

fn dir_bounds(dir: &str) -> (String, String) {
    (format!("{dir}/"), format!("{dir}0"))
}

fn upsert_tree_entry(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    rel_path: &RelPath,
    default_kind: FileKind,
    state: &FileState,
    seq: Seq,
) -> Result<()> {
    if rel_path.is_root() {
        return Ok(());
    }
    let kind = state.kind.unwrap_or(default_kind);
    let blake3_hex = state.content_hash.as_ref().map(ContentHash::to_hex);
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(branch_id, rel_path) DO UPDATE SET
               kind = excluded.kind,
               mode = excluded.mode,
               size = excluded.size,
               blake3 = excluded.blake3,
               updated_seq = excluded.updated_seq",
        )?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&kind)?,
        i64::from(state.mode),
        to_i64(state.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])?;
    Ok(())
}

fn delete_path_and_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    path: &RelPath,
) -> Result<()> {
    let p = path.as_str();
    let (slash, zero) = dir_bounds(p);
    let mut stmt = tx
        .prepare_cached(
            "DELETE FROM tree_entries WHERE branch_id = ?1 AND (rel_path = ?2 OR (rel_path > ?3 AND rel_path < ?4))",
        )?;
    stmt.execute(params![branch_id.as_str(), p, slash, zero])?;
    Ok(())
}

fn load_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    dir: &RelPath,
) -> Result<Vec<TreeDescendantRow>> {
    let (slash, zero) = dir_bounds(dir.as_str());
    let mut stmt = tx
        .prepare_cached(
            "SELECT rel_path, kind, mode, size, blake3 FROM tree_entries WHERE branch_id = ?1 AND rel_path > ?2 AND rel_path < ?3",
        )?;
    let rows = stmt.query_map(params![branch_id.as_str(), slash, zero], |r| {
        Ok(TreeDescendantRow {
            rel_path: r.get(0)?,
            kind: r.get(1)?,
            mode: r.get(2)?,
            size: r.get(3)?,
            blake3: r.get(4)?,
        })
    })?;
    rows.map(|r| r.map_err(EpochError::from)).collect()
}

fn insert_rewritten_descendants(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    old_prefix: &RelPath,
    new_prefix: &RelPath,
    rows: &[TreeDescendantRow],
    seq: Seq,
) -> Result<()> {
    let old_slash = format!("{}/", old_prefix.as_str());
    let seq_i64 = to_i64(seq, "seq")?;
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?;
    for row in rows {
        let suffix = row.rel_path.strip_prefix(&old_slash).ok_or_else(|| {
            EpochError::Storage(format!(
                "descendant '{}' missing prefix '{}'",
                row.rel_path, old_slash
            ))
        })?;
        let rewritten = format!("{}/{suffix}", new_prefix.as_str());
        stmt.execute(params![
            branch_id.as_str(),
            rewritten,
            row.kind,
            row.mode,
            row.size,
            row.blake3.as_deref(),
            seq_i64,
        ])?;
    }
    Ok(())
}

pub(super) fn apply_tree_event(tx: &Transaction<'_>, ev: &WorkspaceEvent) -> Result<()> {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if ev.after_state.exists && !ev.rel_path.is_root() {
                let default_kind = match ev.op {
                    OpKind::Mkdir => FileKind::Dir,
                    OpKind::Symlink => FileKind::Symlink,
                    _ => FileKind::File,
                };
                upsert_tree_entry(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    default_kind,
                    &ev.after_state,
                    ev.seq,
                )?;
            }
        }
        OpKind::Unlink => {
            if !ev.rel_path.is_root() {
                let mut stmt = tx.prepare_cached(
                    "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                )?;
                stmt.execute(params![ev.branch_id.as_str(), ev.rel_path.as_str()])?;
            }
        }
        OpKind::Rmdir => {
            if !ev.rel_path.is_root() {
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
            }
        }
        OpKind::Rename => {
            let dst = ev.dst_path.as_ref().ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *dst {
                    if ev.after_state.exists && !dst.is_root() {
                        upsert_tree_entry(
                            tx,
                            &ev.branch_id,
                            dst,
                            FileKind::File,
                            &ev.after_state,
                            ev.seq,
                        )?;
                    }
                    return Ok(());
                }
                let old_desc = load_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                let dst_desc = load_descendants(tx, &ev.branch_id, dst)?;
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                delete_path_and_descendants(tx, &ev.branch_id, dst)?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    dst,
                    &old_desc,
                    ev.seq,
                )?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    dst,
                    &ev.rel_path,
                    &dst_desc,
                    ev.seq,
                )?;
                if ev.before_state.exists && !ev.rel_path.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        &ev.rel_path,
                        FileKind::File,
                        &ev.before_state,
                        ev.seq,
                    )?;
                }
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            } else if ev.rel_path == *dst {
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            } else {
                let old_desc = load_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                delete_path_and_descendants(tx, &ev.branch_id, dst)?;
                delete_path_and_descendants(tx, &ev.branch_id, &ev.rel_path)?;
                insert_rewritten_descendants(
                    tx,
                    &ev.branch_id,
                    &ev.rel_path,
                    dst,
                    &old_desc,
                    ev.seq,
                )?;
                if ev.after_state.exists && !dst.is_root() {
                    upsert_tree_entry(
                        tx,
                        &ev.branch_id,
                        dst,
                        FileKind::File,
                        &ev.after_state,
                        ev.seq,
                    )?;
                }
            }
        }
        OpKind::Checkpoint => {
            if let Some(ref cm) = ev.meta.checkpoint {
                let tree_root = compute_tree_root_conn(tx, &ev.branch_id)?;
                let in_flight = serde_json::to_string(&cm.in_flight_handles)?;
                tx.execute(
                    "INSERT INTO checkpoints (name, branch_id, seq, tree_root, in_flight_handles, note, created_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        cm.name.as_str(),
                        ev.branch_id.as_str(),
                        to_i64(ev.seq, "seq")?,
                        tree_root.to_hex(),
                        in_flight,
                        cm.note.as_deref(),
                        ev.timestamp_ns,
                    ],
                )?;
            }
        }
        OpKind::Restore => {
            if let Some(ref rm) = ev.meta.restore {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref after) = delta.after {
                        upsert_tree_entry_snapshot(
                            tx,
                            &ev.branch_id,
                            &delta.rel_path,
                            after,
                            ev.seq,
                        )?;
                    } else {
                        let mut stmt = tx.prepare_cached(
                            "DELETE FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
                        )?;
                        stmt.execute(params![ev.branch_id.as_str(), delta.rel_path.as_str()])?;
                    }
                }
            }
            if let Some(ref res) = ev.meta.conflict_resolution {
                tx.execute(
                    "UPDATE conflicts SET status = 'Resolved', resolved_seq = ?1, resolved_strategy = ?2, resolved_ns = ?3 WHERE conflict_id = ?4",
                    params![
                        to_i64(ev.seq, "resolved_seq")?,
                        res.strategy.as_str(),
                        ev.timestamp_ns,
                        res.conflict_id.as_str(),
                    ],
                )?;
            }
        }
        OpKind::Fork => {
            if let Some(ref fm) = ev.meta.fork {
                let entries = reconstruct_tree_at_seq_conn(
                    tx,
                    &fm.parent_branch,
                    fm.parent_seq,
                    Some(ev.seq),
                )?;
                tx.execute(
                    "DELETE FROM tree_entries WHERE branch_id = ?1",
                    params![ev.branch_id.as_str()],
                )?;
                {
                    let mut stmt = tx
                        .prepare_cached(
                            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                        )?;
                    let seq_i64 = to_i64(ev.seq, "seq")?;
                    for entry in &entries {
                        let hash_hex = entry.content_hash.as_ref().map(ContentHash::to_hex);
                        stmt.execute(params![
                            ev.branch_id.as_str(),
                            entry.rel_path.as_str(),
                            enum_to_str(&entry.kind)?,
                            i64::from(entry.mode),
                            to_i64(entry.size, "size")?,
                            hash_hex.as_deref(),
                            seq_i64,
                        ])?;
                    }
                }
                let head_tree_root = compute_tree_root_conn(tx, &ev.branch_id)?;
                tx.execute(
                    "INSERT INTO branches (branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        ev.branch_id.as_str(),
                        fm.parent_branch.as_str(),
                        to_i64(fm.parent_seq, "parent_seq")?,
                        to_i64(ev.seq, "fork_event_seq")?,
                        head_tree_root.to_hex(),
                        ev.timestamp_ns,
                    ],
                )?;
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
    if matches!(
        ev.meta.conflict_status,
        ConflictStatus::WriteWriteConflict { .. }
    ) || ev.meta.conflict.is_some()
    {
        insert_conflict_record(tx, ev)?;
    }
    Ok(())
}

fn upsert_tree_entry_snapshot(
    tx: &Transaction<'_>,
    branch_id: &BranchId,
    rel_path: &RelPath,
    snap: &TreeItemSnapshot,
    seq: Seq,
) -> Result<()> {
    let blake3_hex = snap.content_hash.as_ref().map(ContentHash::to_hex);
    let mut stmt = tx
        .prepare_cached(
            "INSERT INTO tree_entries (branch_id, rel_path, kind, mode, size, blake3, updated_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(branch_id, rel_path) DO UPDATE SET
               kind = excluded.kind,
               mode = excluded.mode,
               size = excluded.size,
               blake3 = excluded.blake3,
               updated_seq = excluded.updated_seq",
        )?;
    stmt.execute(params![
        branch_id.as_str(),
        rel_path.as_str(),
        enum_to_str(&snap.kind)?,
        i64::from(snap.mode),
        to_i64(snap.size, "size")?,
        blake3_hex.as_deref(),
        to_i64(seq, "seq")?,
    ])?;
    Ok(())
}

pub(in crate::wal_meta) fn compute_tree_root_conn(
    conn: &Connection,
    branch_id: &BranchId,
) -> Result<ContentHash> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT rel_path, kind, mode, blake3 FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
        )?;
    let mut rows = stmt.query(params![branch_id.as_str()])?;
    let mut hasher = blake3::Hasher::new();
    let mut count = 0usize;
    while let Some(row) = rows.next()? {
        let rel_path: String = row.get(0)?;
        let kind_str: String = row.get(1)?;
        let mode = to_u32(row.get(2)?)?;
        let blake3_hex: Option<String> = row.get(3)?;
        let blake3_or_empty = blake3_hex.as_deref().unwrap_or("");
        let record = format!("{rel_path}\0{kind_str}\0{mode:o}\0{blake3_or_empty}\n");
        hasher.update(record.as_bytes());
        count += 1;
    }
    if count == 0 {
        return Ok(ContentHash::of(b""));
    }
    Ok(ContentHash::from_bytes(*hasher.finalize().as_bytes()))
}

pub(super) fn decode_tree_entry_row(row: &Row<'_>) -> Result<TreeEntry> {
    let branch: String = row.get(0)?;
    let rel_raw: String = row.get(1)?;
    let kind_raw: String = row.get(2)?;
    let mode = to_u32(row.get(3)?)?;
    let size = from_i64(row.get(4)?, "size")?;
    let blake3_raw: Option<String> = row.get(5)?;
    let updated_seq = from_i64(row.get(6)?, "updated_seq")?;

    Ok(TreeEntry {
        branch_id: BranchId::new(branch),
        rel_path: RelPath::parse_or_root(&rel_raw)?,
        kind: str_to_enum(&kind_raw)?,
        mode,
        size,
        content_hash: blake3_raw
            .as_deref()
            .map(ContentHash::from_str)
            .transpose()?,
        updated_seq,
    })
}

pub(super) fn get_tree_entry_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
) -> Result<Option<TreeEntry>> {
    conn.prepare_cached(
        "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
    )?
    .query_row(params![branch_id.as_str(), rel_path.as_str()], |r| {
        Ok(decode_tree_entry_row(r))
    })
    .optional()?
    .transpose()
}

/// Replacement for the two SQL readers, compared against them by the S2-1 differential test.
#[cfg(test)]
pub(in crate::wal_meta) fn unified_tree_root_conn(
    conn: &Connection,
    branch_id: &BranchId,
) -> Result<ContentHash> {
    let mut stmt = conn.prepare_cached(
        "SELECT rel_path, kind, mode, blake3 FROM tree_entries WHERE branch_id = ?1 ORDER BY rel_path ASC",
    )?;
    let mut rows = stmt.query(params![branch_id.as_str()])?;
    let mut root = TreeRootHasher::default();
    while let Some(row) = rows.next()? {
        let bad_text = |e: FromSqlError| EpochError::Storage(e.to_string());
        let rel_path = row.get_ref(0)?.as_str().map_err(bad_text)?;
        let kind = row.get_ref(1)?.as_str().map_err(bad_text)?;
        let mode_raw: i64 = row.get(2)?;
        let mode = u32::try_from(mode_raw).map_err(|_| {
            EpochError::Storage(format!("invalid mode in tree_entries: {mode_raw}"))
        })?;
        let blake3_hex = row.get_ref(3)?.as_str_or_null().map_err(bad_text)?;
        root.push(rel_path, kind, mode, blake3_hex.unwrap_or(""));
    }
    Ok(root.finish())
}
