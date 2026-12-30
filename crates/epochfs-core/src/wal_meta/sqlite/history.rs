//! History, checkpoint, branch, and conflict queries, plus tree reconstruction at a past sequence.

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params, params_from_iter};

use crate::model::{
    ActorId, BranchId, BranchRecord, CheckpointRecord, ConflictKeepStrategy, ConflictRecord,
    ConflictStatus, ConflictStatusFilter, ContentHash, EpochError, EventMeta, FileKind, FileState,
    InFlightHandleInfo, OpKind, RelPath, Result, Seq, SessionId, TreeItemSnapshot, WorkspaceEvent,
};
use crate::version::{HistoryFilter, HistoryFilterExt, TreeEntry};

use super::events::decode_row;
use super::tree::{compute_tree_root_conn, decode_tree_entry_row, get_tree_entry_conn};
use super::{MetaDb, enum_to_str, from_i64, to_i64, to_u32};

impl MetaDb {
    /// Reconstructs the logical tree of `branch_id` at `target_seq` by unwinding events with `seq > target_seq`.
    pub fn reconstruct_tree_at_seq(
        &self,
        branch_id: &BranchId,
        target_seq: Seq,
    ) -> Result<Vec<TreeEntry>> {
        reconstruct_tree_at_seq_conn(&self.conn, branch_id, target_seq, None)
    }

    /// Fetches a checkpoint by `(branch_id, name)`.
    pub fn get_checkpoint(
        &self,
        branch_id: &BranchId,
        name: &str,
    ) -> Result<Option<CheckpointRecord>> {
        get_checkpoint_conn(&self.conn, branch_id, name)
    }

    /// Resolves a checkpoint by `name` on `branch_id`, walking ancestor branches up to their `parent_seq`.
    pub fn resolve_checkpoint_with_ancestors(
        &self,
        branch_id: &BranchId,
        name: &str,
    ) -> Result<Option<CheckpointRecord>> {
        let mut cur_branch = branch_id.clone();
        let mut max_ancestor_seq: Option<Seq> = None;
        let mut visited: HashSet<String> = HashSet::new();

        loop {
            if !visited.insert(cur_branch.as_str().to_owned()) {
                return Err(EpochError::Storage(format!(
                    "branch ancestry cycle detected at '{}'",
                    cur_branch
                )));
            }
            if let Some(cp) = get_checkpoint_conn(&self.conn, &cur_branch, name)?
                && max_ancestor_seq.is_none_or(|limit| cp.seq <= limit)
            {
                return Ok(Some(cp));
            }
            if cur_branch.as_str() == "main" {
                return Ok(None);
            }
            let Some(branch_rec) = get_branch_row_conn(&self.conn, &cur_branch)? else {
                return Ok(None);
            };
            let (Some(parent), Some(parent_seq)) =
                (branch_rec.parent_branch, branch_rec.parent_seq)
            else {
                return Ok(None);
            };
            max_ancestor_seq = Some(match max_ancestor_seq {
                Some(prev) => prev.min(parent_seq),
                None => parent_seq,
            });
            cur_branch = parent;
        }
    }

    /// Lists checkpoints (all branches if `branch_id` is `None`, or filtered by `branch_id`), ordered by `seq ASC, cp_id ASC`.
    pub fn list_checkpoints(&self, branch_id: Option<&BranchId>) -> Result<Vec<CheckpointRecord>> {
        if let Some(branch) = branch_id {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints WHERE branch_id = ?1 ORDER BY seq ASC, cp_id ASC",
                )?;
            let rows =
                stmt.query_map(params![branch.as_str()], |r| Ok(decode_checkpoint_row(r)))?;
            rows.map(|r| r?).collect()
        } else {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints ORDER BY seq ASC, cp_id ASC",
                )?;
            let rows = stmt.query_map([], |r| Ok(decode_checkpoint_row(r)))?;
            rows.map(|r| r?).collect()
        }
    }

    /// Fetches a branch record by `branch_id` (synthesizing `"main"` if not explicitly stored).
    pub fn get_branch(&self, branch_id: &BranchId) -> Result<Option<BranchRecord>> {
        if let Some(rec) = get_branch_row_conn(&self.conn, branch_id)? {
            return Ok(Some(rec));
        }
        if branch_id.as_str() == "main" {
            return Ok(Some(synthesize_main_branch(&self.conn)?));
        }
        Ok(None)
    }

    /// Lists all workspace branches with synthesized `"main"` first followed by `branches` ordered by `fork_event_seq ASC`.
    pub fn list_branches(&self) -> Result<Vec<BranchRecord>> {
        let mut out = vec![synthesize_main_branch(&self.conn)?];
        let mut stmt = self
            .conn
            .prepare(
                "SELECT branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns FROM branches WHERE branch_id != 'main' ORDER BY fork_event_seq ASC",
            )?;
        let rows = stmt.query_map([], |r| Ok(decode_branch_row(r)))?;
        for row in rows {
            out.push(row??);
        }
        Ok(out)
    }

    /// Queries event history newest-first (`ORDER BY seq DESC LIMIT limit`, default `50` when `limit == 0`).
    pub fn query_history(&self, filter: &HistoryFilter) -> Result<Vec<WorkspaceEvent>> {
        self.query_history_ext(&HistoryFilterExt::from(filter.clone()))
    }

    /// Queries event history newest-first with extended `op`, `since_seq`, and `until_seq` filters.
    pub fn query_history_ext(&self, filter: &HistoryFilterExt) -> Result<Vec<WorkspaceEvent>> {
        let mut sql = String::from(
            "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events",
        );
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<Value> = Vec::new();

        if let Some(ref branch) = filter.branch {
            args.push(Value::Text(branch.clone()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        }
        if let Some(ref path) = filter.path {
            args.push(Value::Text(path.as_str().to_owned()));
            let idx = args.len();
            clauses.push(format!("(rel_path = ?{idx} OR dst_path = ?{idx})"));
        }
        if let Some(ref actor) = filter.actor {
            args.push(Value::Text(actor.clone()));
            clauses.push(format!("actor_id = ?{}", args.len()));
        }
        if let Some(ref session) = filter.session {
            args.push(Value::Text(session.clone()));
            clauses.push(format!("session_id = ?{}", args.len()));
        }
        if let Some(op) = filter.op {
            args.push(Value::Text(enum_to_str(&op)?));
            clauses.push(format!("op = ?{}", args.len()));
        }
        if let Some(since_seq) = filter.since_seq {
            args.push(Value::Integer(to_i64(since_seq, "since_seq")?));
            clauses.push(format!("seq >= ?{}", args.len()));
        }
        if let Some(until_seq) = filter.until_seq {
            args.push(Value::Integer(to_i64(until_seq, "until_seq")?));
            clauses.push(format!("seq <= ?{}", args.len()));
        }

        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        let limit = if filter.limit == 0 { 50 } else { filter.limit };
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        args.push(Value::Integer(limit_i64));
        sql.push_str(&format!(" ORDER BY seq DESC LIMIT ?{}", args.len()));

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_row(r)))?;
        rows.map(|r| r?).collect()
    }

    /// Lists recorded conflicts filtered by optional `branch_id`, `status`, and `path`, ordered by `event_seq ASC`.
    pub fn list_conflicts(
        &self,
        branch_id: Option<&BranchId>,
        status: ConflictStatusFilter,
        path: Option<&RelPath>,
    ) -> Result<Vec<ConflictRecord>> {
        if !self.table_exists("conflicts")? {
            return Ok(Vec::new());
        }
        let mut sql = String::from(
            "SELECT conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns, resolved_seq, resolved_strategy, resolved_ns FROM conflicts",
        );
        let mut clauses: Vec<String> = Vec::new();
        let mut args: Vec<Value> = Vec::new();

        if let Some(branch) = branch_id {
            args.push(Value::Text(branch.as_str().to_owned()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        }
        match status {
            ConflictStatusFilter::Open => clauses.push("status = 'Open'".to_string()),
            ConflictStatusFilter::Resolved => clauses.push("status = 'Resolved'".to_string()),
            ConflictStatusFilter::All => {}
        }
        if let Some(rel) = path {
            args.push(Value::Text(rel.as_str().to_owned()));
            clauses.push(format!("rel_path = ?{}", args.len()));
        }
        if !clauses.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&clauses.join(" AND "));
        }
        sql.push_str(" ORDER BY event_seq ASC, conflict_id ASC");

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args.iter()), |r| {
            Ok(decode_conflict_row(r))
        })?;
        rows.map(|r| r?).collect()
    }

    /// Fetches a conflict record on `branch_id` by `conflict_id`, `@seq:<n>`, or bare `<n>` (`event_seq`).
    pub fn get_conflict_by_id_or_seq(
        &self,
        branch_id: &BranchId,
        selector: &str,
    ) -> Result<Option<ConflictRecord>> {
        const SELECT_SQL: &str = "SELECT conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns, resolved_seq, resolved_strategy, resolved_ns FROM conflicts";
        let trimmed = selector.trim();
        if trimmed.is_empty() {
            return Err(EpochError::InvalidArgument(
                "conflict selector must not be empty".into(),
            ));
        }
        if let Some(seq_raw) = trimmed.strip_prefix("@seq:") {
            let seq = seq_raw.parse::<Seq>().map_err(|_| {
                EpochError::InvalidArgument(format!(
                    "invalid conflict sequence selector '{trimmed}'"
                ))
            })?;
            if !self.table_exists("conflicts")? {
                return Ok(None);
            }
            return self
                .conn
                .query_row(
                    &format!("{SELECT_SQL} WHERE branch_id = ?1 AND event_seq = ?2 LIMIT 1"),
                    params![branch_id.as_str(), to_i64(seq, "event_seq")?],
                    |r| Ok(decode_conflict_row(r)),
                )
                .optional()?
                .transpose();
        }
        if !self.table_exists("conflicts")? {
            return Ok(None);
        }
        if let Ok(seq) = trimmed.parse::<Seq>() {
            return self
                .conn
                .query_row(
                    &format!(
                        "{SELECT_SQL} WHERE branch_id = ?1 AND (conflict_id = ?2 OR event_seq = ?3) LIMIT 1"
                    ),
                    params![branch_id.as_str(), trimmed, to_i64(seq, "event_seq")?],
                    |r| Ok(decode_conflict_row(r)),
                )
                .optional()?
                .transpose();
        }
        self.conn
            .query_row(
                &format!("{SELECT_SQL} WHERE branch_id = ?1 AND conflict_id = ?2 LIMIT 1"),
                params![branch_id.as_str(), trimmed],
                |r| Ok(decode_conflict_row(r)),
            )
            .optional()?
            .transpose()
    }

    /// Returns the most recent writer `(actor_id, session_id, seq)` that produced a live state for `(branch_id, rel_path)`.
    pub fn last_writer_for_path(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Result<Option<(ActorId, SessionId, Seq)>> {
        last_writer_for_path_conn(&self.conn, branch_id, rel_path)
    }
}

pub(super) fn insert_conflict_record(tx: &Transaction<'_>, ev: &WorkspaceEvent) -> Result<()> {
    let (base_from_status, prev_from_status, curr_from_status) = match &ev.meta.conflict_status {
        ConflictStatus::WriteWriteConflict { base, prev, curr } => (*base, *prev, *curr),
        ConflictStatus::None => (None, None, None),
    };
    let cm = ev.meta.conflict.as_ref();
    let conflict_id = cm
        .and_then(|c| c.conflict_id.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("cfl-{}", ev.seq));
    let base_hash = cm.and_then(|c| c.base_hash).or(base_from_status);
    let prev_hash = cm.and_then(|c| c.prev_hash).or(prev_from_status);
    let curr_hash = cm
        .and_then(|c| c.curr_hash)
        .or(curr_from_status)
        .or(ev.after_state.content_hash);
    let base_mode = cm.and_then(|c| c.base_mode);
    let base_size = cm.and_then(|c| c.base_size);
    let prev_mode = cm
        .and_then(|c| c.prev_mode)
        .or(ev.before_state.exists.then_some(ev.before_state.mode));
    let prev_size = cm
        .and_then(|c| c.prev_size)
        .or(ev.before_state.exists.then_some(ev.before_state.size));
    let curr_mode = cm
        .and_then(|c| c.curr_mode)
        .or(ev.after_state.exists.then_some(ev.after_state.mode));
    let curr_size = cm
        .and_then(|c| c.curr_size)
        .or(ev.after_state.exists.then_some(ev.after_state.size));
    let prev_actor = cm.and_then(|c| c.prev_actor.as_ref().map(ActorId::as_str));
    let prev_session = cm.and_then(|c| c.prev_session.as_ref().map(SessionId::as_str));
    let sidecar_path = cm.and_then(|c| c.sidecar_path.as_ref().map(RelPath::as_str));

    tx.execute(
        "INSERT INTO conflicts (conflict_id, branch_id, event_seq, rel_path, status, base_hash, prev_hash, curr_hash, base_mode, base_size, prev_mode, prev_size, curr_mode, curr_size, prev_actor, prev_session, curr_actor, curr_session, sidecar_path, created_ns) \
         VALUES (?1, ?2, ?3, ?4, 'Open', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19) \
         ON CONFLICT(conflict_id) DO NOTHING",
        params![
            conflict_id,
            ev.branch_id.as_str(),
            to_i64(ev.seq, "event_seq")?,
            ev.rel_path.as_str(),
            base_hash.as_ref().map(ContentHash::to_hex),
            prev_hash.as_ref().map(ContentHash::to_hex),
            curr_hash.as_ref().map(ContentHash::to_hex),
            base_mode.map(i64::from),
            base_size.map(|s| to_i64(s, "base_size")).transpose()?,
            prev_mode.map(i64::from),
            prev_size.map(|s| to_i64(s, "prev_size")).transpose()?,
            curr_mode.map(i64::from),
            curr_size.map(|s| to_i64(s, "curr_size")).transpose()?,
            prev_actor,
            prev_session,
            ev.actor_id.as_str(),
            ev.session_id.as_str(),
            sidecar_path,
            ev.timestamp_ns,
        ],
    )?;
    Ok(())
}

fn get_checkpoint_conn(
    conn: &Connection,
    branch_id: &BranchId,
    name: &str,
) -> Result<Option<CheckpointRecord>> {
    conn.query_row(
        "SELECT cp_id, name, branch_id, seq, tree_root, in_flight_handles, note, created_ns FROM checkpoints WHERE branch_id = ?1 AND name = ?2",
        params![branch_id.as_str(), name],
        |r| Ok(decode_checkpoint_row(r)),
    )
    .optional()?
    .transpose()
}

fn decode_checkpoint_row(row: &Row<'_>) -> Result<CheckpointRecord> {
    let cp_id: i64 = row.get(0)?;
    let name: String = row.get(1)?;
    let branch_id: String = row.get(2)?;
    let seq = from_i64(row.get(3)?, "seq")?;
    let tree_root_hex: String = row.get(4)?;
    let handles_raw: String = row.get(5)?;
    let note: Option<String> = row.get(6)?;
    let created_ns: i64 = row.get(7)?;

    let in_flight_handles: Vec<InFlightHandleInfo> = serde_json::from_str(&handles_raw)?;
    Ok(CheckpointRecord {
        cp_id,
        name,
        branch_id: BranchId::new(branch_id),
        seq,
        tree_root: ContentHash::from_str(&tree_root_hex)?,
        in_flight_handles,
        note,
        created_ns,
    })
}

pub(super) fn get_branch_row_conn(
    conn: &Connection,
    branch_id: &BranchId,
) -> Result<Option<BranchRecord>> {
    conn.prepare_cached(
        "SELECT branch_id, parent_branch, parent_seq, fork_event_seq, head_tree_root, created_ns FROM branches WHERE branch_id = ?1",
    )?
    .query_row(params![branch_id.as_str()], |r| Ok(decode_branch_row(r)))
    .optional()?
    .transpose()
}

fn decode_branch_row(row: &Row<'_>) -> Result<BranchRecord> {
    let branch_id: String = row.get(0)?;
    let parent_branch: Option<String> = row.get(1)?;
    let parent_seq: Option<i64> = row.get(2)?;
    let fork_event_seq = from_i64(row.get(3)?, "fork_event_seq")?;
    let head_tree_root_hex: String = row.get(4)?;
    let created_ns: i64 = row.get(5)?;

    Ok(BranchRecord {
        branch_id: BranchId::new(branch_id),
        parent_branch: parent_branch.map(BranchId::new),
        parent_seq: parent_seq.map(|v| from_i64(v, "parent_seq")).transpose()?,
        fork_event_seq,
        head_tree_root: ContentHash::from_str(&head_tree_root_hex)?,
        created_ns,
    })
}

fn synthesize_main_branch(conn: &Connection) -> Result<BranchRecord> {
    let main_id = BranchId::new("main");
    let head_tree_root = compute_tree_root_conn(conn, &main_id)?;
    let created_ns: Option<i64> = conn.query_row(
        "SELECT MIN(timestamp_ns) FROM events WHERE branch_id = 'main'",
        [],
        |r| r.get(0),
    )?;
    Ok(BranchRecord {
        branch_id: main_id,
        parent_branch: None,
        parent_seq: None,
        fork_event_seq: 0,
        head_tree_root,
        created_ns: created_ns.unwrap_or(0),
    })
}

pub(super) fn reconstruct_tree_at_seq_conn(
    conn: &Connection,
    branch_id: &BranchId,
    target_seq: Seq,
    max_bound_seq: Option<Seq>,
) -> Result<Vec<TreeEntry>> {
    let max_seq: Option<i64> = if let Some(bound) = max_bound_seq {
        conn.query_row(
            "SELECT MAX(seq) FROM events WHERE seq <= ?1",
            params![to_i64(bound, "bound_seq")?],
            |r| r.get(0),
        )?
    } else {
        conn.query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))?
    };
    let max_seq = max_seq.map(|v| from_i64(v, "max_seq")).transpose()?;
    if target_seq > 0 && max_seq.is_none_or(|m| target_seq > m) {
        return Err(EpochError::NotFound(format!(
            "target sequence {target_seq} is out of range (max_seq={max_seq:?})"
        )));
    }

    if branch_id.as_str() != "main" {
        let branch_rec = get_branch_row_conn(conn, branch_id)?
            .ok_or_else(|| EpochError::NotFound(format!("branch '{}' not found", branch_id)))?;
        if let (Some(parent_branch), Some(parent_seq)) =
            (&branch_rec.parent_branch, branch_rec.parent_seq)
        {
            if target_seq <= parent_seq {
                return reconstruct_tree_at_seq_conn(
                    conn,
                    parent_branch,
                    target_seq,
                    max_bound_seq,
                );
            }
            if target_seq < branch_rec.fork_event_seq {
                return Err(EpochError::InvalidArgument(format!(
                    "target sequence {target_seq} lies between parent_seq {parent_seq} and fork_event_seq {} on branch '{}'",
                    branch_rec.fork_event_seq, branch_id
                )));
            }
        }
    }

    let mut map: BTreeMap<RelPath, TreeEntry> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT branch_id, rel_path, kind, mode, size, blake3, updated_seq FROM tree_entries WHERE branch_id = ?1",
            )?;
        let rows = stmt.query_map(params![branch_id.as_str()], |r| {
            Ok(decode_tree_entry_row(r))
        })?;
        for row in rows {
            let entry = row??;
            map.insert(entry.rel_path.clone(), entry);
        }
    }

    let events: Vec<WorkspaceEvent> = {
        let target_i64 = to_i64(target_seq, "target_seq")?;
        if let Some(bound) = max_bound_seq {
            let bound_i64 = to_i64(bound, "bound_seq")?;
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq DESC",
                )?;
            let rows = stmt.query_map(params![branch_id.as_str(), target_i64, bound_i64], |r| {
                Ok(decode_row(r))
            })?;
            rows.map(|r| r?).collect::<Result<Vec<_>>>()?
        } else {
            let mut stmt = conn
                .prepare(
                    "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE branch_id = ?1 AND seq > ?2 ORDER BY seq DESC",
                )?;
            let rows = stmt.query_map(params![branch_id.as_str(), target_i64], |r| {
                Ok(decode_row(r))
            })?;
            rows.map(|r| r?).collect::<Result<Vec<_>>>()?
        }
    };

    for ev in &events {
        unwind_tree_event(&mut map, branch_id, ev)?;
    }

    Ok(map.into_values().collect())
}

fn entry_from_file_state(
    branch_id: &BranchId,
    rel_path: &RelPath,
    default_kind: FileKind,
    state: &FileState,
    updated_seq: Seq,
) -> TreeEntry {
    TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rel_path.clone(),
        kind: state.kind.unwrap_or(default_kind),
        mode: state.mode,
        size: state.size,
        content_hash: state.content_hash,
        updated_seq,
    }
}

fn entry_from_snapshot(
    branch_id: &BranchId,
    rel_path: &RelPath,
    snap: &TreeItemSnapshot,
    updated_seq: Seq,
) -> TreeEntry {
    TreeEntry {
        branch_id: branch_id.clone(),
        rel_path: rel_path.clone(),
        kind: snap.kind,
        mode: snap.mode,
        size: snap.size,
        content_hash: snap.content_hash,
        updated_seq,
    }
}

fn extract_descendants(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    prefix: &RelPath,
) -> Vec<(String, TreeEntry)> {
    let slash = format!("{}/", prefix.as_str());
    let keys: Vec<RelPath> = map
        .keys()
        .filter(|k| k.as_str().starts_with(&slash))
        .cloned()
        .collect();
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        if let Some(entry) = map.remove(&key)
            && let Some(suffix) = key.as_str().strip_prefix(&slash)
        {
            out.push((suffix.to_owned(), entry));
        }
    }
    out
}

fn insert_descendants(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    new_prefix: &RelPath,
    items: Vec<(String, TreeEntry)>,
) -> Result<()> {
    for (suffix, mut entry) in items {
        let new_rel = RelPath::new(&format!("{}/{}", new_prefix.as_str(), suffix))?;
        entry.rel_path = new_rel.clone();
        map.insert(new_rel, entry);
    }
    Ok(())
}

pub(in crate::wal_meta) fn unwind_tree_event(
    map: &mut BTreeMap<RelPath, TreeEntry>,
    branch_id: &BranchId,
    ev: &WorkspaceEvent,
) -> Result<()> {
    let prev_seq = ev.seq.saturating_sub(1);
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if matches!(ev.op, OpKind::Create | OpKind::Write | OpKind::Truncate)
                && !ev.after_state.exists
            {
                return Ok(());
            }
            if !ev.rel_path.is_root() {
                if ev.before_state.exists {
                    let default_kind = match ev.op {
                        OpKind::Mkdir => FileKind::Dir,
                        OpKind::Symlink => FileKind::Symlink,
                        _ => FileKind::File,
                    };
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            default_kind,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                } else {
                    map.remove(&ev.rel_path);
                }
            }
        }
        OpKind::Unlink | OpKind::Rmdir => {
            if !ev.rel_path.is_root() && ev.before_state.exists {
                let default_kind = if ev.op == OpKind::Rmdir {
                    FileKind::Dir
                } else {
                    FileKind::File
                };
                map.insert(
                    ev.rel_path.clone(),
                    entry_from_file_state(
                        branch_id,
                        &ev.rel_path,
                        default_kind,
                        &ev.before_state,
                        prev_seq,
                    ),
                );
            }
        }
        OpKind::Rename => {
            let dst = ev.dst_path.as_ref().ok_or_else(|| {
                EpochError::InvalidArgument("Rename event missing dst_path".into())
            })?;
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *dst {
                    if ev.before_state.exists && !ev.rel_path.is_root() {
                        map.insert(
                            ev.rel_path.clone(),
                            entry_from_file_state(
                                branch_id,
                                &ev.rel_path,
                                FileKind::File,
                                &ev.before_state,
                                prev_seq,
                            ),
                        );
                    }
                    return Ok(());
                }
                let src_desc = extract_descendants(map, &ev.rel_path);
                let dst_desc = extract_descendants(map, dst);
                let src_entry = map.remove(&ev.rel_path);
                let dst_entry = map.remove(dst);

                if let Some(mut e) = dst_entry {
                    e.rel_path = ev.rel_path.clone();
                    map.insert(ev.rel_path.clone(), e);
                }
                if let Some(mut e) = src_entry {
                    e.rel_path = dst.clone();
                    map.insert(dst.clone(), e);
                }
                insert_descendants(map, &ev.rel_path, dst_desc)?;
                insert_descendants(map, dst, src_desc)?;
            } else if ev.rel_path == *dst {
                if ev.before_state.exists && !ev.rel_path.is_root() {
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            FileKind::File,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                }
            } else {
                let moved_desc = extract_descendants(map, dst);
                map.remove(dst);
                let _ = extract_descendants(map, &ev.rel_path);
                map.remove(&ev.rel_path);
                insert_descendants(map, &ev.rel_path, moved_desc)?;

                if ev.after_state.exists && !ev.rel_path.is_root() {
                    map.insert(
                        ev.rel_path.clone(),
                        entry_from_file_state(
                            branch_id,
                            &ev.rel_path,
                            FileKind::File,
                            &ev.after_state,
                            prev_seq,
                        ),
                    );
                }
                if ev.before_state.exists && !dst.is_root() {
                    map.insert(
                        dst.clone(),
                        entry_from_file_state(
                            branch_id,
                            dst,
                            FileKind::File,
                            &ev.before_state,
                            prev_seq,
                        ),
                    );
                }
            }
        }
        OpKind::Restore => {
            if let Some(ref rm) = ev.meta.restore {
                for delta in &rm.deltas {
                    if delta.rel_path.is_root() {
                        continue;
                    }
                    if let Some(ref before) = delta.before {
                        map.insert(
                            delta.rel_path.clone(),
                            entry_from_snapshot(branch_id, &delta.rel_path, before, prev_seq),
                        );
                    } else {
                        map.remove(&delta.rel_path);
                    }
                }
            }
        }
        OpKind::Read
        | OpKind::BypassWrite
        | OpKind::Checkpoint
        | OpKind::Fork
        | OpKind::GitTransition
        | OpKind::RecoverySync
        | OpKind::Purge => {}
    }
    Ok(())
}

fn decode_conflict_row(row: &Row<'_>) -> Result<ConflictRecord> {
    let parse_opt_hash = |col: usize| -> Result<Option<ContentHash>> {
        let raw: Option<String> = row.get(col)?;
        raw.as_deref().map(ContentHash::from_str).transpose()
    };
    let parse_opt_mode = |col: usize| -> Result<Option<u32>> {
        let raw: Option<i64> = row.get(col)?;
        raw.map(to_u32).transpose()
    };
    let parse_opt_size = |col: usize, label: &str| -> Result<Option<u64>> {
        let raw: Option<i64> = row.get(col)?;
        raw.map(|v| from_i64(v, label)).transpose()
    };

    let conflict_id: String = row.get(0)?;
    let branch_id: String = row.get(1)?;
    let event_seq = from_i64(row.get(2)?, "event_seq")?;
    let rel_raw: String = row.get(3)?;
    let status: String = row.get(4)?;
    let prev_actor: Option<String> = row.get(14)?;
    let prev_session: Option<String> = row.get(15)?;
    let curr_actor: String = row.get(16)?;
    let curr_session: String = row.get(17)?;
    let sidecar_raw: Option<String> = row.get(18)?;
    let created_ns: i64 = row.get(19)?;
    let resolved_seq: Option<i64> = row.get(20)?;
    let resolved_strategy_raw: Option<String> = row.get(21)?;
    let resolved_ns: Option<i64> = row.get(22)?;

    Ok(ConflictRecord {
        conflict_id,
        branch_id: BranchId::new(branch_id),
        event_seq,
        rel_path: RelPath::parse_or_root(&rel_raw)?,
        status,
        base_hash: parse_opt_hash(5)?,
        prev_hash: parse_opt_hash(6)?,
        curr_hash: parse_opt_hash(7)?,
        base_mode: parse_opt_mode(8)?,
        base_size: parse_opt_size(9, "base_size")?,
        prev_mode: parse_opt_mode(10)?,
        prev_size: parse_opt_size(11, "prev_size")?,
        curr_mode: parse_opt_mode(12)?,
        curr_size: parse_opt_size(13, "curr_size")?,
        prev_actor: prev_actor.map(ActorId::new),
        prev_session: prev_session.map(SessionId::new),
        curr_actor: ActorId::new(curr_actor),
        curr_session: SessionId::new(curr_session),
        sidecar_path: sidecar_raw.as_deref().map(RelPath::new).transpose()?,
        created_ns,
        resolved_seq: resolved_seq
            .map(|v| from_i64(v, "resolved_seq"))
            .transpose()?,
        resolved_strategy: resolved_strategy_raw
            .as_deref()
            .map(ConflictKeepStrategy::from_str)
            .transpose()?,
        resolved_ns,
    })
}

pub(super) fn last_writer_for_path_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
) -> Result<Option<(ActorId, SessionId, Seq)>> {
    if let Some(entry) = get_tree_entry_conn(conn, branch_id, rel_path)? {
        if entry.updated_seq == 0 {
            return Ok(None);
        }
        let row = conn
            .query_row(
                "SELECT actor_id, session_id, seq FROM events WHERE seq = ?1",
                params![to_i64(entry.updated_seq, "updated_seq")?],
                |r| {
                    let actor_raw: String = r.get(0)?;
                    let session_raw: String = r.get(1)?;
                    let seq_raw: i64 = r.get(2)?;
                    Ok((actor_raw, session_raw, seq_raw))
                },
            )
            .optional()?;
        return match row {
            Some((actor_raw, session_raw, seq_raw)) => Ok(Some((
                ActorId::new(actor_raw),
                SessionId::new(session_raw),
                from_i64(seq_raw, "seq")?,
            ))),
            None => Ok(None),
        };
    }

    let rel_str = rel_path.as_str();
    let mut stmt = conn
        .prepare(
            "SELECT actor_id, session_id, seq, op, rel_path, dst_path, after_state, meta FROM events \
             WHERE branch_id = ?1 AND (rel_path = ?2 OR dst_path = ?2) \
             AND op IN ('Create', 'Write', 'Truncate', 'Rename', 'Chmod', 'Symlink', 'Restore', 'Unlink', 'Rmdir') \
             ORDER BY seq DESC",
        )?;
    let mut rows = stmt.query(params![branch_id.as_str(), rel_str])?;
    while let Some(row) = rows.next()? {
        let actor_raw: String = row.get(0)?;
        let session_raw: String = row.get(1)?;
        let seq = from_i64(row.get(2)?, "seq")?;
        let op_raw: String = row.get(3)?;
        let row_rel_path: String = row.get(4)?;
        let dst_path: Option<String> = row.get(5)?;
        let after_raw: String = row.get(6)?;
        let meta_raw: String = row.get(7)?;

        if matches!(op_raw.as_str(), "Unlink" | "Rmdir") && row_rel_path == rel_str {
            return Ok(None);
        }
        let after_state: FileState = serde_json::from_str(&after_raw)?;
        if matches!(op_raw.as_str(), "Create" | "Write" | "Truncate") && !after_state.exists {
            continue;
        }
        if op_raw == "Rename" {
            let meta: EventMeta = serde_json::from_str(&meta_raw)?;
            if row_rel_path == rel_str
                && dst_path.as_deref() != Some(rel_str)
                && meta.audit_reason.as_deref() != Some("rename_exchange")
            {
                continue;
            }
        }
        return Ok(Some((
            ActorId::new(actor_raw),
            SessionId::new(session_raw),
            seq,
        )));
    }
    Ok(None)
}
