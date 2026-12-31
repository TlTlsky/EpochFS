//! Event rows: transactional insert, WAL replay application, and sequence queries.

use std::collections::{BTreeSet, HashMap};

use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};

use crate::model::{
    ActorId, BranchId, EpochError, InodeId, RelPath, Result, Seq, SessionId, ToolContext, TxId,
    WorkspaceEvent,
};
use crate::wal_meta::frame::{ScanReport, decode_event};

use super::claims::mark_stale_claims_for_tx;
use super::history::get_branch_row_conn;
use super::tree::{apply_tree_event, compute_tree_root_conn};
use super::unstored::apply_unstored;
use super::{MetaDb, enum_to_str, from_i64, str_to_enum, to_i64, to_u32};

const INSERT_EVENT_SQL: &str = "INSERT INTO events (seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)";
const SELECT_EVENTS_SQL: &str = "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta FROM events WHERE seq > ?1 ORDER BY seq ASC LIMIT ?2";

impl MetaDb {
    /// Returns the total number of rows in `events`.
    pub fn event_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
        from_i64(count, "event_count")
    }

    /// Whether `events` has any row. Unlike [`Self::event_count`], this does not read all of them.
    pub(crate) fn has_events(&self) -> Result<bool> {
        Ok(self.max_seq()?.is_some())
    }

    /// Returns the maximum `seq` in `events`, or `None` if empty.
    pub fn max_seq(&self) -> Result<Option<Seq>> {
        let val: Option<i64> = self
            .conn
            .query_row("SELECT MAX(seq) FROM events", [], |r| r.get(0))?;
        val.map(|v| from_i64(v, "max_seq")).transpose()
    }

    /// Returns the last WAL `tx_id` materialized into SQLite (`meta_kv['last_applied_tx']`).
    pub fn last_applied_tx(&self) -> Result<Option<TxId>> {
        self.get_kv("last_applied_tx")?
            .map(|raw| {
                raw.parse::<TxId>().map_err(|e| {
                    EpochError::Storage(format!("invalid last_applied_tx '{raw}': {e}"))
                })
            })
            .transpose()
    }

    /// Returns `true` if `tx_id` is already materialized in `events`.
    pub fn tx_exists(&self, tx_id: TxId) -> Result<bool> {
        tx_exists_in_events(&self.conn, tx_id)
    }

    /// Atomically inserts `events` and updates `last_applied_tx` inside a single `BEGIN IMMEDIATE` tx.
    pub fn insert_tx(&mut self, tx_id: TxId, events: &[WorkspaceEvent]) -> Result<()> {
        self.insert_tx_slices(&[(tx_id, events)])
    }

    /// Materializes several WAL transactions (in order) inside a single `BEGIN IMMEDIATE` tx,
    /// with per-tx event/tree/claim semantics identical to calling [`Self::insert_tx`] for each.
    pub fn insert_tx_batch(&mut self, txs: &[(TxId, Vec<WorkspaceEvent>)]) -> Result<()> {
        let slices: Vec<(TxId, &[WorkspaceEvent])> =
            txs.iter().map(|(id, evs)| (*id, evs.as_slice())).collect();
        self.insert_tx_slices(&slices)
    }

    fn insert_tx_slices(&mut self, txs: &[(TxId, &[WorkspaceEvent])]) -> Result<()> {
        if txs.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut touched_branches: BTreeSet<&str> = BTreeSet::new();
        for &(_, events) in txs {
            insert_events_tx(&tx, events)?;
            touched_branches.extend(
                events
                    .iter()
                    .map(|ev| ev.branch_id.as_str())
                    .filter(|b| *b != "main"),
            );
        }
        for b in touched_branches {
            let b_id = BranchId::new(b);
            if get_branch_row_conn(&tx, &b_id)?.is_some() {
                let root = compute_tree_root_conn(&tx, &b_id)?;
                tx.prepare_cached("UPDATE branches SET head_tree_root = ?1 WHERE branch_id = ?2")?
                    .execute(params![root.to_hex(), b])?;
            }
        }
        let max_tx = txs.iter().map(|(id, _)| *id).max().unwrap_or_default();
        let prev: Option<String> = tx
            .prepare_cached("SELECT value FROM meta_kv WHERE key = 'last_applied_tx'")?
            .query_row([], |r| r.get(0))
            .optional()?;
        let new_last = match prev {
            Some(raw) => {
                let old = raw.parse::<TxId>().map_err(|e| {
                    EpochError::Storage(format!("invalid last_applied_tx '{raw}': {e}"))
                })?;
                old.max(max_tx)
            }
            None => max_tx,
        };
        tx.prepare_cached(
            "INSERT INTO meta_kv(key, value) VALUES ('last_applied_tx', ?1) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )?
        .execute(params![new_last.to_string()])?;
        Ok(tx.commit()?)
    }

    /// Replays committed WAL transactions missing from `events` in commit order (idempotent).
    pub fn apply_committed(&mut self, report: &ScanReport) -> Result<usize> {
        let mut missing = Vec::new();
        for (tx_id, payloads) in report.committed_tx_payloads() {
            if tx_exists_in_events(&self.conn, tx_id)? {
                continue;
            }
            let events = payloads
                .iter()
                .map(|bytes| {
                    decode_event(bytes).map_err(|e| {
                        EpochError::Storage(format!(
                            "undecodable WAL event payload in tx {tx_id}: {e}"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            missing.push((tx_id, events));
        }
        self.insert_tx_batch(&missing)?;
        Ok(missing.len())
    }

    /// Queries up to `limit` events with `seq > after_seq`, ordered by `seq ASC`.
    pub fn events_after(&self, after_seq: Seq, limit: usize) -> Result<Vec<WorkspaceEvent>> {
        events_after_conn(&self.conn, after_seq, limit)
    }

    /// Returns the maximum `seq` in `events` for `branch_id`, or `None` if no events exist on that branch.
    pub fn max_seq_for_branch(&self, branch_id: &BranchId) -> Result<Option<Seq>> {
        max_seq_for_branch_conn(&self.conn, branch_id)
    }

    /// Returns a map of `branch_id -> MAX(seq)` across all committed rows in `events`.
    pub(crate) fn branch_max_seqs(&self) -> Result<HashMap<BranchId, Seq>> {
        if !self.table_exists("events")? {
            return Ok(HashMap::new());
        }
        // One index lookup per branch. `GROUP BY` would read an entry of every event.
        let mut stmt = self.conn.prepare(
            "WITH RECURSIVE b(id) AS ( \
                 SELECT MIN(branch_id) FROM events \
                 UNION ALL \
                 SELECT (SELECT MIN(branch_id) FROM events WHERE branch_id > b.id) FROM b WHERE b.id IS NOT NULL \
             ) \
             SELECT id, (SELECT MAX(seq) FROM events WHERE branch_id = id) FROM b WHERE id IS NOT NULL",
        )?;
        let rows = stmt.query_map([], |r| {
            let b: String = r.get(0)?;
            let s: i64 = r.get(1)?;
            Ok((b, s))
        })?;
        let mut out = HashMap::new();
        for row in rows {
            let (b, s) = row?;
            out.insert(BranchId::new(b), from_i64(s, "max_seq")?);
        }
        Ok(out)
    }
}

pub(super) fn events_after_conn(
    conn: &Connection,
    after_seq: Seq,
    limit: usize,
) -> Result<Vec<WorkspaceEvent>> {
    let mut stmt = conn.prepare_cached(SELECT_EVENTS_SQL)?;
    let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows = stmt.query_map(params![to_i64(after_seq, "after_seq")?, limit_i64], |r| {
        Ok(decode_row(r))
    })?;
    rows.map(|r| r?).collect()
}

pub(super) fn decode_row(row: &Row<'_>) -> Result<WorkspaceEvent> {
    let col = |i: usize| -> Result<String> { Ok(row.get(i)?) };
    let pid: Option<i64> = row.get(6)?;
    let ppid: Option<i64> = row.get(7)?;
    let exe: Option<String> = row.get(8)?;
    let dst: Option<String> = row.get(14)?;
    Ok(WorkspaceEvent {
        seq: from_i64(row.get(0)?, "seq")?,
        tx_id: from_i64(row.get(1)?, "tx_id")?,
        timestamp_ns: row.get(2)?,
        actor_id: ActorId::new(col(3)?),
        session_id: SessionId::new(col(4)?),
        tool: ToolContext {
            tool_name: col(5)?,
            pid: pid.map(to_u32).transpose()?.unwrap_or(0),
            ppid: ppid.map(to_u32).transpose()?.unwrap_or(0),
            exe_basename: exe.unwrap_or_default(),
        },
        trust_level: str_to_enum(&col(9)?)?,
        evidence: str_to_enum(&col(10)?)?,
        op: str_to_enum(&col(11)?)?,
        branch_id: BranchId::new(col(12)?),
        rel_path: RelPath::parse_or_root(&col(13)?)?,
        dst_path: dst.as_deref().map(RelPath::parse_or_root).transpose()?,
        inode_id: InodeId(from_i64(row.get(15)?, "inode_id")?),
        before_state: serde_json::from_str(&col(16)?)?,
        after_state: serde_json::from_str(&col(17)?)?,
        meta: serde_json::from_str(&col(18)?)?,
    })
}

/// Inserts one WAL tx's `events`, applies them to `tree_entries`, and marks stale claims.
fn insert_events_tx(tx: &Transaction<'_>, events: &[WorkspaceEvent]) -> Result<()> {
    {
        let mut stmt = tx.prepare_cached(INSERT_EVENT_SQL)?;
        for ev in events {
            stmt.execute(params![
                to_i64(ev.seq, "seq")?,
                to_i64(ev.tx_id, "tx_id")?,
                ev.timestamp_ns,
                ev.actor_id.as_str(),
                ev.session_id.as_str(),
                ev.tool.tool_name.as_str(),
                i64::from(ev.tool.pid),
                i64::from(ev.tool.ppid),
                ev.tool.exe_basename.as_str(),
                enum_to_str(&ev.trust_level)?,
                enum_to_str(&ev.evidence)?,
                enum_to_str(&ev.op)?,
                ev.branch_id.as_str(),
                ev.rel_path.as_str(),
                ev.dst_path.as_ref().map(RelPath::as_str),
                to_i64(ev.inode_id.0, "inode_id")?,
                serde_json::to_string(&ev.before_state)?,
                serde_json::to_string(&ev.after_state)?,
                serde_json::to_string(&ev.meta)?,
            ])?;
        }
    }
    for ev in events {
        apply_tree_event(tx, ev)?;
        apply_unstored(tx, ev)?;
    }
    mark_stale_claims_for_tx(tx, events)
}

pub(super) fn tx_exists_in_events(conn: &Connection, tx_id: TxId) -> Result<bool> {
    let exists: Option<i64> = conn
        .prepare_cached("SELECT 1 FROM events WHERE tx_id = ?1 LIMIT 1")?
        .query_row(params![to_i64(tx_id, "tx_id")?], |r| r.get(0))
        .optional()?;
    Ok(exists.is_some())
}

pub(super) fn max_seq_for_branch_conn(
    conn: &Connection,
    branch_id: &BranchId,
) -> Result<Option<Seq>> {
    let val: Option<i64> = conn
        .prepare_cached("SELECT MAX(seq) FROM events WHERE branch_id = ?1")?
        .query_row(params![branch_id.as_str()], |r| r.get(0))?;
    val.map(|v| from_i64(v, "max_seq")).transpose()
}
