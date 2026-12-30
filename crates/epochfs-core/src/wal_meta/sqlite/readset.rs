//! `readsets` persistence.

use std::str::FromStr;

use rusqlite::types::Value;
use rusqlite::{
    Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params, params_from_iter,
};
use serde::Serialize;

use crate::model::{
    ActorId, BranchId, ContentHash, EpochError, LookupKind, ReadLookup, ReadSetEntry, ReadSources,
    RelPath, Result, Seq, SessionId, TrustLevel,
};

use super::history::get_branch_row_conn;
use super::{
    FormatVersion, MetaDb, ReadsetGapReason, enum_to_str, from_i64, str_to_enum,
    table_columns_conn, table_exists_conn, to_i64,
};

const UPSERT_READSET_V2_SQL: &str = "\
INSERT INTO readsets (
    session_id, branch_id, rel_path, content_hash,
    first_seq, last_read_ns, actor_id, last_tool_name, trust_level
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
ON CONFLICT(session_id, branch_id, rel_path, content_hash) DO UPDATE SET
    first_seq = MIN(readsets.first_seq, excluded.first_seq),
    last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns),
    actor_id = CASE WHEN excluded.actor_id != '' THEN excluded.actor_id ELSE readsets.actor_id END,
    last_tool_name = CASE WHEN excluded.last_tool_name != '' THEN excluded.last_tool_name ELSE readsets.last_tool_name END,
    trust_level = excluded.trust_level";

/// As [`UPSERT_READSET_V2_SQL`], accumulating sources. `first_read_ns = 0` marks a row from before v3
/// and stays 0, because the time of its first read is not known.
const UPSERT_READSET_V3_SQL: &str = "\
INSERT INTO readsets (
    session_id, branch_id, rel_path, content_hash,
    first_seq, last_read_ns, actor_id, last_tool_name, trust_level, sources, first_read_ns
) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
ON CONFLICT(session_id, branch_id, rel_path, content_hash) DO UPDATE SET
    first_seq = MIN(readsets.first_seq, excluded.first_seq),
    last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns),
    actor_id = CASE WHEN excluded.actor_id != '' THEN excluded.actor_id ELSE readsets.actor_id END,
    last_tool_name = CASE WHEN excluded.last_tool_name != '' THEN excluded.last_tool_name ELSE readsets.last_tool_name END,
    trust_level = excluded.trust_level,
    sources = readsets.sources | excluded.sources,
    first_read_ns = MIN(readsets.first_read_ns, excluded.first_read_ns)";

const UPSERT_LOOKUP_SQL: &str = "\
INSERT INTO readset_lookups (session_id, branch_id, rel_path, kind, first_seq, sources)
VALUES (?1, ?2, ?3, ?4, ?5, ?6)
ON CONFLICT(session_id, branch_id, rel_path, kind) DO UPDATE SET
    first_seq = MIN(readset_lookups.first_seq, excluded.first_seq),
    sources = readset_lookups.sources | excluded.sources";

/// Range for which ReadSet records may be missing (`readset_gaps`). No record inside such a range
/// means "unknown", never "not read".
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadsetGap {
    pub branch_id: BranchId,
    pub start_seq: Seq,
    /// `None` while the gap is still open.
    pub end_seq: Option<Seq>,
    pub start_ns: i64,
    pub end_ns: Option<i64>,
    pub reason: ReadsetGapReason,
}

/// Everything one ReadSet flush stores in a single transaction.
#[derive(Debug, Clone, Default)]
pub struct ReadBatch {
    pub entries: Vec<ReadSetEntry>,
    /// Only stored in v3.
    pub lookups: Vec<ReadLookup>,
    /// Only stored in v3.
    pub gaps: Vec<ReadsetGap>,
}

/// A branch and how far its history is visible from the branch a query started at.
#[derive(Debug, Clone)]
pub(crate) struct ReadLineage {
    pub branch_id: BranchId,
    pub upper_seq: Seq,
    /// Creation time of the child, or `i64::MAX` for the starting branch.
    pub upper_ns: i64,
}

impl MetaDb {
    /// Inserts or refreshes a `(session_id, branch_id, rel_path, content_hash)` entry in `readsets`,
    /// guaranteeing monotonic `last_read_ns` advancement across content transitions (such as `A -> B -> A`)
    /// even under coarse or identical clock ticks.
    pub fn upsert_readset_entry(
        &self,
        session_id: &SessionId,
        branch_id: &BranchId,
        rel_path: &RelPath,
        content_hash: &ContentHash,
        first_seq: Seq,
        last_read_ns: i64,
    ) -> Result<()> {
        self.conn
            .execute(
                "INSERT INTO readsets (session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns) \
                 VALUES ( \
                   ?1, ?2, ?3, ?4, ?5, \
                   MAX(?6, ( \
                     SELECT CASE \
                       WHEN MAX(last_read_ns) IS NULL THEN ?6 \
                       WHEN MAX(last_read_ns) < 9223372036854775807 THEN MAX(last_read_ns) + 1 \
                       ELSE 9223372036854775807 \
                     END \
                     FROM readsets \
                     WHERE session_id = ?1 AND branch_id = ?2 AND rel_path = ?3 AND content_hash != ?4 \
                   )) \
                 ) \
                 ON CONFLICT(session_id, branch_id, rel_path, content_hash) \
                 DO UPDATE SET \
                   first_seq = MIN(readsets.first_seq, excluded.first_seq), \
                   last_read_ns = MAX(readsets.last_read_ns, excluded.last_read_ns)",
                params![
                    session_id.as_str(),
                    branch_id.as_str(),
                    rel_path.as_str(),
                    content_hash.to_hex(),
                    to_i64(first_seq, "first_seq")?,
                    last_read_ns,
                ],
            )?;
        Ok(())
    }

    /// Batch-upserts `entries` into `readsets` inside a single SQLite `BEGIN IMMEDIATE` transaction
    /// using a cached prepared `UPSERT` statement.
    pub fn batch_upsert_readset_entries(&self, entries: &[ReadSetEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let v3 = self.format()? == FormatVersion::V3;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        upsert_entries(&tx, entries, v3)?;
        tx.commit()?;
        Ok(())
    }

    /// Stores one ReadSet flush in a single transaction. In v2 only the entries are stored.
    ///
    /// Like every other write here this is `synchronous=NORMAL`: no fsync on the read path.
    pub fn store_read_batch(&self, batch: &ReadBatch) -> Result<()> {
        if self.format()? != FormatVersion::V3 {
            return self.batch_upsert_readset_entries(&batch.entries);
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        upsert_entries(&tx, &batch.entries, true)?;
        {
            let mut stmt = tx.prepare_cached(UPSERT_LOOKUP_SQL)?;
            for l in &batch.lookups {
                stmt.execute(params![
                    l.session_id.as_str(),
                    l.branch_id.as_str(),
                    l.rel_path.as_str(),
                    lookup_kind_str(l.kind),
                    to_i64(l.first_seq, "first_seq")?,
                    l.sources.0,
                ])?;
            }
        }
        for gap in &batch.gaps {
            insert_gap(&tx, gap)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Records that a daemon died on `branch_id` with reads in memory, and closes the gaps it left
    /// open. Does nothing in v2 workspaces.
    ///
    /// Read times only increase and a flush stores everything buffered, so whatever was lost is
    /// newer than the newest stored read. The gap starts there and ends now.
    pub fn record_unclean_readset_gap(&self, branch_id: &BranchId, now_ns: i64) -> Result<()> {
        if self.format()? != FormatVersion::V3 {
            return Ok(());
        }
        let branch = branch_id.as_str();
        let end_seq = to_i64(self.max_seq_for_branch(branch_id)?.unwrap_or(0), "end_seq")?;
        let reason = ReadsetGapReason::UncleanShutdown.as_str();
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let (start_seq, start_ns): (i64, i64) = tx
            .query_row(
                "SELECT first_seq, last_read_ns FROM readsets WHERE branch_id = ?1 \
                 ORDER BY last_read_ns DESC LIMIT 1",
                params![branch],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .unwrap_or((0, 0));
        tx.execute(
            "UPDATE readset_gaps SET end_seq = ?2, end_ns = ?3 \
             WHERE branch_id = ?1 AND (end_seq IS NULL OR end_ns IS NULL)",
            params![branch, end_seq, now_ns],
        )?;
        // A recovery that runs again before anything was read extends the same gap.
        let extended = tx.execute(
            "UPDATE readset_gaps SET end_seq = ?3, end_ns = ?4 \
             WHERE branch_id = ?1 AND start_ns = ?2 AND reason = ?5",
            params![branch, start_ns, end_seq, now_ns, reason],
        )?;
        if extended == 0 {
            tx.execute(
                "INSERT INTO readset_gaps (branch_id, start_seq, end_seq, start_ns, end_ns, reason) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![branch, start_seq, end_seq, start_ns, now_ns, reason],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Lists recorded gaps of `branch_id`, oldest first; empty in v2 workspaces.
    pub fn list_readset_gaps(&self, branch_id: &BranchId) -> Result<Vec<ReadsetGap>> {
        if !table_exists_conn(&self.conn, "readset_gaps")? {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT start_seq, end_seq, start_ns, end_ns, reason FROM readset_gaps \
             WHERE branch_id = ?1 ORDER BY start_ns ASC, gap_id ASC",
        )?;
        let mut rows = stmt.query(params![branch_id.as_str()])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let end_seq: Option<i64> = row.get(1)?;
            let reason: String = row.get(4)?;
            out.push(ReadsetGap {
                branch_id: branch_id.clone(),
                start_seq: from_i64(row.get(0)?, "start_seq")?,
                end_seq: end_seq.map(|v| from_i64(v, "end_seq")).transpose()?,
                start_ns: row.get(2)?,
                end_ns: row.get(3)?,
                reason: ReadsetGapReason::parse(&reason)?,
            });
        }
        Ok(out)
    }

    /// Lists directory listings and missing-path queries; empty in v2 workspaces.
    pub fn list_read_lookups(
        &self,
        session_id: Option<&SessionId>,
        branch_id: Option<&BranchId>,
    ) -> Result<Vec<ReadLookup>> {
        if !table_exists_conn(&self.conn, "readset_lookups")? {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT session_id, branch_id, rel_path, kind, first_seq, sources FROM readset_lookups \
             WHERE (?1 IS NULL OR session_id = ?1) AND (?2 IS NULL OR branch_id = ?2) \
             ORDER BY first_seq ASC, rel_path ASC, kind ASC, session_id ASC",
        )?;
        let mut rows = stmt.query(params![
            session_id.map(SessionId::as_str),
            branch_id.map(BranchId::as_str)
        ])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let rel_raw: String = row.get(2)?;
            let kind: String = row.get(3)?;
            out.push(ReadLookup {
                session_id: SessionId::new(row.get::<_, String>(0)?),
                branch_id: BranchId::new(row.get::<_, String>(1)?),
                rel_path: if rel_raw.is_empty() {
                    RelPath::root()
                } else {
                    RelPath::new(&rel_raw)?
                },
                kind: match kind.as_str() {
                    "list" => LookupKind::List,
                    "missing" => LookupKind::Missing,
                    other => {
                        return Err(EpochError::Storage(format!(
                            "unknown readset lookup kind '{other}'"
                        )));
                    }
                },
                first_seq: from_i64(row.get(4)?, "first_seq")?,
                sources: ReadSources(row.get(5)?),
            });
        }
        Ok(out)
    }

    /// Returns `branch_id` and its ancestors, each with the point up to which it is visible.
    pub(crate) fn read_lineage(&self, branch_id: &BranchId) -> Result<Vec<ReadLineage>> {
        let mut cur = ReadLineage {
            branch_id: branch_id.clone(),
            upper_seq: Seq::MAX,
            upper_ns: i64::MAX,
        };
        let mut out: Vec<ReadLineage> = Vec::new();
        loop {
            if out.iter().any(|l| l.branch_id == cur.branch_id) {
                return Err(EpochError::Storage(format!(
                    "branch '{}' is its own ancestor",
                    cur.branch_id
                )));
            }
            let rec = get_branch_row_conn(&self.conn, &cur.branch_id)?;
            let (upper_seq, upper_ns) = (cur.upper_seq, cur.upper_ns);
            out.push(cur);
            let Some(rec) = rec else { break };
            let (Some(parent), Some(parent_seq)) = (rec.parent_branch, rec.parent_seq) else {
                break;
            };
            cur = ReadLineage {
                branch_id: parent,
                upper_seq: upper_seq.min(parent_seq),
                upper_ns: upper_ns.min(rec.created_ns),
            };
        }
        Ok(out)
    }

    /// Returns the maximum `last_read_ns` currently stored in `readsets`, or `0` if empty.
    pub(crate) fn max_readset_last_read_ns(&self) -> Result<i64> {
        if !self.table_exists("readsets")? {
            return Ok(0);
        }
        let max_ns: Option<i64> =
            self.conn
                .query_row("SELECT MAX(last_read_ns) FROM readsets", [], |r| r.get(0))?;
        Ok(max_ns.unwrap_or(0))
    }

    /// Lists materialized `readsets` entries filtered by optional `session_id` and `branch_id`.
    pub fn list_readset(
        &self,
        session_id: Option<&SessionId>,
        branch_id: Option<&BranchId>,
    ) -> Result<Vec<ReadSetEntry>> {
        list_readset_conn(&self.conn, session_id, branch_id)
    }
}

fn upsert_entries(tx: &Transaction<'_>, entries: &[ReadSetEntry], v3: bool) -> Result<()> {
    let mut stmt = tx.prepare_cached(if v3 {
        UPSERT_READSET_V3_SQL
    } else {
        UPSERT_READSET_V2_SQL
    })?;
    for entry in entries {
        let hash = entry.content_hash.to_hex();
        let first_seq = to_i64(entry.first_seq, "first_seq")?;
        let trust = enum_to_str(&entry.trust_level)?;
        let common = params![
            entry.session_id.as_str(),
            entry.branch_id.as_str(),
            entry.rel_path.as_str(),
            hash,
            first_seq,
            entry.last_read_ns,
            entry.actor_id.as_str(),
            entry.last_tool_name.as_str(),
            trust,
        ];
        if v3 {
            let mut all = common.to_vec();
            all.push(&entry.sources.0);
            all.push(&entry.first_read_ns);
            stmt.execute(all.as_slice())?;
        } else {
            stmt.execute(common)?;
        }
    }
    Ok(())
}

fn insert_gap(tx: &Transaction<'_>, gap: &ReadsetGap) -> Result<()> {
    tx.execute(
        "INSERT INTO readset_gaps (branch_id, start_seq, end_seq, start_ns, end_ns, reason) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            gap.branch_id.as_str(),
            to_i64(gap.start_seq, "start_seq")?,
            gap.end_seq.map(|v| to_i64(v, "end_seq")).transpose()?,
            gap.start_ns,
            gap.end_ns,
            gap.reason.as_str(),
        ],
    )?;
    Ok(())
}

const fn lookup_kind_str(kind: LookupKind) -> &'static str {
    match kind {
        LookupKind::List => "list",
        LookupKind::Missing => "missing",
    }
}

fn decode_readset_row(row: &Row<'_>) -> Result<ReadSetEntry> {
    let session_id: String = row.get(0)?;
    let branch_id: String = row.get(1)?;
    let rel_raw: String = row.get(2)?;
    let hash_hex: String = row.get(3)?;
    let first_seq = from_i64(row.get(4)?, "first_seq")?;
    let last_read_ns: i64 = row.get(5)?;
    let actor_raw: String = row.get(6)?;
    let last_tool_name: String = row.get(7)?;
    let trust_raw: String = row.get(8)?;
    let trust_level = if trust_raw.trim().is_empty() {
        TrustLevel::L1
    } else {
        str_to_enum(&trust_raw)?
    };

    Ok(ReadSetEntry {
        session_id: SessionId::new(session_id),
        branch_id: BranchId::new(branch_id),
        rel_path: RelPath::new(&rel_raw)?,
        content_hash: ContentHash::from_str(&hash_hex)?,
        first_seq,
        last_read_ns,
        actor_id: ActorId::new(actor_raw),
        last_tool_name,
        trust_level,
        sources: ReadSources(row.get(9)?),
        first_read_ns: row.get(10)?,
    })
}

pub(super) fn list_readset_conn(
    conn: &Connection,
    session_id: Option<&SessionId>,
    branch_id: Option<&BranchId>,
) -> Result<Vec<ReadSetEntry>> {
    if !table_exists_conn(conn, "readsets")? {
        return Ok(Vec::new());
    }
    let cols = table_columns_conn(conn, "readsets")?;
    let actor_expr = if cols.contains("actor_id") {
        "actor_id"
    } else {
        "'' AS actor_id"
    };
    let tool_expr = if cols.contains("last_tool_name") {
        "last_tool_name"
    } else {
        "'' AS last_tool_name"
    };
    let trust_expr = if cols.contains("trust_level") {
        "trust_level"
    } else {
        "'L1' AS trust_level"
    };
    let source_expr = if cols.contains("sources") {
        "sources, first_read_ns"
    } else {
        "0 AS sources, 0 AS first_read_ns"
    };
    let mut sql = format!(
        "SELECT session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns, \
         {actor_expr}, {tool_expr}, {trust_expr}, {source_expr} FROM readsets"
    );
    let mut clauses: Vec<String> = Vec::new();
    let mut args: Vec<Value> = Vec::new();
    if let Some(sess) = session_id {
        args.push(Value::Text(sess.as_str().to_owned()));
        clauses.push(format!("session_id = ?{}", args.len()));
    }
    if let Some(branch) = branch_id {
        args.push(Value::Text(branch.as_str().to_owned()));
        clauses.push(format!("branch_id = ?{}", args.len()));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY first_seq ASC, rel_path ASC, session_id ASC");

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_readset_row(r)))?;
    rows.map(|r| r?).collect()
}
