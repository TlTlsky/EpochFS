//! `readsets` persistence.

use std::str::FromStr;

use rusqlite::types::Value;
use rusqlite::{Connection, Row, Transaction, TransactionBehavior, params, params_from_iter};

use crate::model::{
    ActorId, BranchId, ContentHash, ReadSetEntry, RelPath, Result, Seq, SessionId, TrustLevel,
};

use super::{
    MetaDb, enum_to_str, from_i64, str_to_enum, table_columns_conn, table_exists_conn, to_i64,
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
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        {
            let mut stmt = tx.prepare_cached(UPSERT_READSET_V2_SQL)?;
            for entry in entries {
                stmt.execute(params![
                    entry.session_id.as_str(),
                    entry.branch_id.as_str(),
                    entry.rel_path.as_str(),
                    entry.content_hash.to_hex(),
                    to_i64(entry.first_seq, "first_seq")?,
                    entry.last_read_ns,
                    entry.actor_id.as_str(),
                    entry.last_tool_name.as_str(),
                    enum_to_str(&entry.trust_level)?,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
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
    let mut sql = format!(
        "SELECT session_id, branch_id, rel_path, content_hash, first_seq, last_read_ns, \
         {actor_expr}, {tool_expr}, {trust_expr} FROM readsets"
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
