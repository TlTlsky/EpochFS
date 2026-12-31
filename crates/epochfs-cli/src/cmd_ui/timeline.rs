//! What the run chart of the workbench is drawn from: a cheap poll, pages of events, an overview of
//! a long history, and changed lines.
//!
//! None of these flush the daemon's pending writes. The page asks for them every few seconds, and a
//! flush would split the writes that the daemon is still joining into one event. A write therefore
//! shows up once its joining window has passed. Every request reads a bounded number of events, so
//! that its cost does not grow with the length of the history.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::model::{
    BranchId, ConflictStatus, ConflictStatusFilter, ContentHash, EpochError, FileKind, FileState,
    OpKind, RelPath, Seq, TreeItemSnapshot, WorkspaceEvent,
};
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};
use epochfs_core::version::{
    HistoryFilterExt, compute_side_by_side_diff, read_cas_or_tombstone_ro,
};
use epochfs_core::wal_meta::MetaDb;
use serde_json::{Map, Value, json};

use super::{
    ApiError, UiAppState, open_meta_db_ro, param, resolve_query_branch, snapshot_to_file_state,
};
use crate::cmd_history::parse_op_kind;
use crate::cmd_workspace::{BranchDaemonCall, try_send_branch_daemon_request};

type ApiResult<T> = std::result::Result<T, ApiError>;
type Query = BTreeMap<String, String>;

const DEFAULT_EVENTS: usize = 500;
const MAX_EVENTS: usize = 2000;
/// Events that one request looks through for a session, a file and the like.
const MAX_SCANNED: usize = 50_000;
/// Newest events that the summary covers.
const MAX_SUMMARIZED: usize = 20_000;
const MAX_SUMMARY_FILES: usize = 500;
const MAX_BUCKETS: usize = 500;

const MAX_LINE_SEQS: usize = 200;
/// Files larger than this are not compared.
const MAX_LINE_BYTES: u64 = 512 * 1024;
/// Restores and merges of more files are not added up.
const MAX_LINE_FILES: usize = 500;
/// After this time the remaining events of a request are left for the next one.
const LINE_BUDGET: Duration = Duration::from_millis(250);
const MAX_CACHED_LINES: usize = 20_000;

fn storage(err: impl Into<EpochError>) -> ApiError {
    ApiError::from_anyhow(anyhow::Error::from(err.into()))
}

fn number<T: std::str::FromStr>(query: &Query, name: &str) -> ApiResult<Option<T>> {
    param(query, name)
        .map(|raw| {
            raw.parse()
                .map_err(|_| ApiError::bad_request(format!("非法的 {name} '{raw}'")))
        })
        .transpose()
}

/// `None` stands for all branches, which `branch=*` asks for.
fn branches_of(app: &UiAppState, query: &Query) -> ApiResult<Option<BranchId>> {
    if param(query, "branch") == Some("*") {
        return Ok(None);
    }
    Ok(Some(BranchId::new(&resolve_query_branch(app, query)?)))
}

fn head_seq(db: &MetaDb, branch: Option<&BranchId>) -> ApiResult<Seq> {
    match branch {
        Some(branch) => db.max_seq_for_branch(branch),
        None => db.seq_back_from(None, Seq::MAX, 0),
    }
    .map(|seq| seq.unwrap_or(0))
    .map_err(storage)
}

/// `GET /api/pulse`: what tells the page whether anything has to be loaded again.
pub(super) fn api_pulse(app: &UiAppState, query: &Query) -> ApiResult<Value> {
    let branch = resolve_query_branch(app, query)?;
    let views =
        match try_send_branch_daemon_request(&app.state_dir, &branch, &DaemonRequest::ListViews)
            .map_err(ApiError::from_anyhow)?
        {
            BranchDaemonCall::Responded(DaemonResponse::Views { views }) => Some(views.len()),
            _ => None,
        };
    let db = open_meta_db_ro(&app.state_dir)?;
    let snapshot = db.conn().unchecked_transaction().map_err(storage)?;
    let count = |sql: &str| -> ApiResult<i64> {
        match db.conn().query_row(sql, [&branch], |row| row.get(0)) {
            Ok(n) => Ok(n),
            // A workspace of an early version that was never written to since.
            Err(err) if err.to_string().contains("no such table") => Ok(0),
            Err(err) => Err(storage(err)),
        }
    };
    let pulse = json!({
        "branch": branch,
        "head_seq": head_seq(&db, Some(&BranchId::new(&branch)))?,
        "workspace_head_seq": head_seq(&db, None)?,
        "daemon_online": views.is_some(),
        "views": views.unwrap_or(0),
        "open_conflicts":
            count("SELECT COUNT(*) FROM conflicts WHERE branch_id = ?1 AND status = 'Open'")?,
        "checkpoints": count("SELECT COUNT(*) FROM checkpoints WHERE branch_id = ?1")?,
        "claims": count("SELECT COUNT(*) FROM claims WHERE branch_id = ?1")?,
        // The rule of `evaluate_claims_read_only`, without looking for the change to blame. A change
        // that was undone has left its mark in `status`.
        "stale_claims": count(
            "SELECT COUNT(*) FROM claims c WHERE c.branch_id = ?1 AND (c.status = 'Stale' OR EXISTS (\
             SELECT 1 FROM claim_deps d LEFT JOIN tree_entries t \
             ON t.branch_id = c.branch_id AND t.rel_path = d.rel_path \
             WHERE d.claim_id = c.claim_id AND (t.kind IS NOT 'File' OR t.blake3 IS NOT d.bound_hash)))",
        )?,
        "merge": app.merges.summary(),
    });
    snapshot.commit().map_err(storage)?;
    Ok(pulse)
}

/// Where a merge came from, what a restore went back to, and so on. The fields are missing for
/// other events.
pub(super) fn add_details(event: &mut Map<String, Value>, ev: &WorkspaceEvent) {
    let meta = &ev.meta;
    if let Some(m) = &meta.merge {
        event.insert(
            "merge".into(),
            json!({
                "source_branch": m.source_branch,
                "source_seq": m.source_seq,
                "target_seq": m.target_seq,
                "base_branch": m.base_branch,
                "base_seq": m.base_seq,
                "changed_paths": m.deltas.len(),
                "text_merged": m.text_merged,
                "resolved": m.resolved,
                "alerts": m.alerts.len(),
                "test": m.test.as_ref()
                    .map(|t| json!({ "command": t.command, "exit_code": t.exit_code })),
            }),
        );
    }
    if let Some(r) = &meta.conflict_resolution {
        event.insert(
            "resolution".into(),
            json!({
                "conflict_id": r.conflict_id,
                "conflict_seq": r.event_seq,
                "strategy": r.strategy,
            }),
        );
    } else if let Some(r) = &meta.restore {
        event.insert(
            "restore".into(),
            json!({
                "target_rev": r.target_rev,
                "target_branch": r.target_branch,
                "target_seq": r.target_seq,
                "paths": r.paths,
                "restored_files": r.restored_files,
                "deleted_files": r.deleted_files,
                "changed_paths": r.deltas.len(),
            }),
        );
    }
    if let Some(f) = &meta.fork {
        event.insert(
            "fork".into(),
            json!({ "parent_branch": f.parent_branch, "parent_seq": f.parent_seq }),
        );
    }
    if let Some(c) = &meta.checkpoint {
        event.insert("checkpoint".into(), json!({ "name": c.name }));
    }
}

/// `GET /api/timeline`: events in the order they happened, from the end or after a known one.
pub(super) fn api_timeline(app: &UiAppState, query: &Query) -> ApiResult<Value> {
    let branch = branches_of(app, query)?;
    let after: Option<Seq> = number(query, "after_seq")?;
    let before: Option<Seq> = number(query, "before_seq")?;
    if after.is_some() && before.is_some() {
        return Err(ApiError::bad_request(
            "after_seq 和 before_seq 不能同时使用",
        ));
    }
    let limit = number(query, "limit")?
        .unwrap_or(DEFAULT_EVENTS)
        .clamp(1, MAX_EVENTS);
    let owned = |name| param(query, name).map(str::to_owned);
    let mut filter = HistoryFilterExt {
        branch: branch.as_ref().map(|b| b.as_str().to_owned()),
        path: param(query, "file")
            .map(|raw| RelPath::new(raw).map_err(|e| ApiError::bad_request(e.to_string())))
            .transpose()?,
        actor: owned("actor"),
        session: owned("session"),
        op: param(query, "op")
            .map(|raw| parse_op_kind(raw).map_err(ApiError::bad_request))
            .transpose()?,
        limit,
        ..HistoryFilterExt::default()
    };
    let filtered = filter.path.is_some()
        || filter.actor.is_some()
        || filter.session.is_some()
        || filter.op.is_some();

    let db = open_meta_db_ro(&app.state_dir)?;
    // Everything below has to come from the same state of the history.
    let snapshot = db.conn().unchecked_transaction().map_err(storage)?;
    let head = head_seq(&db, branch.as_ref())?;
    let (mut events, next_before, next_after) = if let Some(after) = after {
        // Whatever the filter, a page covers the next `limit` events, so its end is always known.
        let end = db
            .seq_after(branch.as_ref(), after, limit - 1)
            .map_err(storage)?;
        let covered = end.unwrap_or(head.max(after));
        filter.since_seq = Some(after.saturating_add(1));
        filter.until_seq = Some(covered);
        let events = if covered > after {
            db.query_history_ext(&filter).map_err(storage)?
        } else {
            Vec::new()
        };
        (events, None, covered)
    } else {
        let end = before.map_or(head, |seq| seq.saturating_sub(1).min(head));
        let floor = if filtered {
            db.seq_back_from(branch.as_ref(), end, MAX_SCANNED)
                .map_err(storage)?
        } else {
            None
        };
        filter.until_seq = Some(end);
        // The event at `floor` itself belongs to the next page.
        filter.since_seq = floor.map(|seq| seq + 1);
        let events = if end > 0 {
            db.query_history_ext(&filter).map_err(storage)?
        } else {
            Vec::new()
        };
        let next = if events.len() == limit {
            let oldest = events.last().map_or(0, |ev| ev.seq);
            db.seq_back_from(branch.as_ref(), oldest.saturating_sub(1), 0)
                .map_err(storage)?
                .map(|_| oldest)
        } else {
            floor.map(|seq| seq + 1)
        };
        (events, next, head)
    };
    events.reverse();

    let mut conflicts: HashMap<Seq, (String, bool)> = HashMap::new();
    let in_conflict = |ev: &WorkspaceEvent| {
        matches!(
            ev.meta.conflict_status,
            ConflictStatus::WriteWriteConflict { .. }
        )
    };
    if events.iter().any(in_conflict) {
        for c in db
            .list_conflicts(branch.as_ref(), ConflictStatusFilter::All, None)
            .map_err(storage)?
        {
            conflicts.insert(c.event_seq, (c.conflict_id, c.status == "Open"));
        }
    }
    snapshot.commit().map_err(storage)?;

    let events: Vec<Value> = events
        .iter()
        .map(|ev| {
            let mut event = Map::new();
            let mut put = |key: &str, value: Value| {
                event.insert(key.to_owned(), value);
            };
            put("seq", json!(ev.seq));
            put("timestamp_ns", json!(ev.timestamp_ns));
            put("branch_id", json!(ev.branch_id));
            put("op", json!(ev.op));
            put("rel_path", json!(ev.rel_path));
            put("dst_path", json!(ev.dst_path));
            put("actor_id", json!(ev.actor_id));
            put("session_id", json!(ev.session_id));
            put("tool_name", json!(ev.tool.tool_name));
            put("trust_level", json!(ev.trust_level));
            put("coalesced_count", json!(ev.meta.coalesced_count.max(1)));
            put("before_size", json!(ev.before_state.size));
            put("after_size", json!(ev.after_state.size));
            put("has_conflict", json!(in_conflict(ev)));
            if let Some((id, open)) = conflicts.get(&ev.seq) {
                put("conflict_id", json!(id));
                put("conflict_open", json!(open));
            }
            add_details(&mut event, ev);
            Value::Object(event)
        })
        .collect();
    Ok(json!({
        "branch": branch.as_ref().map_or("*", BranchId::as_str),
        "events": events,
        "head_seq": head,
        "next_before_seq": next_before,
        "next_after_seq": next_after,
        "has_more": next_before.is_some() || next_after < head,
    }))
}

#[derive(Default)]
struct Span {
    actor: String,
    events: u64,
    first_seq: i64,
    last_seq: i64,
    first_ns: i64,
    last_ns: i64,
}

impl Span {
    /// Rows arrive newest first.
    fn add(&mut self, seq: i64, ns: i64) {
        if self.events == 0 {
            (self.last_seq, self.last_ns, self.first_ns) = (seq, ns, ns);
        }
        self.events += 1;
        self.first_seq = seq;
        self.first_ns = self.first_ns.min(ns);
        self.last_ns = self.last_ns.max(ns);
    }
}

/// `GET /api/timeline/summary`: who worked when on which files, to choose what to show.
pub(super) fn api_summary(app: &UiAppState, query: &Query) -> ApiResult<Value> {
    let branch = branches_of(app, query)?;
    let buckets = number(query, "buckets")?
        .unwrap_or(120)
        .clamp(1, MAX_BUCKETS);
    let db = open_meta_db_ro(&app.state_dir)?;
    let snapshot = db.conn().unchecked_transaction().map_err(storage)?;
    let head = head_seq(&db, branch.as_ref())?;
    let of_branch = if branch.is_some() {
        "branch_id = ?1"
    } else {
        "?1 IS NULL"
    };

    let mut sessions: HashMap<(String, String), Span> = HashMap::new();
    let mut files: HashMap<String, Span> = HashMap::new();
    let mut times: Vec<(i64, i64)> = Vec::new();
    let mut more = false;
    {
        let sql = format!(
            "SELECT seq, timestamp_ns, actor_id, session_id, branch_id, rel_path, dst_path \
             FROM events WHERE {of_branch} ORDER BY seq DESC LIMIT {}",
            MAX_SUMMARIZED + 1
        );
        let mut stmt = db.conn().prepare(&sql).map_err(storage)?;
        let mut rows = stmt
            .query([branch.as_ref().map(BranchId::as_str)])
            .map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            if times.len() == MAX_SUMMARIZED {
                more = true;
                break;
            }
            let text = |i| row.get::<_, String>(i).map_err(storage);
            let number = |i| row.get::<_, i64>(i).map_err(storage);
            let (seq, ns) = (number(0)?, number(1)?);
            let (actor, session, on_branch) = (text(2)?, text(3)?, text(4)?);
            let dst: Option<String> = row.get(6).map_err(storage)?;
            times.push((seq, ns));
            let span = sessions.entry((session, on_branch)).or_default();
            span.actor = actor;
            span.add(seq, ns);
            // Restores and merges of the whole tree are recorded at the root.
            let path = dst.map_or_else(|| text(5), Ok)?;
            if path != RelPath::root().as_str() {
                let span = files.entry(path).or_default();
                span.add(seq, ns);
            }
        }
    }
    snapshot.commit().map_err(storage)?;

    let from_ns = times.iter().map(|t| t.1).min().unwrap_or(0);
    let to_ns = times.iter().map(|t| t.1).max().unwrap_or(0);
    let width = ((to_ns - from_ns) / buckets as i64 + 1).max(1);
    let mut density: BTreeMap<i64, Span> = BTreeMap::new();
    for &(seq, ns) in &times {
        density
            .entry((ns - from_ns) / width)
            .or_default()
            .add(seq, ns);
    }
    let density: Vec<Value> = density
        .iter()
        .map(|(i, span)| {
            json!({
                "index": i,
                "start_ns": from_ns + i * width,
                "events": span.events,
                "first_seq": span.first_seq,
                "last_seq": span.last_seq,
            })
        })
        .collect();

    let span_json = |span: &Span| {
        json!({
            "events": span.events,
            "first_seq": span.first_seq,
            "last_seq": span.last_seq,
            "first_ns": span.first_ns,
            "last_ns": span.last_ns,
        })
    };
    let mut sessions: Vec<_> = sessions.into_iter().collect();
    sessions.sort_by_key(|(_, span)| span.first_seq);
    let sessions: Vec<Value> = sessions
        .iter()
        .map(|((session, branch), span)| {
            let mut out = span_json(span);
            out["session_id"] = json!(session);
            out["branch_id"] = json!(branch);
            out["actor_id"] = json!(span.actor);
            out
        })
        .collect();
    let files_total = files.len();
    let mut files: Vec<_> = files.into_iter().collect();
    files.sort_by_key(|(_, span)| std::cmp::Reverse(span.last_seq));
    files.truncate(MAX_SUMMARY_FILES);
    let files: Vec<Value> = files
        .iter()
        .map(|(path, span)| {
            let mut out = span_json(span);
            out["path"] = json!(path);
            out
        })
        .collect();
    Ok(json!({
        "branch": branch.as_ref().map_or("*", BranchId::as_str),
        "head_seq": head,
        "events_covered": times.len(),
        "older_events_exist": more,
        "from_ns": from_ns,
        "to_ns": to_ns,
        "bucket_ns": width,
        "buckets": density,
        "sessions": sessions,
        "files": files,
        "files_total": files_total,
    }))
}

/// Changed lines between two contents, counted like the side-by-side diff counts them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lines {
    Changed([usize; 3]),
    Binary,
    TooLarge,
    /// Purged, collected, or never stored.
    Unavailable,
}

type ContentPair = (Option<ContentHash>, Option<ContentHash>);

/// Line counts already worked out. Contents never change under their hash, so entries stay valid.
#[derive(Default)]
pub(super) struct LineCache(Mutex<HashMap<ContentPair, Lines>>);

impl LineCache {
    fn get(&self, key: &ContentPair) -> Option<Lines> {
        let cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        cache.get(key).copied()
    }

    fn put(&self, key: ContentPair, lines: Lines) {
        let mut cache = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.len() >= MAX_CACHED_LINES {
            cache.clear();
        }
        cache.insert(key, lines);
    }
}

struct LineCounter<'a> {
    app: &'a UiAppState,
    db: &'a MetaDb,
    cas: CasStore,
    started: Instant,
    counted: usize,
}

impl LineCounter<'_> {
    /// `None` when the time is up. At least one new pair is compared per request, so that asking
    /// again always gets further.
    fn count(&mut self, before: &FileState, after: &FileState) -> ApiResult<Option<Lines>> {
        let content = |state: &FileState| {
            (state.exists && state.kind != Some(FileKind::Dir)).then_some(state.content_hash)
        };
        // Exists, but its hash was not recorded.
        if content(before) == Some(None) || content(after) == Some(None) {
            return Ok(Some(Lines::Unavailable));
        }
        let key = (content(before).flatten(), content(after).flatten());
        if key.0 == key.1 {
            return Ok(Some(Lines::Changed([0; 3])));
        }
        if [(key.0, before), (key.1, after)]
            .iter()
            .any(|(hash, state)| hash.is_some() && state.size > MAX_LINE_BYTES)
        {
            return Ok(Some(Lines::TooLarge));
        }
        let present = |hash: &Option<ContentHash>| hash.is_none_or(|h| self.cas.contains(&h));
        // Not cached: the content can be stored again. And checked before the cache, because the
        // numbers of purged content are not to be shown.
        if !present(&key.0) || !present(&key.1) {
            return Ok(Some(Lines::Unavailable));
        }
        if let Some(lines) = self.app.lines.get(&key) {
            return Ok(Some(lines));
        }
        if self.counted > 0 && self.started.elapsed() >= LINE_BUDGET {
            return Ok(None);
        }
        self.counted += 1;
        let read = |hash: &Option<ContentHash>| {
            read_cas_or_tombstone_ro(&self.app.state_dir, self.db, hash.as_ref())
        };
        let (old, new) = match (read(&key.0), read(&key.1)) {
            (Ok(old), Ok(new)) => (old, new),
            (Err(EpochError::NotFound(_)), _) | (_, Err(EpochError::NotFound(_))) => {
                return Ok(Some(Lines::Unavailable));
            }
            (Err(err), _) | (_, Err(err)) => return Err(storage(err)),
        };
        let diff = compute_side_by_side_diff(&old, &new);
        let lines = if diff.is_binary {
            Lines::Binary
        } else {
            Lines::Changed([diff.added_lines, diff.deleted_lines, diff.modified_lines])
        };
        self.app.lines.put(key, lines);
        Ok(Some(lines))
    }

    /// The entry of one event, or `None` when the time is up.
    fn event(&mut self, ev: &WorkspaceEvent) -> ApiResult<Option<Value>> {
        let state = |item: &Option<TreeItemSnapshot>| snapshot_to_file_state(item.as_ref());
        let pairs: Vec<(FileState, FileState)> = match ev.meta.tree_deltas(ev.op) {
            Some(deltas) => {
                if deltas.len() > MAX_LINE_FILES {
                    return Ok(Some(json!({
                        "seq": ev.seq, "state": "too_large", "files": deltas.len(),
                    })));
                }
                deltas
                    .iter()
                    .map(|d| (state(&d.before), state(&d.after)))
                    .collect()
            }
            None => match ev.op {
                OpKind::Checkpoint | OpKind::Fork | OpKind::GitTransition | OpKind::Read => {
                    Vec::new()
                }
                _ => vec![(ev.before_state.clone(), ev.after_state.clone())],
            },
        };
        let mut sum = [0usize; 3];
        let mut not_counted = 0usize;
        let mut reason = "ok";
        for (before, after) in &pairs {
            let Some(lines) = self.count(before, after)? else {
                return Ok(None);
            };
            match lines {
                Lines::Changed(n) => (0..3).for_each(|i| sum[i] += n[i]),
                other => {
                    not_counted += 1;
                    reason = match other {
                        Lines::Binary => "binary",
                        Lines::TooLarge => "too_large",
                        _ => "unavailable",
                    };
                }
            }
        }
        if not_counted > 0 && not_counted == pairs.len() {
            return Ok(Some(json!({
                "seq": ev.seq, "state": reason, "files": pairs.len(),
            })));
        }
        Ok(Some(json!({
            "seq": ev.seq,
            "state": if not_counted > 0 { "partial" } else { "ok" },
            "added": sum[0],
            "deleted": sum[1],
            "modified": sum[2],
            "files": pairs.len(),
        })))
    }
}

/// `GET /api/line-stats?seqs=1,2,3`: changed lines of events. Not part of the events themselves,
/// because both versions of the file have to be read and compared.
pub(super) fn api_line_stats(app: &UiAppState, query: &Query) -> ApiResult<Value> {
    let raw = param(query, "seqs")
        .ok_or_else(|| ApiError::bad_request("缺少参数 seqs，例如 ?seqs=12,13"))?;
    let seqs: Vec<Seq> = raw
        .split(',')
        .map(|seq| seq.trim().parse())
        .collect::<std::result::Result<_, _>>()
        .map_err(|_| ApiError::bad_request(format!("非法的 seqs '{raw}'")))?;
    if seqs.len() > MAX_LINE_SEQS {
        return Err(ApiError::bad_request(format!(
            "seqs 一次最多 {MAX_LINE_SEQS} 个"
        )));
    }
    let db = open_meta_db_ro(&app.state_dir)?;
    let mut counter = LineCounter {
        app,
        db: &db,
        cas: CasStore::open_read_only(&app.state_dir, CasConfig::default()),
        started: Instant::now(),
        counted: 0,
    };
    let mut stats = Vec::with_capacity(seqs.len());
    let mut pending: Vec<Seq> = Vec::new();
    for (i, &seq) in seqs.iter().enumerate() {
        let found = db
            .query_history_ext(&HistoryFilterExt {
                since_seq: Some(seq),
                until_seq: Some(seq),
                limit: 1,
                ..HistoryFilterExt::default()
            })
            .map_err(storage)?;
        let Some(ev) = found.first() else {
            stats.push(json!({ "seq": seq, "state": "not_found" }));
            continue;
        };
        match counter.event(ev)? {
            Some(entry) => stats.push(entry),
            None => {
                pending.extend(&seqs[i..]);
                break;
            }
        }
    }
    Ok(json!({ "stats": stats, "pending": pending }))
}
