//! Claim registration, verification, and staleness propagation.

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;

use rusqlite::types::Value;
use rusqlite::{
    Connection, OptionalExtension, Transaction, TransactionBehavior, params, params_from_iter,
};

use crate::model::{
    ActorId, BranchId, ContentHash, EpochError, FileKind, FileState, OpKind, RelPath, Result, Seq,
    SessionId, WorkspaceEvent,
};
use crate::readset::{
    COVERAGE_NOTE, ClaimDependency, ClaimFilter, ClaimKind, ClaimRecord, ClaimStatus,
    ClaimVerifyReport, CulpritInfo, RegisterClaim, StaleCause, StaleReason, build_stale_reason,
    collapse_latest_per_path,
};

use super::events::{decode_row, max_seq_for_branch_conn};
use super::history::{get_branch_row_conn, last_writer_for_path_conn};
use super::readset::list_readset_conn;
use super::{MetaDb, from_i64, str_to_enum, table_columns_conn, table_exists_conn, to_i64};

impl MetaDb {
    /// Resolves the culprit event that invalidated `path` away from `bound_hash` after `bound_seq`.
    pub fn find_culprit_for_dep(
        &self,
        branch_id: &BranchId,
        path: &RelPath,
        bound_hash: &ContentHash,
        bound_seq: Seq,
    ) -> Result<Option<CulpritInfo>> {
        find_culprit_for_dep_conn(&self.conn, branch_id, path, bound_hash, bound_seq)
    }

    pub(crate) fn register_claim_tx(
        &mut self,
        req: &RegisterClaim,
        normalized_paths: Option<&[RelPath]>,
        created_ns: i64,
    ) -> Result<ClaimRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let readset_entries = list_readset_conn(&tx, Some(&req.session_id), Some(&req.branch_id))?;
        let latest = collapse_latest_per_path(readset_entries);

        let dependencies: Vec<ClaimDependency> = match normalized_paths {
            None => {
                if latest.is_empty() {
                    return Err(EpochError::InvalidArgument(format!(
                        "session '{}' has an empty ReadSet on branch '{}'; read files through the mount first",
                        req.session_id, req.branch_id
                    )));
                }
                latest
                    .into_values()
                    .map(|e| ClaimDependency {
                        rel_path: e.rel_path,
                        bound_hash: e.content_hash,
                        bound_seq: e.first_seq,
                    })
                    .collect()
            }
            Some(paths) => {
                let mut deps = Vec::with_capacity(paths.len());
                for p in paths {
                    let Some(entry) = latest.get(p) else {
                        return Err(EpochError::InvalidArgument(format!(
                            "path '{p}' is not in session ReadSet; read it through the mount first"
                        )));
                    };
                    deps.push(ClaimDependency {
                        rel_path: entry.rel_path.clone(),
                        bound_hash: entry.content_hash,
                        bound_seq: entry.first_seq,
                    });
                }
                deps
            }
        };

        let created_seq = max_seq_for_branch_conn(&tx, &req.branch_id)?.unwrap_or(0);
        let mut stale_reasons = Vec::new();
        for dep in &dependencies {
            if let Some(reason) = check_dep_conn(&tx, &req.branch_id, dep, None)? {
                stale_reasons.push(reason);
            }
        }

        let (status, stale_seq, stale_reason_json) = if stale_reasons.is_empty() {
            (ClaimStatus::Fresh, None, None)
        } else {
            let s_seq = stale_reasons
                .iter()
                .filter_map(|r| r.changed_at_seq)
                .max()
                .unwrap_or(created_seq);
            (
                ClaimStatus::Stale,
                Some(s_seq),
                Some(serde_json::to_string(&stale_reasons)?),
            )
        };

        let deps_json = serde_json::to_string(&dependencies)?;
        let actor_str = req.actor_id.as_ref().map_or("", ActorId::as_str);
        tx.execute(
            "INSERT INTO claims (session_id, kind, summary, deps, status, created_seq, stale_reason, branch_id, actor_id, created_ns, stale_seq) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                req.session_id.as_str(),
                req.kind.as_str(),
                req.summary.as_str(),
                deps_json,
                status.as_str(),
                to_i64(created_seq, "created_seq")?,
                stale_reason_json.as_deref(),
                req.branch_id.as_str(),
                actor_str,
                created_ns,
                stale_seq.map(|s| to_i64(s, "stale_seq")).transpose()?,
            ],
        )?;
        let claim_id = u64::try_from(tx.last_insert_rowid())
            .map_err(|_| EpochError::Storage("negative claim_id".into()))?;

        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO claim_deps (claim_id, branch_id, rel_path, bound_hash, bound_seq) VALUES (?1, ?2, ?3, ?4, ?5)",
                )?;
            let cid_i64 = to_i64(claim_id, "claim_id")?;
            for dep in &dependencies {
                stmt.execute(params![
                    cid_i64,
                    req.branch_id.as_str(),
                    dep.rel_path.as_str(),
                    dep.bound_hash.to_hex(),
                    to_i64(dep.bound_seq, "bound_seq")?,
                ])?;
            }
        }

        tx.commit()?;
        Ok(ClaimRecord {
            claim_id,
            display_id: format!("clm-{claim_id}"),
            branch_id: req.branch_id.clone(),
            session_id: req.session_id.clone(),
            actor_id: req.actor_id.clone().filter(|a| !a.as_str().is_empty()),
            kind: req.kind,
            summary: req.summary.clone(),
            dependencies,
            status,
            created_seq,
            created_ns,
            stale_seq,
            stale_reasons,
        })
    }

    pub(crate) fn verify_claims_tx(
        &mut self,
        filter: &ClaimFilter,
    ) -> Result<Vec<ClaimVerifyReport>> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let claims = list_claims_conn(&tx, filter)?;
        if !filter.ids.is_empty() {
            let found_ids: HashSet<u64> = claims.iter().map(|c| c.claim_id).collect();
            for &id in &filter.ids {
                if !found_ids.contains(&id) {
                    return Err(EpochError::NotFound(format!("claim clm-{id} not found")));
                }
            }
        }

        let windows = load_claim_windows(&tx, &claims)?;
        let mut reports = Vec::with_capacity(claims.len());
        for claim in claims {
            let stored_status = claim.status;
            let (status, stale_reasons) = if stored_status == ClaimStatus::Stale {
                (ClaimStatus::Stale, claim.stale_reasons)
            } else {
                let reasons = check_claim_conn(&tx, &claim, windows.get(&claim.branch_id))?;
                if reasons.is_empty() {
                    (ClaimStatus::Fresh, Vec::new())
                } else {
                    let branch_max = max_seq_for_branch_conn(&tx, &claim.branch_id)?.unwrap_or(0);
                    let stale_seq = reasons
                        .iter()
                        .filter_map(|r| r.changed_at_seq)
                        .max()
                        .unwrap_or(branch_max);
                    let reasons_json = serde_json::to_string(&reasons)?;
                    tx.execute(
                        "UPDATE claims SET status = 'Stale', stale_seq = ?1, stale_reason = ?2 WHERE claim_id = ?3 AND status = 'Fresh'",
                        params![
                            to_i64(stale_seq, "stale_seq")?,
                            reasons_json,
                            to_i64(claim.claim_id, "claim_id")?,
                        ],
                    )?;
                    (ClaimStatus::Stale, reasons)
                }
            };

            reports.push(ClaimVerifyReport {
                claim_id: claim.claim_id,
                display_id: claim.display_id,
                kind: claim.kind,
                summary: claim.summary,
                session_id: claim.session_id,
                branch_id: claim.branch_id,
                status,
                stored_status,
                covered_dependencies_count: claim.dependencies.len(),
                stale_reasons,
                coverage_note: COVERAGE_NOTE.to_string(),
            });
        }

        tx.commit()?;
        Ok(reports)
    }

    pub(crate) fn list_claims_ro(&self, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
        list_claims_conn(&self.conn, filter)
    }

    /// Returns the stale reasons of each claim without writing to `meta.db`, applying the same rule
    /// as [`MetaDb::verify_claims_tx`]. Reasons already recorded are kept.
    pub(crate) fn evaluate_claims_ro(
        &self,
        claims: &[ClaimRecord],
    ) -> Result<Vec<Vec<StaleReason>>> {
        let windows = load_claim_windows(&self.conn, claims)?;
        claims
            .iter()
            .map(|c| {
                if c.stale_reasons.is_empty() {
                    check_claim_conn(&self.conn, c, windows.get(&c.branch_id))
                } else {
                    Ok(c.stale_reasons.clone())
                }
            })
            .collect()
    }

    /// Checks dependencies bound on `source_branch` against `target_branch`.
    ///
    /// Each group pairs its dependencies with the sequence at which their binding was last
    /// confirmed; the result holds the stale reasons of each group, in order.
    pub(crate) fn check_bound_deps(
        &self,
        target_branch: &BranchId,
        source_branch: &BranchId,
        groups: &[(Seq, Vec<ClaimDependency>)],
    ) -> Result<Vec<Vec<StaleReason>>> {
        // Per-branch sequence maxima may predate the fork event; nothing before it can matter.
        let floor = fork_event_seq_conn(&self.conn, source_branch)?;
        let window = ChangeWindow::load(
            &self.conn,
            target_branch,
            groups
                .iter()
                .map(|(seq, _)| *seq)
                .min()
                .unwrap_or(0)
                .max(floor),
            groups.iter().flat_map(|(_, deps)| deps),
        )?;
        groups
            .iter()
            .map(|(seq, deps)| {
                let mut reasons = Vec::new();
                for dep in deps {
                    let scope = Some((&window, (*seq).max(floor)));
                    if let Some(r) = check_dep_conn(&self.conn, target_branch, dep, scope)? {
                        reasons.push(r);
                    }
                }
                Ok(reasons)
            })
            .collect()
    }

    /// Lists all `(rel_path, bound_hash)` pairs recorded in `claim_deps`.
    pub fn list_all_claim_dep_hashes(&self) -> Result<Vec<(String, ContentHash)>> {
        if !self.table_exists("claim_deps")? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT rel_path, bound_hash FROM claim_deps")?;
        let rows = stmt.query_map([], |r| {
            let rel: String = r.get(0)?;
            let hex: String = r.get(1)?;
            Ok((rel, hex))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (rel, hex) = row?;
            out.push((rel, ContentHash::from_str(&hex)?));
        }
        Ok(out)
    }
}

fn is_dir_ancestor(ancestor: &RelPath, path: &RelPath) -> bool {
    !ancestor.is_root()
        && path
            .as_str()
            .strip_prefix(ancestor.as_str())
            .is_some_and(|rest| rest.starts_with('/'))
}

fn path_and_ancestors(path: &RelPath) -> Vec<String> {
    let mut out = Vec::new();
    if path.is_root() {
        return out;
    }
    let s = path.as_str();
    out.push(s.to_owned());
    let mut cur = s;
    while let Some(idx) = cur.rfind('/') {
        cur = &cur[..idx];
        if !cur.is_empty() {
            out.push(cur.to_owned());
        }
    }
    out
}

fn event_matches_dep_path(ev: &WorkspaceEvent, path: &RelPath) -> bool {
    if ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path) {
        return true;
    }
    if let Some(ref dst) = ev.dst_path
        && (dst == path || is_dir_ancestor(dst, path))
    {
        return true;
    }
    if let Some(deltas) = ev.meta.tree_deltas(ev.op)
        && deltas
            .iter()
            .any(|d| d.rel_path == *path || is_dir_ancestor(&d.rel_path, path))
    {
        return true;
    }
    false
}

fn culprit_from_event(ev: &WorkspaceEvent) -> CulpritInfo {
    CulpritInfo::from_parts(
        ev.actor_id.clone(),
        ev.session_id.clone(),
        ev.tool.tool_name.clone(),
        ev.seq,
        ev.op,
    )
}

fn classify_tree_entry_row(
    te_kind: Option<String>,
    te_blake3: Option<String>,
    bound_hash: &ContentHash,
) -> Result<Option<(StaleCause, Option<ContentHash>)>> {
    let current_hash = te_blake3
        .as_deref()
        .map(ContentHash::from_str)
        .transpose()?;
    match te_kind.as_deref() {
        None => Ok(Some((StaleCause::Deleted, None))),
        Some("File") => {
            if current_hash == Some(*bound_hash) {
                Ok(None)
            } else {
                Ok(Some((StaleCause::Modified, current_hash)))
            }
        }
        Some(_) => Ok(Some((StaleCause::NotAFile, current_hash))),
    }
}

/// Tree-changing events, in branch-lineage order, that touch a set of dependency paths.
///
/// Comparing content alone misses `A -> B -> A`, so verification also replays what happened to
/// each path since its binding was last confirmed.
struct ChangeWindow {
    events: Vec<WorkspaceEvent>,
}

impl ChangeWindow {
    /// Loads events after `since` visible from `branch`, including ancestors up to each fork point.
    fn load<'a>(
        conn: &Connection,
        branch: &BranchId,
        since: Seq,
        deps: impl Iterator<Item = &'a ClaimDependency>,
    ) -> Result<Self> {
        let paths: HashSet<String> = deps.flat_map(|d| path_and_ancestors(&d.rel_path)).collect();
        let mut events = Vec::new();
        if paths.is_empty() {
            return Ok(Self { events });
        }

        let mut segments = Vec::new();
        let mut cur = branch.clone();
        let mut upper = Seq::MAX >> 1;
        while upper > since {
            segments.push((cur.clone(), upper));
            if cur.as_str() == "main" {
                break;
            }
            let Some(rec) = get_branch_row_conn(conn, &cur)? else {
                break;
            };
            let (Some(parent), Some(parent_seq)) = (rec.parent_branch, rec.parent_seq) else {
                break;
            };
            upper = upper.min(parent_seq);
            cur = parent;
        }

        // `+branch_id` makes SQLite walk the `seq` range instead of the whole branch index.
        let mut stmt = conn.prepare_cached(
            "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta \
             FROM events \
             WHERE +branch_id = ?1 AND seq > ?2 AND seq <= ?3 \
             AND op NOT IN ('Read', 'Checkpoint', 'Fork', 'Purge', 'BypassWrite', 'GitTransition', 'RecoverySync') \
             ORDER BY seq ASC",
        )?;
        for (seg_branch, hi) in segments.iter().rev() {
            let mut rows = stmt.query(params![
                seg_branch.as_str(),
                to_i64(since, "since")?,
                to_i64(*hi, "upper_seq")?,
            ])?;
            while let Some(row) = rows.next()? {
                // Decode the JSON columns only for events that can matter.
                let touches = |idx: usize| -> Result<bool> {
                    let raw: Option<String> = row.get(idx)?;
                    Ok(raw.is_some_and(|p| paths.contains(&p)))
                };
                let op: String = row.get(11)?;
                if matches!(op.as_str(), "Restore" | "Merge") || touches(13)? || touches(14)? {
                    events.push(decode_row(row)?);
                }
            }
        }
        Ok(Self { events })
    }

    /// Finds the first event after `since` that moved `path` away from `bound_hash`.
    fn first_divergence(
        &self,
        path: &RelPath,
        bound_hash: &ContentHash,
        since: Seq,
    ) -> Option<(&WorkspaceEvent, StaleCause)> {
        first_divergence(self.events.iter(), path, bound_hash, since)
    }
}

fn first_divergence<'e>(
    events: impl Iterator<Item = &'e WorkspaceEvent>,
    path: &RelPath,
    bound_hash: &ContentHash,
    since: Seq,
) -> Option<(&'e WorkspaceEvent, StaleCause)> {
    events
        .filter(|ev| ev.seq > since)
        .find_map(|ev| divergence_cause(ev, path, bound_hash).map(|cause| (ev, cause)))
}

/// Returns why `ev` left `path` without the bound content, or `None` if the content survived it.
///
/// Events that never update the branch tree (bypass, Git and recovery markers) are ignored.
fn divergence_cause(
    ev: &WorkspaceEvent,
    path: &RelPath,
    bound_hash: &ContentHash,
) -> Option<StaleCause> {
    let state_cause = |exists: bool, kind: FileKind, hash: Option<ContentHash>| {
        if !exists {
            Some(StaleCause::Deleted)
        } else if kind != FileKind::File {
            Some(StaleCause::NotAFile)
        } else if hash != Some(*bound_hash) {
            Some(StaleCause::Modified)
        } else {
            None
        }
    };
    let file_state_cause = |st: &FileState| {
        state_cause(
            st.exists,
            st.kind.unwrap_or(FileKind::File),
            st.content_hash,
        )
    };
    let on_path = ev.rel_path == *path;
    let above_path = is_dir_ancestor(&ev.rel_path, path);

    match ev.op {
        OpKind::Create | OpKind::Write | OpKind::Truncate if on_path => {
            file_state_cause(&ev.after_state)
        }
        OpKind::Mkdir | OpKind::Symlink if on_path => Some(StaleCause::NotAFile),
        OpKind::Unlink if on_path => Some(StaleCause::Deleted),
        OpKind::Rmdir if on_path || above_path => Some(StaleCause::Deleted),
        OpKind::Rename => {
            let on_dst = ev.dst_path.as_ref() == Some(path);
            if ev.meta.audit_reason.as_deref() == Some("rename_exchange") {
                let above_dst = ev
                    .dst_path
                    .as_ref()
                    .is_some_and(|d| is_dir_ancestor(d, path));
                if on_path {
                    file_state_cause(&ev.before_state)
                } else if on_dst {
                    file_state_cause(&ev.after_state)
                } else {
                    (above_path || above_dst).then_some(StaleCause::Modified)
                }
            } else if on_dst {
                file_state_cause(&ev.after_state)
            } else {
                (on_path || above_path).then_some(StaleCause::Deleted)
            }
        }
        OpKind::Restore | OpKind::Merge => {
            let deltas = ev.meta.tree_deltas(ev.op)?;
            if let Some(delta) = deltas.iter().find(|d| d.rel_path == *path) {
                return match &delta.after {
                    Some(snap) => state_cause(true, snap.kind, snap.content_hash),
                    None => Some(StaleCause::Deleted),
                };
            }
            deltas
                .iter()
                .any(|d| {
                    is_dir_ancestor(&d.rel_path, path)
                        && d.after.as_ref().is_none_or(|s| s.kind != FileKind::Dir)
                })
                .then_some(StaleCause::Deleted)
        }
        _ => None,
    }
}

fn fork_event_seq_conn(conn: &Connection, branch: &BranchId) -> Result<Seq> {
    if branch.as_str() == "main" {
        return Ok(0);
    }
    Ok(get_branch_row_conn(conn, branch)?.map_or(0, |rec| rec.fork_event_seq))
}

/// Loads one change window per branch, covering every still-fresh claim on it.
fn load_claim_windows(
    conn: &Connection,
    claims: &[ClaimRecord],
) -> Result<BTreeMap<BranchId, ChangeWindow>> {
    let mut by_branch: BTreeMap<&BranchId, Vec<&ClaimRecord>> = BTreeMap::new();
    for claim in claims.iter().filter(|c| c.status == ClaimStatus::Fresh) {
        by_branch.entry(&claim.branch_id).or_default().push(claim);
    }
    let mut out = BTreeMap::new();
    for (branch, fresh) in by_branch {
        let since = fresh.iter().map(|c| c.created_seq).min().unwrap_or(0);
        let window = ChangeWindow::load(
            conn,
            branch,
            since.max(fork_event_seq_conn(conn, branch)?),
            fresh.iter().flat_map(|c| &c.dependencies),
        )?;
        out.insert(branch.clone(), window);
    }
    Ok(out)
}

/// Checks every dependency of `claim` on its own branch; changes count from its creation.
fn check_claim_conn(
    conn: &Connection,
    claim: &ClaimRecord,
    window: Option<&ChangeWindow>,
) -> Result<Vec<StaleReason>> {
    let mut reasons = Vec::new();
    for dep in &claim.dependencies {
        let scope = window.map(|w| (w, claim.created_seq));
        if let Some(reason) = check_dep_conn(conn, &claim.branch_id, dep, scope)? {
            reasons.push(reason);
        }
    }
    Ok(reasons)
}

/// The single freshness rule shared by claim and handoff verification.
///
/// A dependency is stale when the live tree no longer holds the bound content, or when `scope`
/// (a change window and the sequence at which the binding was last confirmed) shows that the
/// content changed in between and was changed back.
fn check_dep_conn(
    conn: &Connection,
    branch_id: &BranchId,
    dep: &ClaimDependency,
    scope: Option<(&ChangeWindow, Seq)>,
) -> Result<Option<StaleReason>> {
    let (rel_path, bound_hash) = (&dep.rel_path, dep.bound_hash);
    let (te_kind, te_blake3) = tree_row_conn(conn, branch_id, rel_path)?;
    if let Some((cause, current_hash)) = classify_tree_entry_row(te_kind, te_blake3, &bound_hash)? {
        let culprit =
            find_culprit_for_dep_conn(conn, branch_id, rel_path, &bound_hash, dep.bound_seq)?;
        return Ok(Some(build_stale_reason(
            rel_path.clone(),
            bound_hash,
            current_hash,
            cause,
            culprit,
        )));
    }
    Ok(scope
        .and_then(|(window, since)| window.first_divergence(rel_path, &bound_hash, since))
        .map(|(ev, cause)| reverted_reason(rel_path.clone(), bound_hash, cause, ev)))
}

fn reverted_reason(
    path: RelPath,
    bound_hash: ContentHash,
    cause: StaleCause,
    ev: &WorkspaceEvent,
) -> StaleReason {
    StaleReason {
        content_reverted: true,
        ..build_stale_reason(
            path,
            bound_hash,
            Some(bound_hash),
            cause,
            Some(culprit_from_event(ev)),
        )
    }
}

/// Points a stored reason at the live tree: what the file holds now, and whether that is the
/// bound content again. Who changed it first, and how, stays as recorded.
fn refresh_live_state(
    conn: &Connection,
    branch_id: &BranchId,
    reason: &mut StaleReason,
) -> Result<()> {
    let (kind, blake3) = tree_row_conn(conn, branch_id, &reason.path)?;
    let mismatch = classify_tree_entry_row(kind, blake3, &reason.bound_hash)?;
    reason.content_reverted = mismatch.is_none();
    reason.current_hash = mismatch.map_or(Some(reason.bound_hash), |(_, hash)| hash);
    Ok(())
}

fn tree_row_conn(
    conn: &Connection,
    branch_id: &BranchId,
    rel_path: &RelPath,
) -> Result<(Option<String>, Option<String>)> {
    let row: Option<(String, Option<String>)> = conn
        .prepare_cached(
            "SELECT kind, blake3 FROM tree_entries WHERE branch_id = ?1 AND rel_path = ?2",
        )?
        .query_row(params![branch_id.as_str(), rel_path.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    Ok(row.map_or((None, None), |(kind, blake3)| (Some(kind), blake3)))
}

pub(super) fn mark_stale_claims_for_tx(
    tx: &Transaction<'_>,
    events: &[WorkspaceEvent],
) -> Result<()> {
    let mut by_branch: BTreeMap<&str, Vec<&WorkspaceEvent>> = BTreeMap::new();
    for ev in events {
        by_branch.entry(ev.branch_id.as_str()).or_default().push(ev);
    }

    for (branch_str, branch_events) in by_branch {
        let non_meta_events: Vec<&WorkspaceEvent> = branch_events
            .iter()
            .copied()
            .filter(|ev| !matches!(ev.op, OpKind::Read | OpKind::Checkpoint))
            .collect();
        if non_meta_events.is_empty() {
            continue;
        }

        let has_fresh: Option<i64> = tx
            .prepare_cached(
                "SELECT 1 FROM claims WHERE status = 'Fresh' AND branch_id = ?1 LIMIT 1",
            )?
            .query_row(params![branch_str], |r| r.get(0))
            .optional()?;
        if has_fresh.is_none() {
            continue;
        }

        let tx_max_seq = branch_events.iter().map(|e| e.seq).max().unwrap_or(0);
        let stale_seq_i64 = to_i64(tx_max_seq, "stale_seq")?;
        // One batch may contain both halves of an `A -> B -> A` change.
        let touched: HashSet<&str> = non_meta_events
            .iter()
            .flat_map(|ev| {
                let deltas = ev.meta.tree_deltas(ev.op).unwrap_or_default().iter();
                std::iter::once(&ev.rel_path)
                    .chain(&ev.dst_path)
                    .chain(deltas.map(|d| &d.rel_path))
            })
            .map(RelPath::as_str)
            .collect();

        let mut stale_by_claim: BTreeMap<i64, Vec<StaleReason>> = BTreeMap::new();
        {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT c.claim_id, d.rel_path, d.bound_hash, te.kind, te.blake3, c.created_seq \
                     FROM claims c \
                     JOIN claim_deps d ON c.claim_id = d.claim_id \
                     LEFT JOIN tree_entries te ON te.branch_id = d.branch_id AND te.rel_path = d.rel_path \
                     WHERE c.status = 'Fresh' AND c.branch_id = ?1 \
                     ORDER BY c.claim_id ASC, d.rel_path ASC",
                )?;
            let mut rows = stmt.query(params![branch_str])?;
            while let Some(row) = rows.next()? {
                let claim_id: i64 = row.get(0)?;
                let rel_path_raw: String = row.get(1)?;
                let bound_hash_raw: String = row.get(2)?;
                let te_kind: Option<String> = row.get(3)?;
                let te_blake3: Option<String> = row.get(4)?;

                let bound_hash = ContentHash::from_str(&bound_hash_raw)?;
                let Some((cause, current_hash)) =
                    classify_tree_entry_row(te_kind, te_blake3, &bound_hash)?
                else {
                    let path = RelPath::new(&rel_path_raw)?;
                    if !path_and_ancestors(&path)
                        .iter()
                        .any(|p| touched.contains(p.as_str()))
                    {
                        continue;
                    }
                    let created_seq = from_i64(row.get(5)?, "created_seq")?;
                    if let Some((ev, cause)) = first_divergence(
                        non_meta_events.iter().copied(),
                        &path,
                        &bound_hash,
                        created_seq,
                    ) {
                        stale_by_claim
                            .entry(claim_id)
                            .or_default()
                            .push(reverted_reason(path, bound_hash, cause, ev));
                    }
                    continue;
                };
                let path = RelPath::new(&rel_path_raw)?;
                let culprit = non_meta_events
                    .iter()
                    .rev()
                    .copied()
                    .find(|ev| event_matches_dep_path(ev, &path))
                    .or_else(|| non_meta_events.last().copied())
                    .map(culprit_from_event);
                stale_by_claim
                    .entry(claim_id)
                    .or_default()
                    .push(build_stale_reason(
                        path,
                        bound_hash,
                        current_hash,
                        cause,
                        culprit,
                    ));
            }
        }

        if !stale_by_claim.is_empty() {
            let mut upd = tx
                .prepare_cached(
                    "UPDATE claims SET status = 'Stale', stale_seq = ?1, stale_reason = ?2 WHERE claim_id = ?3 AND status = 'Fresh'",
                )?;
            for (claim_id, reasons) in stale_by_claim {
                let reasons_json = serde_json::to_string(&reasons)?;
                upd.execute(params![stale_seq_i64, reasons_json, claim_id])?;
            }
        }
    }
    Ok(())
}

fn find_culprit_for_dep_conn(
    conn: &Connection,
    branch_id: &BranchId,
    path: &RelPath,
    bound_hash: &ContentHash,
    bound_seq: Seq,
) -> Result<Option<CulpritInfo>> {
    let candidates = path_and_ancestors(path);
    if candidates.is_empty() {
        return Ok(None);
    }

    let mut args: Vec<Value> = vec![
        Value::Text(branch_id.as_str().to_owned()),
        Value::Integer(to_i64(bound_seq, "bound_seq")?),
    ];
    let mut placeholders = Vec::with_capacity(candidates.len());
    for c in &candidates {
        args.push(Value::Text(c.clone()));
        placeholders.push(format!("?{}", args.len()));
    }
    let in_list = placeholders.join(", ");
    let sql = format!(
        "SELECT seq, tx_id, timestamp_ns, actor_id, session_id, tool_name, pid, ppid, exe_basename, trust_level, evidence, op, branch_id, rel_path, dst_path, inode_id, before_state, after_state, meta \
         FROM events \
         WHERE branch_id = ?1 AND seq > ?2 AND op NOT IN ('Read', 'Checkpoint', 'Fork') \
         AND (rel_path IN ({in_list}) OR dst_path IN ({in_list}) OR op IN ('Restore', 'Merge')) \
         ORDER BY seq ASC"
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(args.iter()), |r| Ok(decode_row(r)))?;

    let mut candidate: Option<WorkspaceEvent> = None;
    for row in rows {
        let ev = row??;
        apply_event_to_culprit_state(&ev, path, bound_hash, &mut candidate);
    }

    if let Some(ev) = candidate {
        return Ok(Some(culprit_from_event(&ev)));
    }

    if let Some((actor_id, session_id, seq)) = last_writer_for_path_conn(conn, branch_id, path)? {
        let meta_row: Option<(String, String)> = conn
            .query_row(
                "SELECT tool_name, op FROM events WHERE seq = ?1",
                params![to_i64(seq, "seq")?],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((tool_name, op_raw)) = meta_row {
            let op: OpKind = str_to_enum(&op_raw)?;
            return Ok(Some(CulpritInfo::from_parts(
                actor_id, session_id, tool_name, seq, op,
            )));
        }
    }

    Ok(None)
}

fn apply_event_to_culprit_state(
    ev: &WorkspaceEvent,
    path: &RelPath,
    bound_hash: &ContentHash,
    candidate: &mut Option<WorkspaceEvent>,
) {
    match ev.op {
        OpKind::Create
        | OpKind::Write
        | OpKind::Truncate
        | OpKind::Chmod
        | OpKind::Mkdir
        | OpKind::Symlink => {
            if !ev.after_state.exists {
                return;
            }
            let default_kind = match ev.op {
                OpKind::Mkdir => FileKind::Dir,
                OpKind::Symlink => FileKind::Symlink,
                _ => FileKind::File,
            };
            let kind = ev.after_state.kind.unwrap_or(default_kind);
            if ev.rel_path == *path {
                if kind == FileKind::File && ev.after_state.content_hash == Some(*bound_hash) {
                    *candidate = None;
                } else if candidate.is_none() {
                    *candidate = Some(ev.clone());
                }
            } else if is_dir_ancestor(&ev.rel_path, path)
                && kind != FileKind::Dir
                && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Unlink => {
            if ev.rel_path == *path && candidate.is_none() {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Rmdir => {
            if (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path)) && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Rename => {
            let is_exchange = ev.meta.audit_reason.as_deref() == Some("rename_exchange");
            if is_exchange {
                if ev.rel_path == *path {
                    let kind = ev.before_state.kind.unwrap_or(FileKind::File);
                    if ev.before_state.exists
                        && kind == FileKind::File
                        && ev.before_state.content_hash == Some(*bound_hash)
                    {
                        *candidate = None;
                    } else if candidate.is_none() {
                        *candidate = Some(ev.clone());
                    }
                } else if ev.dst_path.as_ref() == Some(path) {
                    let kind = ev.after_state.kind.unwrap_or(FileKind::File);
                    if ev.after_state.exists
                        && kind == FileKind::File
                        && ev.after_state.content_hash == Some(*bound_hash)
                    {
                        *candidate = None;
                    } else if candidate.is_none() {
                        *candidate = Some(ev.clone());
                    }
                } else if (is_dir_ancestor(&ev.rel_path, path)
                    || ev
                        .dst_path
                        .as_ref()
                        .is_some_and(|d| is_dir_ancestor(d, path)))
                    && candidate.is_none()
                {
                    *candidate = Some(ev.clone());
                }
            } else if ev.dst_path.as_ref() == Some(path) {
                let kind = ev.after_state.kind.unwrap_or(FileKind::File);
                if ev.after_state.exists
                    && kind == FileKind::File
                    && ev.after_state.content_hash == Some(*bound_hash)
                {
                    *candidate = None;
                } else if candidate.is_none() {
                    *candidate = Some(ev.clone());
                }
            } else if (ev.rel_path == *path
                || is_dir_ancestor(&ev.rel_path, path)
                || ev
                    .dst_path
                    .as_ref()
                    .is_some_and(|d| is_dir_ancestor(d, path)))
                && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Restore | OpKind::Merge => {
            if let Some(deltas) = ev.meta.tree_deltas(ev.op) {
                if let Some(delta) = deltas.iter().find(|d| d.rel_path == *path) {
                    match &delta.after {
                        Some(snap)
                            if snap.kind == FileKind::File
                                && snap.content_hash == Some(*bound_hash) =>
                        {
                            *candidate = None;
                        }
                        _ => {
                            if candidate.is_none() {
                                *candidate = Some(ev.clone());
                            }
                        }
                    }
                } else if deltas.iter().any(|d| is_dir_ancestor(&d.rel_path, path))
                    && candidate.is_none()
                {
                    *candidate = Some(ev.clone());
                }
            }
        }
        OpKind::BypassWrite | OpKind::GitTransition | OpKind::RecoverySync => {
            if (ev.rel_path == *path || is_dir_ancestor(&ev.rel_path, path)) && candidate.is_none()
            {
                *candidate = Some(ev.clone());
            }
        }
        OpKind::Read | OpKind::Checkpoint | OpKind::Fork | OpKind::Purge => {}
    }
}

fn list_claims_conn(conn: &Connection, filter: &ClaimFilter) -> Result<Vec<ClaimRecord>> {
    if !table_exists_conn(conn, "claims")? {
        return Ok(Vec::new());
    }
    let cols = table_columns_conn(conn, "claims")?;
    let has_branch = cols.contains("branch_id");
    let has_actor = cols.contains("actor_id");
    let has_created_ns = cols.contains("created_ns");
    let has_stale_seq = cols.contains("stale_seq");
    let has_claim_deps = table_exists_conn(conn, "claim_deps")?;

    let branch_expr = if has_branch {
        "branch_id"
    } else {
        "'main' AS branch_id"
    };
    let actor_expr = if has_actor {
        "actor_id"
    } else {
        "'' AS actor_id"
    };
    let created_ns_expr = if has_created_ns {
        "created_ns"
    } else {
        "0 AS created_ns"
    };
    let stale_seq_expr = if has_stale_seq {
        "stale_seq"
    } else {
        "NULL AS stale_seq"
    };

    let mut sql = format!(
        "SELECT claim_id, session_id, kind, summary, deps, status, created_seq, stale_reason, \
         {branch_expr}, {actor_expr}, {created_ns_expr}, {stale_seq_expr} FROM claims"
    );
    let mut clauses: Vec<String> = Vec::new();
    let mut args: Vec<Value> = Vec::new();

    if let Some(ref branch) = filter.branch_id {
        if has_branch {
            args.push(Value::Text(branch.as_str().to_owned()));
            clauses.push(format!("branch_id = ?{}", args.len()));
        } else if branch.as_str() != "main" {
            clauses.push("1 = 0".to_string());
        }
    }
    if let Some(ref session) = filter.session_id {
        args.push(Value::Text(session.as_str().to_owned()));
        clauses.push(format!("session_id = ?{}", args.len()));
    }
    if let Some(status) = filter.status {
        args.push(Value::Text(status.as_str().to_owned()));
        clauses.push(format!("status = ?{}", args.len()));
    }
    if !filter.ids.is_empty() {
        let mut ph = Vec::with_capacity(filter.ids.len());
        for &id in &filter.ids {
            args.push(Value::Integer(to_i64(id, "claim_id")?));
            ph.push(format!("?{}", args.len()));
        }
        clauses.push(format!("claim_id IN ({})", ph.join(", ")));
    }
    if !clauses.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&clauses.join(" AND "));
    }
    sql.push_str(" ORDER BY claim_id ASC");

    struct RawClaimRow {
        claim_id: i64,
        session_id: String,
        kind: String,
        summary: String,
        deps: String,
        status: String,
        created_seq: i64,
        stale_reason: Option<String>,
        branch_id: String,
        actor_id: String,
        created_ns: i64,
        stale_seq: Option<i64>,
    }

    let mut stmt = conn.prepare(&sql)?;
    let raw_rows: Vec<RawClaimRow> = stmt
        .query_map(params_from_iter(args.iter()), |r| {
            Ok(RawClaimRow {
                claim_id: r.get(0)?,
                session_id: r.get(1)?,
                kind: r.get(2)?,
                summary: r.get(3)?,
                deps: r.get(4)?,
                status: r.get(5)?,
                created_seq: r.get(6)?,
                stale_reason: r.get(7)?,
                branch_id: r.get(8)?,
                actor_id: r.get(9)?,
                created_ns: r.get(10)?,
                stale_seq: r.get(11)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let mut out = Vec::with_capacity(raw_rows.len());
    for row in raw_rows {
        let claim_id = from_i64(row.claim_id, "claim_id")?;
        let dependencies = if has_claim_deps {
            let mut dep_stmt = conn
                .prepare_cached(
                    "SELECT rel_path, bound_hash, bound_seq FROM claim_deps WHERE claim_id = ?1 ORDER BY rel_path ASC",
                )?;
            let dep_rows = dep_stmt.query_map(params![row.claim_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })?;
            let mut deps = Vec::new();
            for dr in dep_rows {
                let (p, h, s) = dr?;
                deps.push(ClaimDependency {
                    rel_path: RelPath::new(&p)?,
                    bound_hash: ContentHash::from_str(&h)?,
                    bound_seq: from_i64(s, "bound_seq")?,
                });
            }
            if deps.is_empty() && !row.deps.trim().is_empty() {
                serde_json::from_str::<Vec<ClaimDependency>>(&row.deps).unwrap_or_default()
            } else {
                deps
            }
        } else if !row.deps.trim().is_empty() {
            serde_json::from_str::<Vec<ClaimDependency>>(&row.deps).unwrap_or_default()
        } else {
            Vec::new()
        };

        let branch_id = BranchId::new(row.branch_id);
        let mut stale_reasons = match row.stale_reason {
            Some(ref s) if !s.trim().is_empty() => serde_json::from_str::<Vec<StaleReason>>(s)?,
            _ => Vec::new(),
        };
        for reason in &mut stale_reasons {
            refresh_live_state(conn, &branch_id, reason)?;
        }

        out.push(ClaimRecord {
            claim_id,
            display_id: format!("clm-{claim_id}"),
            branch_id,
            session_id: SessionId::new(row.session_id),
            actor_id: (!row.actor_id.is_empty()).then(|| ActorId::new(row.actor_id)),
            kind: ClaimKind::from_str(&row.kind)?,
            summary: row.summary,
            dependencies,
            status: ClaimStatus::from_str(&row.status)?,
            created_seq: from_i64(row.created_seq, "created_seq")?,
            created_ns: row.created_ns,
            stale_seq: row
                .stale_seq
                .map(|s| from_i64(s, "stale_seq"))
                .transpose()?,
            stale_reasons,
        });
    }
    Ok(out)
}
