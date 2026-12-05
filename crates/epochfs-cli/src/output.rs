//! Day 3–5 (§7.1): Terminal timeline rendering, JSONL export, and summary formatting.

use std::path::Path;

use epochfs_core::model::{
    ActorId, BranchRecord, CheckpointRecord, ConflictRecord, ConflictResolveReport, ConflictStatus,
    ContentHash, FileState, RestoreReport, SessionId, WorkspaceEvent,
};
use epochfs_core::readset::{
    ClaimRecord, ClaimStatus, ClaimVerifyReport, HandoffBundle, HandoffVerifyReport,
    ReadSetStatusEntry, StaleReason,
};
use epochfs_core::security_gc::redact::redact_str;
use epochfs_core::version::WorkspaceStats;
use epochfs_core::wal_meta::FsckReport;
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityStateDirReport {
    pub path: String,
    pub mode: String,
    pub mode_ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityStatusReport {
    pub sensitive_rules: Vec<String>,
    pub redaction_rules: Vec<&'static str>,
    pub redaction_rule_count: usize,
    pub state_dir: SecurityStateDirReport,
    pub meta_db_mode_ok: bool,
    pub large_file_threshold_bytes: u64,
    pub env_capture: &'static str,
}

impl SecurityStatusReport {
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "sensitive_rules": self.sensitive_rules,
            "redaction_rules": self.redaction_rules,
            "redaction_rule_count": self.redaction_rule_count,
            "state_dir": {
                "path": self.state_dir.path,
                "mode": self.state_dir.mode,
                "mode_ok": self.state_dir.mode_ok,
            },
            "meta_db_mode_ok": self.meta_db_mode_ok,
            "large_file_threshold_bytes": self.large_file_threshold_bytes,
            "env_capture": self.env_capture,
        })
    }
}

pub fn print_security_status(report: &SecurityStatusReport) {
    println!(
        "state_dir: {} (mode={}, mode_ok={})\nmeta_db_mode_ok: {}\nlarge_file_threshold_bytes: {}\nenv_capture: {}\nsensitive_rules ({}): {}\nredaction_rules ({}): {}",
        report.state_dir.path,
        report.state_dir.mode,
        report.state_dir.mode_ok,
        report.meta_db_mode_ok,
        report.large_file_threshold_bytes,
        report.env_capture,
        report.sensitive_rules.len(),
        report.sensitive_rules.join(", "),
        report.redaction_rule_count,
        report.redaction_rules.join(", "),
    );
}

fn short_hash(state: &FileState) -> String {
    if !state.exists {
        return match &state.content_hash {
            Some(h) => format!("orphan:{}", short_digest(h)),
            None => "-".to_string(),
        };
    }
    match &state.content_hash {
        Some(h) => short_digest(h),
        None => format!(
            "{:?}",
            state.kind.unwrap_or(epochfs_core::model::FileKind::Dir)
        ),
    }
}

fn short_digest(hash: &ContentHash) -> String {
    let hex = hash.to_hex();
    hex[..8].to_string()
}

fn opt_short_digest(hash: Option<&ContentHash>) -> String {
    hash.map(short_digest).unwrap_or_else(|| "-".to_string())
}

pub fn format_history_line(ev: &WorkspaceEvent) -> String {
    let path_disp = match &ev.dst_path {
        Some(dst) => format!("{} -> {}", ev.rel_path, dst),
        None => ev.rel_path.to_string(),
    };
    let reason = ev
        .meta
        .audit_reason
        .as_deref()
        .map(|r| format!(" [{}]", redact_str(r)))
        .unwrap_or_default();
    let conflict = match &ev.meta.conflict_status {
        ConflictStatus::None => String::new(),
        ConflictStatus::WriteWriteConflict { base, prev, curr } => format!(
            " CONFLICT(base={},prev={},curr={})",
            opt_short_digest(base.as_ref()),
            opt_short_digest(prev.as_ref()),
            opt_short_digest(curr.as_ref()),
        ),
    };
    let recovery = ev
        .meta
        .recovery
        .as_ref()
        .map(|r| {
            let lf = r
                .lost_found_dir
                .as_deref()
                .map(|d| format!(",lost_found={d}"))
                .unwrap_or_default();
            format!(
                " RECOVERY(id={},aborted={},reverted={}{},quarantined={}{})",
                r.recovery_id,
                r.aborted_txs.len(),
                r.reverted_paths.len(),
                if r.reverted_paths_truncated { "+" } else { "" },
                r.quarantined_count,
                lf,
            )
        })
        .unwrap_or_default();
    format!(
        "#{:<5} {:?} branch={} path={} actor={}/{} tool={}({}) trust={:?}({:?}) {}..{} ops={}{}{}{}",
        ev.seq,
        ev.op,
        ev.branch_id,
        path_disp,
        ev.actor_id,
        ev.session_id,
        ev.tool.tool_name,
        ev.tool.pid,
        ev.trust_level,
        ev.evidence,
        short_hash(&ev.before_state),
        short_hash(&ev.after_state),
        ev.meta.coalesced_count.max(1),
        reason,
        conflict,
        recovery,
    )
}

pub fn print_history(events: &[WorkspaceEvent]) {
    if events.is_empty() {
        println!("no events found");
        return;
    }
    for ev in events {
        println!("{}", format_history_line(ev));
    }
}

pub fn print_stats(stats: &WorkspaceStats, bypass_rules: &[String]) {
    println!(
        "branch: {}\nevents: total={} write={} raw_write_ops={} coalescing_ratio={:.2}\nbypass: events={} raw_ops={}\ntree: entries={} logical_bytes={} root={}\ncas: objects={} logical_bytes={} physical_bytes={} dedup_ratio={:.4}\nbypass_rules: {}",
        stats.branch_id,
        stats.total_events,
        stats.write_events,
        stats.raw_write_ops,
        stats.coalescing_ratio,
        stats.bypass_events,
        stats.bypass_raw_ops,
        stats.tree_entries,
        stats.tree_logical_bytes,
        stats.tree_root,
        stats.cas_objects,
        stats.cas_logical_bytes,
        stats.cas_physical_bytes,
        stats.cas_dedup_ratio,
        bypass_rules.join(", ")
    );
}

pub fn print_checkpoint_record(cp: &CheckpointRecord, show_handles: bool) {
    println!(
        "cp_id: {}\nname: {}\nbranch: {}\nseq: {}\ntree_root: {}\nnote: {}\ncreated_ns: {}\nin_flight_handles: {}",
        cp.cp_id,
        cp.name,
        cp.branch_id,
        cp.seq,
        cp.tree_root,
        cp.note.as_deref().unwrap_or("(none)"),
        cp.created_ns,
        cp.in_flight_handles.len(),
    );
    if show_handles && !cp.in_flight_handles.is_empty() {
        for h in &cp.in_flight_handles {
            println!(
                "  - pid={} actor={}/{} path={} dirty={}",
                h.pid, h.actor_id, h.session_id, h.rel_path, h.dirty
            );
        }
    }
}

pub fn print_checkpoint_list(checkpoints: &[CheckpointRecord]) {
    if checkpoints.is_empty() {
        println!("no checkpoints found");
        return;
    }
    for cp in checkpoints {
        let note = cp
            .note
            .as_deref()
            .map(|n| format!(" note={n:?}"))
            .unwrap_or_default();
        println!(
            "#{} {} branch={} seq={} root={} in_flight={}{}",
            cp.cp_id,
            cp.name,
            cp.branch_id,
            cp.seq,
            short_digest(&cp.tree_root),
            cp.in_flight_handles.len(),
            note,
        );
    }
}

pub fn print_restore_report(report: &RestoreReport, force: bool) {
    println!(
        "branch: {}\ntarget_rev: {} (seq={})\naudit_seq: {}\nrestored_files: {}\ndeleted_files: {}",
        report.branch_id,
        report.target_rev,
        report.target_seq,
        report.audit_seq,
        report.restored_files,
        report.deleted_files,
    );
    if force || report.detached_handles > 0 {
        println!("detached_handles: {}", report.detached_handles);
    }
    println!(
        "note: .git/ protected (skipped={}), bypass paths preserved (skipped={})",
        report.skipped_git, report.skipped_bypass,
    );
}

pub fn print_branch_record(b: &BranchRecord) {
    let parent = match (&b.parent_branch, b.parent_seq) {
        (Some(pb), Some(pseq)) => format!("{pb}@seq:{pseq}"),
        (Some(pb), None) => pb.to_string(),
        _ => "(root)".to_string(),
    };
    println!(
        "branch: {}\nparent: {}\nfork_event_seq: {}\nhead_tree_root: {}\ncreated_ns: {}",
        b.branch_id, parent, b.fork_event_seq, b.head_tree_root, b.created_ns,
    );
}

pub fn print_branches(branches: &[BranchRecord]) {
    if branches.is_empty() {
        println!("no branches found");
        return;
    }
    for b in branches {
        let parent = match (&b.parent_branch, b.parent_seq) {
            (Some(pb), Some(pseq)) => format!("{pb}@seq:{pseq}"),
            (Some(pb), None) => pb.to_string(),
            _ => "-".to_string(),
        };
        println!(
            "{} parent={} fork_seq={} root={}",
            b.branch_id,
            parent,
            b.fork_event_seq,
            short_digest(&b.head_tree_root),
        );
    }
}

pub fn format_conflict_list_line(c: &ConflictRecord) -> String {
    let prev_actor = c.prev_actor.as_ref().map_or("-", ActorId::as_str);
    let prev_session = c.prev_session.as_ref().map_or("-", SessionId::as_str);
    let sidecar = c
        .sidecar_path
        .as_ref()
        .map(|p| format!(" sidecar={p}"))
        .unwrap_or_default();
    let resolved = match (c.resolved_seq, c.resolved_strategy) {
        (Some(seq), Some(strategy)) => format!(" resolved=@seq:{seq}({strategy})"),
        _ => String::new(),
    };
    format!(
        "{} [{}] branch={} seq={} path={} base={} prev={}/{}({}) curr={}/{}({}){}{}",
        c.conflict_id,
        c.status,
        c.branch_id,
        c.event_seq,
        c.rel_path,
        opt_short_digest(c.base_hash.as_ref()),
        prev_actor,
        prev_session,
        opt_short_digest(c.prev_hash.as_ref()),
        c.curr_actor,
        c.curr_session,
        opt_short_digest(c.curr_hash.as_ref()),
        sidecar,
        resolved,
    )
}

pub fn print_conflicts_list(conflicts: &[ConflictRecord]) {
    if conflicts.is_empty() {
        println!("no conflicts found");
        return;
    }
    for c in conflicts {
        println!("{}", format_conflict_list_line(c));
    }
}

pub fn print_conflict_record(c: &ConflictRecord) {
    let prev_who = match (&c.prev_actor, &c.prev_session) {
        (Some(a), Some(s)) => format!("{a}/{s}"),
        (Some(a), None) => a.to_string(),
        (None, Some(s)) => s.to_string(),
        (None, None) => "(unknown)".to_string(),
    };
    println!(
        "conflict_id: {}\nstatus: {}\nbranch: {}\nevent_seq: {}\npath: {}\nbase: {} (mode={}, size={})\nprev: {} ({}, mode={}, size={})\ncurr: {}/{} ({}, mode={}, size={})\nsidecar_path: {}\ncreated_ns: {}\nresolved_seq: {}\nresolved_strategy: {}\nresolved_ns: {}",
        c.conflict_id,
        c.status,
        c.branch_id,
        c.event_seq,
        c.rel_path,
        c.base_hash
            .as_ref()
            .map_or_else(|| "(none)".to_string(), ContentHash::to_hex),
        c.base_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.base_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.prev_hash
            .as_ref()
            .map_or_else(|| "(none)".to_string(), ContentHash::to_hex),
        prev_who,
        c.prev_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.prev_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.curr_actor,
        c.curr_session,
        c.curr_hash
            .as_ref()
            .map_or_else(|| "(none)".to_string(), ContentHash::to_hex),
        c.curr_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.curr_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.sidecar_path
            .as_ref()
            .map_or_else(|| "(none)".to_string(), |p| p.to_string()),
        c.created_ns,
        c.resolved_seq
            .map_or_else(|| "(none)".to_string(), |s| s.to_string()),
        c.resolved_strategy
            .map_or_else(|| "(none)".to_string(), |s| s.to_string()),
        c.resolved_ns
            .map_or_else(|| "(none)".to_string(), |n| n.to_string()),
    );
}

pub fn print_conflict_resolve_report(report: &ConflictResolveReport, force: bool) {
    println!(
        "conflict_id: {}\nbranch: {}\nevent_seq: {}\npath: {}\nstrategy: {}\naudit_seq: {}\nkept_hash: {}\nremoved_sidecar: {}\ndeleted_target: {}",
        report.conflict_id,
        report.branch_id,
        report.event_seq,
        report.rel_path,
        report.strategy,
        report.audit_seq,
        report
            .kept_hash
            .as_ref()
            .map_or_else(|| "(none)".to_string(), ContentHash::to_hex),
        report
            .removed_sidecar
            .as_ref()
            .map_or_else(|| "(none)".to_string(), |p| p.to_string()),
        report.deleted_target,
    );
    if force || report.detached_handles > 0 {
        println!("detached_handles: {}", report.detached_handles);
    }
}

pub fn print_fsck_report(report: &FsckReport) {
    let ws = report.ws_id.as_deref().unwrap_or("(unknown)");
    let status = if report.ok { "OK" } else { "FAILED" };
    println!(
        "fsck: {status} (mode={}, ws_id={ws}, branch={}, duration_ms={})\nstate_dir: {}\nwal: frames={} valid_len={} torn_tail_repaired={} committed={} replayed={} incomplete={} aborted={} invalid={}\ntemp: cas_tmp_removed={} staging_quarantined={} promote_quarantined={} state_tmp_removed={} skipped_live={} residue_remaining={}\ncas: referenced={} scanned={} verified={} mismatches={} dangling_refs={} tombstoned_refs={}\nlower_sync: triggered={} reason={} checked={} drifted={} reverted={} quarantined={} lost_found={} recovery_seq={}",
        report.mode,
        report.branch,
        report.duration_ms,
        report.state_dir,
        report.wal.frames,
        report.wal.valid_len,
        report.wal.torn_tail_repaired,
        report.wal.committed_txs,
        report.wal.replayed_txs,
        report.wal.incomplete_txs,
        report.wal.aborted_txs,
        report.wal.invalid_txs,
        report.temp.cas_tmp_removed,
        report.temp.staging_quarantined,
        report.temp.promote_quarantined,
        report.temp.state_tmp_removed,
        report.temp.skipped_live,
        report.temp.residue_remaining,
        report.cas.referenced_hashes,
        report.cas.objects_scanned,
        report.cas.objects_verified,
        report.cas.hash_mismatches,
        report.dangling_refs,
        report.tombstoned_refs,
        report.lower_sync.triggered,
        report.lower_sync.reason.as_deref().unwrap_or("-"),
        report.lower_sync.checked_paths,
        report.lower_sync.drifted_paths,
        report.lower_sync.reverted_paths,
        report.lower_sync.quarantined_paths,
        report.lower_sync.lost_found_dir.as_deref().unwrap_or("-"),
        report
            .lower_sync
            .recovery_event_seq
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
    );
    if !report.damaged_checkpoints.is_empty() {
        println!(
            "damaged_checkpoints: {}",
            report.damaged_checkpoints.join(", ")
        );
    }
    for d in &report.dangling {
        println!(
            "dangling: {} refs=[{}]",
            d.hash.to_hex(),
            d.references.join(", ")
        );
    }
    for w in &report.warnings {
        println!("warning: {w}");
    }
    for e in &report.errors {
        println!("error: {e}");
    }
}

pub fn format_stale_reason(reason: &StaleReason) -> String {
    let curr = opt_short_digest(reason.current_hash.as_ref());
    let culprit = reason.changed_by.as_deref().unwrap_or("-");
    let seq = reason
        .changed_at_seq
        .map_or_else(|| "-".to_string(), |s| format!("@seq:{s}"));
    let op = reason
        .op
        .map_or_else(|| "-".to_string(), |o| format!("{o:?}"));
    format!(
        "{} ({:?}: bound={} curr={} by={} {} op={})",
        reason.path,
        reason.reason,
        short_digest(&reason.bound_hash),
        curr,
        culprit,
        seq,
        op,
    )
}

pub fn print_readset_status(entries: &[ReadSetStatusEntry]) {
    if entries.is_empty() {
        println!("no readset entries found");
        return;
    }
    for entry in entries {
        println!(
            "{} [{:?}] branch={} session={} read={} curr={} first_seq={} last_read_ns={}",
            entry.rel_path,
            entry.status,
            entry.branch_id,
            entry.session_id,
            short_digest(&entry.content_hash),
            opt_short_digest(entry.current_hash.as_ref()),
            entry.first_seq,
            entry.last_read_ns,
        );
    }
}

pub fn print_claim_record(rec: &ClaimRecord) {
    let actor = rec.actor_id.as_ref().map_or("(none)", ActorId::as_str);
    println!(
        "claim_id: {}\nstatus: {:?}\nkind: {:?}\nbranch: {}\nsession: {}\nactor: {}\ncreated_seq: {}\ncreated_ns: {}\nsummary: {}\ndependencies: {}",
        rec.display_id,
        rec.status,
        rec.kind,
        rec.branch_id,
        rec.session_id,
        actor,
        rec.created_seq,
        rec.created_ns,
        rec.summary,
        rec.dependencies.len(),
    );
    for dep in &rec.dependencies {
        println!(
            "  - {} bound={} bound_seq={}",
            dep.rel_path,
            short_digest(&dep.bound_hash),
            dep.bound_seq
        );
    }
    if let Some(stale_seq) = rec.stale_seq {
        println!("stale_seq: {stale_seq}");
    }
    for reason in &rec.stale_reasons {
        println!("  stale: {}", format_stale_reason(reason));
    }
}

pub fn print_claims_list(claims: &[ClaimRecord]) {
    if claims.is_empty() {
        println!("no claims found");
        return;
    }
    for rec in claims {
        let actor = rec.actor_id.as_ref().map_or("-", ActorId::as_str);
        let stale_note = rec
            .stale_seq
            .map_or_else(String::new, |s| format!(" stale_seq={s}"));
        println!(
            "{} [{:?}] kind={:?} branch={} session={} actor={} deps={} seq={}{} summary={:?}",
            rec.display_id,
            rec.status,
            rec.kind,
            rec.branch_id,
            rec.session_id,
            actor,
            rec.dependencies.len(),
            rec.created_seq,
            stale_note,
            rec.summary,
        );
    }
}

pub fn print_claim_verify_reports(reports: &[ClaimVerifyReport], overall_status: ClaimStatus) {
    let stale_count = reports
        .iter()
        .filter(|r| r.status == ClaimStatus::Stale)
        .count();
    println!(
        "claims: {:?} (verified={}, stale={})",
        overall_status,
        reports.len(),
        stale_count,
    );
    for rep in reports {
        println!(
            "  {} [{:?}] (stored={:?}) kind={:?} branch={} session={} deps={} summary={:?}",
            rep.display_id,
            rep.status,
            rep.stored_status,
            rep.kind,
            rep.branch_id,
            rep.session_id,
            rep.covered_dependencies_count,
            rep.summary,
        );
        for reason in &rep.stale_reasons {
            println!("    stale: {}", format_stale_reason(reason));
        }
    }
    if let Some(first) = reports.first() {
        println!("coverage_note: {}", first.coverage_note);
    }
}

pub fn print_handoff_export_summary(out_path: &Path, bundle: &HandoffBundle) {
    let excluded: Vec<String> = bundle
        .excluded_stale_claims
        .iter()
        .map(|id| format!("clm-{id}"))
        .collect();
    println!(
        "out: {}\nformat: {}\nworkspace_id: {}\nbranch: {}\nsession: {}\nexported_seq: {}\ntree_root: {}\nbundle_digest: {}\nclaims: {}\nreadset: {}\nexcluded_stale_claims: {}",
        out_path.display(),
        bundle.format,
        bundle.workspace_id,
        bundle.branch_id,
        bundle.session_id,
        bundle.exported_seq,
        short_digest(&bundle.tree_root),
        bundle.bundle_digest,
        bundle.claims.len(),
        bundle.readset.len(),
        if excluded.is_empty() {
            "(none)".to_string()
        } else {
            excluded.join(", ")
        },
    );
    if let Some(cp) = &bundle.checkpoint {
        println!(
            "checkpoint: {} (seq={}, root={})",
            cp.name,
            cp.seq,
            short_digest(&cp.tree_root)
        );
    }
    for warn in &bundle.export_warnings {
        println!("warning: {warn}");
    }
}

pub fn print_handoff_verify_report(report: &HandoffVerifyReport) {
    println!(
        "verdict: {:?}\nstatus: {:?}\nintegrity_ok: {}\nworkspace_match: {}\nbranch: {}\ntree_root_match: {} (bundle={}, current={})\ncheckpoint_present: {}\ncovered_dependencies_count: {}\nclaims: {}\nreadset_changes: {}",
        report.verdict,
        report.status,
        report.integrity_ok,
        report.workspace_match,
        report.branch_id,
        report.tree_root_match,
        short_digest(&report.bundle_tree_root),
        short_digest(&report.current_tree_root),
        report
            .checkpoint_present
            .map_or_else(|| "(none)".to_string(), |b| b.to_string()),
        report.covered_dependencies_count,
        report.claims.len(),
        report.readset_changes.len(),
    );
    for claim in &report.claims {
        println!(
            "  claim {} [{:?}] kind={:?} deps={} summary={:?}",
            claim.display_id,
            claim.status,
            claim.kind,
            claim.covered_dependencies_count,
            claim.summary,
        );
        for reason in &claim.stale_reasons {
            println!("    stale: {}", format_stale_reason(reason));
        }
    }
    for change in &report.readset_changes {
        println!("  readset_stale: {}", format_stale_reason(change));
    }
    for reason in &report.reject_reasons {
        println!("reject_reason: {reason}");
    }
    println!("coverage_note: {}", report.coverage_note);
}

#[cfg(test)]
mod tests {
    use epochfs_core::model::{
        ActorId, BranchId, ConflictKeepStrategy, EventMeta, EvidenceSource, FileKind, InodeId,
        OpKind, RecoveryEventMeta, RelPath, SessionId, ToolContext, TrustLevel,
    };
    use epochfs_core::wal_meta::{
        CasVerifyReport, DanglingRef, FsckMode, LowerSyncReport, TempCleanReport, WalCheckReport,
    };

    use super::*;

    #[test]
    fn format_history_line_renders_trust_and_evidence() {
        let ev = WorkspaceEvent {
            seq: 7,
            tx_id: 3,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s1"),
            tool: ToolContext {
                tool_name: "python3".into(),
                pid: 4321,
                ppid: 1000,
                exe_basename: "python3".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/lib.rs").unwrap(),
            dst_path: None,
            inode_id: InodeId(11),
            before_state: FileState::default(),
            after_state: FileState {
                exists: true,
                kind: Some(FileKind::File),
                size: 4,
                mode: 0o644,
                content_hash: Some(ContentHash::of(b"test")),
            },
            meta: EventMeta::default(),
        };

        let line = format_history_line(&ev);
        assert!(line.contains("actor=agent:antigravity/agy-s1"), "{line}");
        assert!(line.contains("trust=L3(MountView)"), "{line}");
        assert!(!line.contains("CONFLICT("), "{line}");
    }

    #[test]
    fn format_history_line_renders_orphan_hash_and_conflict_status() {
        let h_prev = ContentHash::of(b"prev");
        let h_curr = ContentHash::of(b"curr");
        let h_orphan = ContentHash::of(b"orphan-bytes");
        let ev = WorkspaceEvent {
            seq: 19,
            tx_id: 8,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-s2"),
            tool: ToolContext {
                tool_name: "python3".into(),
                pid: 99,
                ppid: 1,
                exe_basename: "python3".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Write,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("doc.txt").unwrap(),
            dst_path: None,
            inode_id: InodeId(4),
            before_state: FileState::default(),
            after_state: FileState {
                exists: false,
                kind: Some(FileKind::File),
                size: 12,
                mode: 0o644,
                content_hash: Some(h_orphan),
            },
            meta: EventMeta {
                conflict_status: ConflictStatus::WriteWriteConflict {
                    base: None,
                    prev: Some(h_prev),
                    curr: Some(h_curr),
                },
                ..EventMeta::default()
            },
        };

        let line = format_history_line(&ev);
        let expected_orphan = format!("-..orphan:{}", &h_orphan.to_hex()[..8]);
        let expected_conflict = format!(
            " CONFLICT(base=-,prev={},curr={})",
            &h_prev.to_hex()[..8],
            &h_curr.to_hex()[..8]
        );
        assert!(line.contains(&expected_orphan), "{line}");
        assert!(line.ends_with(&expected_conflict), "{line}");
    }

    #[test]
    fn format_conflict_list_and_printers_cover_open_and_resolved() {
        let h_base = ContentHash::of(b"base");
        let h_prev = ContentHash::of(b"prev");
        let h_curr = ContentHash::of(b"curr");
        let rec = ConflictRecord {
            conflict_id: "cfl-7".to_string(),
            branch_id: BranchId::new("main"),
            event_seq: 7,
            rel_path: RelPath::new("shared.txt").unwrap(),
            status: "Resolved".to_string(),
            base_hash: Some(h_base),
            prev_hash: Some(h_prev),
            curr_hash: Some(h_curr),
            base_mode: Some(0o644),
            base_size: Some(4),
            prev_mode: Some(0o644),
            prev_size: Some(4),
            curr_mode: Some(0o644),
            curr_size: Some(4),
            prev_actor: Some(ActorId::new("agent:antigravity")),
            prev_session: Some(SessionId::new("agy-s1")),
            curr_actor: ActorId::new("agent:antigravity"),
            curr_session: SessionId::new("agy-s2"),
            sidecar_path: Some(RelPath::new("shared.txt.epochfs-conflict.agy-s1.1").unwrap()),
            created_ns: 1_700_000_000_000_000_000,
            resolved_seq: Some(12),
            resolved_strategy: Some(ConflictKeepStrategy::Prev),
            resolved_ns: Some(1_700_000_001_000_000_000),
        };
        let line = format_conflict_list_line(&rec);
        assert!(line.contains("cfl-7 [Resolved]"), "{line}");
        assert!(line.contains("resolved=@seq:12(prev)"), "{line}");
        assert!(
            line.contains("sidecar=shared.txt.epochfs-conflict.agy-s1.1"),
            "{line}"
        );

        print_conflicts_list(&[]);
        print_conflicts_list(std::slice::from_ref(&rec));
        print_conflict_record(&rec);

        let report = ConflictResolveReport {
            conflict_id: "cfl-7".to_string(),
            branch_id: BranchId::new("main"),
            event_seq: 7,
            rel_path: RelPath::new("shared.txt").unwrap(),
            strategy: ConflictKeepStrategy::Prev,
            audit_seq: 12,
            kept_hash: Some(h_prev),
            removed_sidecar: Some(RelPath::new("shared.txt.epochfs-conflict.agy-s1.1").unwrap()),
            deleted_target: false,
            detached_handles: 0,
        };
        print_conflict_resolve_report(&report, false);
        print_conflict_resolve_report(&report, true);
    }

    #[test]
    fn format_history_line_and_fsck_report_render_day7_fields() {
        let ev = WorkspaceEvent {
            seq: 21,
            tx_id: 9,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("system:epochfs"),
            session_id: SessionId::new("recovery"),
            tool: ToolContext {
                tool_name: "epochfs".into(),
                pid: 101,
                ppid: 1,
                exe_basename: "epochfs".into(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::RecoverySync,
            branch_id: BranchId::new("main"),
            rel_path: RelPath::root(),
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                audit_reason: Some("RecoverySync(reverted_uncommitted)".to_string()),
                recovery: Some(RecoveryEventMeta {
                    recovery_id: "1700-main".to_string(),
                    aborted_txs: vec![8],
                    reverted_paths: vec![RelPath::new("a.txt").unwrap()],
                    reverted_paths_truncated: false,
                    quarantined_count: 1,
                    lost_found_dir: Some("/tmp/state/lost+found/1700-main".to_string()),
                }),
                ..EventMeta::default()
            },
        };
        let line = format_history_line(&ev);
        assert!(line.contains("RecoverySync"), "{line}");
        assert!(
            line.contains("[RecoverySync(reverted_uncommitted)]"),
            "{line}"
        );
        assert!(
            line.contains("RECOVERY(id=1700-main,aborted=1,reverted=1,quarantined=1,lost_found=/tmp/state/lost+found/1700-main)"),
            "{line}"
        );

        let report = FsckReport {
            ws_id: Some("demo".to_string()),
            state_dir: "/tmp/state".to_string(),
            branch: "main".to_string(),
            mode: FsckMode::OfflineRepair,
            wal: WalCheckReport {
                frames: 4,
                valid_len: 512,
                torn_tail_repaired: true,
                committed_txs: 2,
                replayed_txs: 1,
                incomplete_txs: 1,
                aborted_txs: 1,
                invalid_txs: 0,
            },
            temp: TempCleanReport {
                cas_tmp_removed: 1,
                staging_quarantined: 1,
                promote_quarantined: 0,
                state_tmp_removed: 0,
                skipped_live: 0,
                residue_remaining: 0,
            },
            cas: CasVerifyReport {
                referenced_hashes: 3,
                objects_scanned: 3,
                objects_verified: 3,
                hash_mismatches: 0,
            },
            dangling_refs: 1,
            tombstoned_refs: 0,
            dangling: vec![DanglingRef {
                hash: ContentHash::of(b"missing"),
                references: vec!["checkpoint:cp0".to_string()],
            }],
            damaged_checkpoints: vec!["cp0".to_string()],
            lower_sync: LowerSyncReport {
                triggered: true,
                reason: Some("unclean_shutdown".to_string()),
                checked_paths: 2,
                drifted_paths: 1,
                reverted_paths: 1,
                quarantined_paths: 1,
                lost_found_dir: Some("/tmp/state/lost+found/1700-main".to_string()),
                recovery_event_seq: Some(21),
            },
            errors: vec!["dangling CAS ref".to_string()],
            warnings: vec!["online coalesce lag".to_string()],
            ok: false,
            duration_ms: 12,
        };
        print_fsck_report(&report);
    }

    #[test]
    fn day8_printers_cover_readset_claims_and_handoff() {
        use epochfs_core::readset::{
            COVERAGE_NOTE, ClaimDependency, ClaimKind, HandoffCheckpoint, HandoffReadSetItem,
            HandoffVerdict, StaleCause,
        };

        let h1 = ContentHash::of(b"v1");
        let h2 = ContentHash::of(b"v2");
        let reason = StaleReason {
            path: RelPath::new("src/lib.rs").unwrap(),
            bound_hash: h1,
            current_hash: Some(h2),
            reason: StaleCause::Modified,
            changed_by: Some("agent:antigravity/agy-s2".to_string()),
            changed_by_actor: Some(ActorId::new("agent:antigravity")),
            changed_by_session: Some(SessionId::new("agy-s2")),
            changed_by_tool: Some("write_file".to_string()),
            changed_at_seq: Some(9),
            op: Some(OpKind::Write),
        };
        let formatted = format_stale_reason(&reason);
        assert!(formatted.contains("src/lib.rs"), "{formatted}");
        assert!(
            formatted.contains("agent:antigravity/agy-s2"),
            "{formatted}"
        );
        assert!(formatted.contains("@seq:9"), "{formatted}");

        let rs_entries = vec![ReadSetStatusEntry {
            session_id: SessionId::new("agy-s1"),
            branch_id: BranchId::new("main"),
            rel_path: RelPath::new("src/lib.rs").unwrap(),
            content_hash: h1,
            first_seq: 1,
            last_read_ns: 100,
            current_hash: Some(h2),
            status: ClaimStatus::Stale,
        }];
        print_readset_status(&[]);
        print_readset_status(&rs_entries);

        let rec = ClaimRecord {
            claim_id: 1,
            display_id: "clm-1".to_string(),
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::TestResult,
            summary: "unit tests pass".to_string(),
            dependencies: vec![ClaimDependency {
                rel_path: RelPath::new("src/lib.rs").unwrap(),
                bound_hash: h1,
                bound_seq: 1,
            }],
            status: ClaimStatus::Stale,
            created_seq: 2,
            created_ns: 200,
            stale_seq: Some(9),
            stale_reasons: vec![reason.clone()],
        };
        print_claim_record(&rec);
        print_claims_list(&[]);
        print_claims_list(std::slice::from_ref(&rec));

        let verify_rep = ClaimVerifyReport {
            claim_id: 1,
            display_id: "clm-1".to_string(),
            kind: ClaimKind::TestResult,
            summary: "unit tests pass".to_string(),
            session_id: SessionId::new("agy-s1"),
            branch_id: BranchId::new("main"),
            status: ClaimStatus::Stale,
            stored_status: ClaimStatus::Fresh,
            covered_dependencies_count: 1,
            stale_reasons: vec![reason.clone()],
            coverage_note: COVERAGE_NOTE.to_string(),
        };
        print_claim_verify_reports(std::slice::from_ref(&verify_rep), ClaimStatus::Stale);

        let bundle = HandoffBundle {
            format: "epochfs-handoff/v1".to_string(),
            workspace_id: "demo".to_string(),
            branch_id: BranchId::new("main"),
            session_id: SessionId::new("agy-s1"),
            exported_seq: 5,
            exported_ns: 500,
            tree_root: h1,
            checkpoint: Some(HandoffCheckpoint {
                name: "cp-1".to_string(),
                seq: 5,
                tree_root: h1,
            }),
            readset: vec![HandoffReadSetItem {
                rel_path: RelPath::new("src/lib.rs").unwrap(),
                content_hash: h1,
                first_seq: 1,
            }],
            claims: vec![rec],
            excluded_stale_claims: vec![2],
            export_warnings: vec!["excluded stale entry".to_string()],
            coverage_note: COVERAGE_NOTE.to_string(),
            bundle_digest: "deadbeef".to_string(),
        };
        print_handoff_export_summary(Path::new("/tmp/handoff.json"), &bundle);

        let hv_rep = HandoffVerifyReport {
            verdict: HandoffVerdict::Reject,
            status: ClaimStatus::Stale,
            integrity_ok: true,
            workspace_match: true,
            branch_id: BranchId::new("main"),
            tree_root_match: false,
            bundle_tree_root: h1,
            current_tree_root: h2,
            checkpoint_present: Some(true),
            claims: vec![verify_rep],
            readset_changes: vec![reason],
            covered_dependencies_count: 1,
            reject_reasons: vec!["claim clm-1 has 1 stale dependency(s)".to_string()],
            coverage_note: COVERAGE_NOTE.to_string(),
        };
        print_handoff_verify_report(&hv_rep);
    }
}
