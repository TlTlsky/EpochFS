//! Day 3–5 (§7.1): Terminal timeline rendering, JSONL export, and summary formatting.

use epochfs_core::model::{
    ActorId, BranchRecord, CheckpointRecord, ConflictRecord, ConflictResolveReport, ConflictStatus,
    ContentHash, FileState, RestoreReport, SessionId, WorkspaceEvent,
};
use epochfs_core::version::WorkspaceStats;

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
        .map(|r| format!(" [{r}]"))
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
    format!(
        "#{:<5} {:?} branch={} path={} actor={}/{} tool={}({}) trust={:?}({:?}) {}..{} ops={}{}{}",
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

#[cfg(test)]
mod tests {
    use epochfs_core::model::{
        ActorId, BranchId, ConflictKeepStrategy, EventMeta, EvidenceSource, FileKind, InodeId,
        OpKind, RelPath, SessionId, ToolContext, TrustLevel,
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
}
