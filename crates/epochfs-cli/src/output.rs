//! Day 3–5 (§7.1): Terminal timeline rendering, JSONL export, and summary formatting.

use epochfs_core::model::{
    BranchRecord, CheckpointRecord, ContentHash, FileState, RestoreReport, WorkspaceEvent,
};
use epochfs_core::version::WorkspaceStats;

fn short_hash(state: &FileState) -> String {
    if !state.exists {
        return "-".to_string();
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
    format!(
        "#{:<5} {:?} branch={} path={} actor={}/{} tool={}({}) trust={:?}({:?}) {}..{} ops={}{}",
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

#[cfg(test)]
mod tests {
    use epochfs_core::model::{
        ActorId, BranchId, EventMeta, EvidenceSource, FileKind, InodeId, OpKind, RelPath,
        SessionId, ToolContext, TrustLevel,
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
    }
}
