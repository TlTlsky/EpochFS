//! Day 3–5 (§7.1): Terminal timeline rendering, JSONL export, and summary formatting.

use epochfs_core::model::{ContentHash, FileState, WorkspaceEvent};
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

pub fn print_history(events: &[WorkspaceEvent]) {
    if events.is_empty() {
        println!("no events found");
        return;
    }
    for ev in events {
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
        println!(
            "#{:<5} {:?} branch={} path={} actor={}/{} tool={}({}) trust={:?} {}..{} ops={}{}",
            ev.seq,
            ev.op,
            ev.branch_id,
            path_disp,
            ev.actor_id,
            ev.session_id,
            ev.tool.tool_name,
            ev.tool.pid,
            ev.trust_level,
            short_hash(&ev.before_state),
            short_hash(&ev.after_state),
            ev.meta.coalesced_count.max(1),
            reason,
        );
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
