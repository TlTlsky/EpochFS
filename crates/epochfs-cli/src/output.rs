//! Terminal timeline rendering, JSONL export, and summary formatting.

use std::path::Path;

use epochfs_core::model::{
    ActorId, BranchRecord, CheckpointRecord, ConflictKeepStrategy, ConflictRecord,
    ConflictResolveReport, ConflictStatus, ContentHash, EvidenceSource, FileKind, FileState,
    OpKind, RestoreReport, SessionId, WorkspaceEvent,
};
use epochfs_core::readset::{
    ClaimKind, ClaimRecord, ClaimStatus, ClaimVerifyReport, HandoffBundle, HandoffVerdict,
    HandoffVerifyReport, ReadSetStatusEntry, StaleCause, StaleReason,
};
use epochfs_core::security_gc::redact::redact_str;
use epochfs_core::version::WorkspaceStats;
use epochfs_core::wal_meta::{FsckMode, FsckReport};
use epochfs_core::workspace::serde::{self, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(crate = "self::serde")]
pub struct SecurityStateDirReport {
    pub path: String,
    pub mode: String,
    pub mode_ok: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(crate = "self::serde")]
pub struct SecurityStatusReport {
    pub sensitive_rules: Vec<String>,
    pub redaction_rules: Vec<&'static str>,
    pub redaction_rule_count: usize,
    pub state_dir: SecurityStateDirReport,
    pub meta_db_mode_ok: bool,
    pub large_file_threshold_bytes: u64,
    pub env_capture: &'static str,
}

pub fn print_security_status(report: &SecurityStatusReport) {
    localized!(
        println,
        "state_dir: {} (mode={}, mode_ok={})\nmeta_db_mode_ok: {}\nlarge_file_threshold_bytes: {}\nenv_capture: {}\nsensitive_rules ({}): {}\nredaction_rules ({}): {}",
        "状态目录：{}（权限={}，权限符合要求={}）\n元数据库权限符合要求：{}\n大文件阈值（字节）：{}\n环境变量采集：{}\n敏感文件规则（{}）：{}\n脱敏规则（{}）：{}",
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

fn none_label() -> &'static str {
    if crate::i18n::chinese() {
        "无"
    } else {
        "(none)"
    }
}

fn unknown_label() -> &'static str {
    if crate::i18n::chinese() {
        "未知"
    } else {
        "(unknown)"
    }
}

fn root_branch_label() -> &'static str {
    if crate::i18n::chinese() {
        "根分支"
    } else {
        "(root)"
    }
}

pub fn op_kind_zh(op: OpKind) -> &'static str {
    match op {
        OpKind::Create => "新建文件",
        OpKind::Write => "修改写入",
        OpKind::Truncate => "截断文件",
        OpKind::Unlink => "删除文件",
        OpKind::Rename => "重命名",
        OpKind::Mkdir => "新建目录",
        OpKind::Rmdir => "删除目录",
        OpKind::Symlink => "符号链接",
        OpKind::Chmod => "修改权限",
        OpKind::Read => "读取访问",
        OpKind::Checkpoint => "创建检查点",
        OpKind::Restore => "恢复检查点",
        OpKind::Fork => "派生分支",
        OpKind::GitTransition => "Git状态变更",
        OpKind::BypassWrite => "旁路写入",
        OpKind::RecoverySync => "崩溃恢复同步",
        OpKind::Purge => "敏感历史清洗",
        OpKind::Merge => "合并分支",
    }
}

fn op_kind_label(op: OpKind) -> String {
    if crate::i18n::chinese() {
        op_kind_zh(op).to_string()
    } else {
        format!("{op:?}")
    }
}

pub fn evidence_source_zh(ev: EvidenceSource) -> &'static str {
    match ev {
        EvidenceSource::MountView => "独立挂载视图",
        EvidenceSource::CgroupScope => "Cgroup进程组",
        EvidenceSource::ProcLineage => "进程父子谱系",
        EvidenceSource::PidCache => "PID缓存",
        EvidenceSource::SessionToken => "会话令牌",
        EvidenceSource::UntrackedUid => "系统UID",
        EvidenceSource::OpenHandle => "已打开句柄",
    }
}

fn evidence_source_label(ev: EvidenceSource) -> String {
    if crate::i18n::chinese() {
        evidence_source_zh(ev).to_string()
    } else {
        format!("{ev:?}")
    }
}

pub fn claim_kind_zh(kind: ClaimKind) -> &'static str {
    match kind {
        ClaimKind::TestResult => "测试结果",
        ClaimKind::Summary => "内容摘要",
        ClaimKind::RiskAnalysis => "风险分析",
        ClaimKind::CodeReview => "代码审查",
    }
}

fn claim_kind_label(kind: ClaimKind) -> String {
    if crate::i18n::chinese() {
        claim_kind_zh(kind).to_string()
    } else {
        format!("{kind:?}")
    }
}

pub fn conflict_status_zh(status: &ConflictStatus) -> &'static str {
    match status {
        ConflictStatus::None => "无冲突",
        ConflictStatus::WriteWriteConflict { .. } => "写入冲突",
    }
}

fn conflict_status_label(status: &ConflictStatus) -> &'static str {
    if crate::i18n::chinese() {
        conflict_status_zh(status)
    } else {
        match status {
            ConflictStatus::None => "NONE",
            ConflictStatus::WriteWriteConflict { .. } => "CONFLICT",
        }
    }
}

pub fn conflict_record_status_zh(status: &str) -> &str {
    match status {
        "Open" | "open" => "待裁决",
        "Resolved" | "resolved" => "已裁决",
        other => other,
    }
}

fn conflict_record_status_label(status: &str) -> &str {
    if crate::i18n::chinese() {
        conflict_record_status_zh(status)
    } else {
        status
    }
}

fn conflict_strategy_label(strategy: ConflictKeepStrategy) -> String {
    if crate::i18n::chinese() {
        match strategy {
            ConflictKeepStrategy::Prev => "前一版".to_string(),
            ConflictKeepStrategy::Curr => "当前版".to_string(),
            ConflictKeepStrategy::Base => "基线".to_string(),
        }
    } else {
        strategy.to_string()
    }
}

pub fn stale_cause_zh(cause: StaleCause) -> &'static str {
    match cause {
        StaleCause::Modified => "已修改",
        StaleCause::Deleted => "已删除",
        StaleCause::NotAFile => "非普通文件",
    }
}

fn stale_cause_label(cause: StaleCause) -> String {
    if crate::i18n::chinese() {
        stale_cause_zh(cause).to_string()
    } else {
        format!("{cause:?}")
    }
}

pub fn fsck_mode_zh(mode: FsckMode) -> &'static str {
    match mode {
        FsckMode::OfflineCheck => "离线只读检查",
        FsckMode::OfflineRepair => "离线检查与自愈",
        FsckMode::OnlineVerify => "在线只读核验",
    }
}

fn fsck_mode_label(mode: FsckMode) -> String {
    if crate::i18n::chinese() {
        fsck_mode_zh(mode).to_string()
    } else {
        mode.to_string()
    }
}

fn handoff_verdict_label(verdict: HandoffVerdict) -> String {
    if crate::i18n::chinese() {
        match verdict {
            HandoffVerdict::Accept => "通过".to_string(),
            HandoffVerdict::Reject => "拒收".to_string(),
        }
    } else {
        format!("{verdict:?}")
    }
}

fn short_hash(state: &FileState) -> String {
    if !state.exists {
        return match &state.content_hash {
            Some(h) => {
                if crate::i18n::chinese() {
                    format!("孤立:{}", short_digest(h))
                } else {
                    format!("orphan:{}", short_digest(h))
                }
            }
            None => "-".to_string(),
        };
    }
    match &state.content_hash {
        Some(h) => short_digest(h),
        None => {
            let kind = state.kind.unwrap_or(FileKind::Dir);
            if crate::i18n::chinese() {
                match kind {
                    FileKind::File => "文件".to_string(),
                    FileKind::Dir => "目录".to_string(),
                    FileKind::Symlink => "符号链接".to_string(),
                }
            } else {
                format!("{kind:?}")
            }
        }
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
        ConflictStatus::WriteWriteConflict { base, prev, curr } => localized!(
            format,
            " {}(base={},prev={},curr={})",
            " {}（基线={}，前一版={}，当前版={}）",
            conflict_status_label(&ev.meta.conflict_status),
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
            localized!(
                format,
                " RECOVERY(id={},aborted={},reverted={}{},quarantined={}{})",
                " 恢复（编号={}，已中止={}，已还原={}{}，已隔离={}{}）",
                r.recovery_id,
                r.aborted_txs.len(),
                r.reverted_paths.len(),
                if r.reverted_paths_truncated { "+" } else { "" },
                r.quarantined_count,
                lf,
            )
        })
        .unwrap_or_default();
    localized!(
        format,
        "#{:<5} {} branch={} path={} actor={}/{} tool={}({}) trust={:?}({}) {}..{} ops={}{}{}{}",
        "#{:<5} {} 分支={} 路径={} 操作者={}/{} 工具={}({}) 可信度={:?}({}) {}..{} 操作次数={}{}{}{}",
        ev.seq,
        op_kind_label(ev.op),
        ev.branch_id,
        path_disp,
        ev.actor_id,
        ev.session_id,
        ev.tool.tool_name,
        ev.tool.pid,
        ev.trust_level,
        evidence_source_label(ev.evidence),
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
        localized!(println, "no events found", "暂无历史事件");
        return;
    }
    for ev in events {
        println!("{}", format_history_line(ev));
    }
}

pub fn print_stats(stats: &WorkspaceStats, bypass_rules: &[String]) {
    localized!(
        println,
        "branch: {}\nevents: total={} write={} raw_write_ops={} coalescing_ratio={:.2}\nbypass: events={} raw_ops={}\ntree: entries={} logical_bytes={} root={}\ncas: objects={} logical_bytes={} physical_bytes={} dedup_ratio={:.4}\nbypass_rules: {}",
        "分支：{}\n事件：共 {} 条，写入 {} 条，原始写入 {} 次，写合并比 {:.2}\n旁路：{} 条事件，{} 次原始操作\n文件树：{} 个条目，{} 逻辑字节，根哈希={}\nCAS：{} 个对象，{} 逻辑字节，{} 物理字节，原去重比={:.4}\n旁路规则：{}",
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
    localized!(
        println,
        "cp_id: {}\nname: {}\nbranch: {}\nseq: {}\ntree_root: {}\nnote: {}\ncreated_ns: {}\nin_flight_handles: {}",
        "检查点编号：{}\n名称：{}\n分支：{}\n事件序号：{}\n文件树根哈希：{}\n备注：{}\n创建时间（纳秒）：{}\n活动句柄数：{}",
        cp.cp_id,
        cp.name,
        cp.branch_id,
        cp.seq,
        cp.tree_root,
        cp.note.as_deref().unwrap_or(none_label()),
        cp.created_ns,
        cp.in_flight_handles.len(),
    );
    if show_handles && !cp.in_flight_handles.is_empty() {
        for h in &cp.in_flight_handles {
            localized!(
                println,
                "  - pid={} actor={}/{} path={} dirty={}",
                "  - 进程={} 操作者={}/{} 路径={} 有未写回数据={}",
                h.pid,
                h.actor_id,
                h.session_id,
                h.rel_path,
                h.dirty
            );
        }
    }
}

pub fn print_checkpoint_list(checkpoints: &[CheckpointRecord]) {
    if checkpoints.is_empty() {
        localized!(println, "no checkpoints found", "暂无检查点");
        return;
    }
    for cp in checkpoints {
        let note = cp
            .note
            .as_deref()
            .map(|n| localized!(format, " note={n:?}", " 备注={n:?}"))
            .unwrap_or_default();
        localized!(
            println,
            "#{} {} branch={} seq={} root={} in_flight={}{}",
            "检查点 #{} {} 分支={} 序号={} 根哈希={} 活动句柄={}{}",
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
    localized!(
        println,
        "branch: {}\ntarget_rev: {} (seq={})\naudit_seq: {}\nrestored_files: {}\ndeleted_files: {}",
        "分支：{}\n恢复目标：{}（序号={}）\n审计序号：{}\n已恢复文件数：{}\n已删除文件数：{}",
        report.branch_id,
        report.target_rev,
        report.target_seq,
        report.audit_seq,
        report.restored_files,
        report.deleted_files,
    );
    if force || report.detached_handles > 0 {
        localized!(
            println,
            "detached_handles: {}",
            "已分离句柄数：{}",
            report.detached_handles
        );
    }
    localized!(
        println,
        "note: .git/ protected (skipped={}), bypass paths preserved (skipped={})",
        "已保护 .git/ 目录（跳过 {} 项），已保留旁路路径（跳过 {} 项）",
        report.skipped_git,
        report.skipped_bypass,
    );
}

pub fn print_branch_record(b: &BranchRecord) {
    let parent = match (&b.parent_branch, b.parent_seq) {
        (Some(pb), Some(pseq)) => format!("{pb}@seq:{pseq}"),
        (Some(pb), None) => pb.to_string(),
        _ => root_branch_label().to_string(),
    };
    localized!(
        println,
        "branch: {}\nparent: {}\nfork_event_seq: {}\nhead_tree_root: {}\ncreated_ns: {}",
        "分支：{}\n父分支：{}\n分叉事件序号：{}\n当前文件树根哈希：{}\n创建时间（纳秒）：{}",
        b.branch_id,
        parent,
        b.fork_event_seq,
        b.head_tree_root,
        b.created_ns,
    );
}

pub fn print_branches(branches: &[BranchRecord]) {
    if branches.is_empty() {
        localized!(println, "no branches found", "暂无分支");
        return;
    }
    for b in branches {
        let parent = match (&b.parent_branch, b.parent_seq) {
            (Some(pb), Some(pseq)) => format!("{pb}@seq:{pseq}"),
            (Some(pb), None) => pb.to_string(),
            _ => "-".to_string(),
        };
        localized!(
            println,
            "{} parent={} fork_seq={} root={}",
            "{} 父分支={} 分叉序号={} 根哈希={}",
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
        .map(|p| localized!(format, " sidecar={p}", " 冲突副本={p}"))
        .unwrap_or_default();
    let resolved = match (c.resolved_seq, c.resolved_strategy) {
        (Some(seq), Some(strategy)) => localized!(
            format,
            " resolved=@seq:{seq}({})",
            " 已裁决=@seq:{seq}({})",
            conflict_strategy_label(strategy),
        ),
        _ => String::new(),
    };
    localized!(
        format,
        "{} [{}] branch={} seq={} path={} base={} prev={}/{}({}) curr={}/{}({}){}{}",
        "冲突 {} [{}] 分支={} 序号={} 路径={} 基线={} 前一版={}/{}({}) 当前版={}/{}({}){}{}",
        c.conflict_id,
        conflict_record_status_label(&c.status),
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
        localized!(println, "no conflicts found", "暂无写入冲突");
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
        (None, None) => unknown_label().to_string(),
    };
    let none = none_label();
    localized!(
        println,
        "conflict_id: {}\nstatus: {}\nbranch: {}\nevent_seq: {}\npath: {}\nbase: {} (mode={}, size={})\nprev: {} ({}, mode={}, size={})\ncurr: {}/{} ({}, mode={}, size={})\nsidecar_path: {}\ncreated_ns: {}\nresolved_seq: {}\nresolved_strategy: {}\nresolved_ns: {}",
        "冲突编号：{}\n状态：{}\n分支：{}\n事件序号：{}\n路径：{}\n基线：{}（权限={}，大小={}）\n前一版：{}（{}，权限={}，大小={}）\n当前版：{}/{}（{}，权限={}，大小={}）\n冲突副本：{}\n创建时间（纳秒）：{}\n裁决序号：{}\n裁决策略：{}\n裁决时间（纳秒）：{}",
        c.conflict_id,
        conflict_record_status_label(&c.status),
        c.branch_id,
        c.event_seq,
        c.rel_path,
        c.base_hash
            .as_ref()
            .map_or_else(|| none.to_string(), ContentHash::to_hex),
        c.base_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.base_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.prev_hash
            .as_ref()
            .map_or_else(|| none.to_string(), ContentHash::to_hex),
        prev_who,
        c.prev_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.prev_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.curr_actor,
        c.curr_session,
        c.curr_hash
            .as_ref()
            .map_or_else(|| none.to_string(), ContentHash::to_hex),
        c.curr_mode
            .map_or_else(|| "-".to_string(), |m| format!("{m:#o}")),
        c.curr_size
            .map_or_else(|| "-".to_string(), |s| s.to_string()),
        c.sidecar_path
            .as_ref()
            .map_or_else(|| none.to_string(), |p| p.to_string()),
        c.created_ns,
        c.resolved_seq
            .map_or_else(|| none.to_string(), |s| s.to_string()),
        c.resolved_strategy
            .map_or_else(|| none.to_string(), conflict_strategy_label),
        c.resolved_ns
            .map_or_else(|| none.to_string(), |n| n.to_string()),
    );
}

pub fn print_conflict_resolve_report(report: &ConflictResolveReport, force: bool) {
    let none = none_label();
    localized!(
        println,
        "conflict_id: {}\nbranch: {}\nevent_seq: {}\npath: {}\nstrategy: {}\naudit_seq: {}\nkept_hash: {}\nremoved_sidecar: {}\ndeleted_target: {}",
        "已裁决冲突：{}\n分支：{}\n事件序号：{}\n路径：{}\n裁决策略：{}\n审计序号：{}\n保留内容哈希：{}\n移除的冲突副本：{}\n已删除目标：{}",
        report.conflict_id,
        report.branch_id,
        report.event_seq,
        report.rel_path,
        conflict_strategy_label(report.strategy),
        report.audit_seq,
        report
            .kept_hash
            .as_ref()
            .map_or_else(|| none.to_string(), ContentHash::to_hex),
        report
            .removed_sidecar
            .as_ref()
            .map_or_else(|| none.to_string(), |p| p.to_string()),
        report.deleted_target,
    );
    if force || report.detached_handles > 0 {
        localized!(
            println,
            "detached_handles: {}",
            "已分离句柄数：{}",
            report.detached_handles
        );
    }
}

pub fn print_fsck_report(report: &FsckReport) {
    let ws = report.ws_id.as_deref().unwrap_or(unknown_label());
    let status = match (crate::i18n::chinese(), report.ok) {
        (true, true) => "通过",
        (true, false) => "未通过",
        (false, true) => "OK",
        (false, false) => "FAILED",
    };
    localized!(
        println,
        "fsck: {status} (mode={}, ws_id={ws}, branch={}, duration_ms={})\nstate_dir: {}\nwal: frames={} valid_len={} torn_tail_repaired={} committed={} replayed={} incomplete={} aborted={} invalid={}\ntemp: cas_tmp_removed={} staging_quarantined={} promote_quarantined={} state_tmp_removed={} skipped_live={} residue_remaining={}\ncas: referenced={} scanned={} verified={} mismatches={} dangling_refs={} tombstoned_refs={}\nlower_sync: triggered={} reason={} checked={} drifted={} reverted={} quarantined={} lost_found={} recovery_seq={}",
        "一致性检查：{status}（模式={}，工作区={ws}，分支={}，耗时={} 毫秒）\n状态目录：{}\nWAL：帧数={} 有效长度={} 已修复破损尾部={} 已提交={} 已重放={} 未完成={} 已中止={} 无效={}\n临时文件：已移除 CAS 临时文件={} 已隔离暂存文件={} 已隔离替换文件={} 已移除状态临时文件={} 跳过使用中={} 残留={}\nCAS：被引用={} 已扫描={} 已核验={} 哈希不符={} 悬空引用={} 已标记删除的引用={}\n底层目录同步：已触发={} 原因={} 已检查={} 偏离={} 已还原={} 已隔离={} 隔离目录={} 恢复序号={}",
        fsck_mode_label(report.mode),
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
    if report.cas.unstored_refs > 0 {
        localized!(
            println,
            "cas: unstored_refs={} (large files kept as a hash only, not lost)",
            "CAS：只保存哈希的大文件引用={}（按设置或旧格式没有保存内容，不是丢失）",
            report.cas.unstored_refs
        );
    }
    if !report.damaged_checkpoints.is_empty() {
        localized!(
            println,
            "damaged_checkpoints: {}",
            "受损检查点：{}",
            report.damaged_checkpoints.join(", ")
        );
    }
    for d in &report.dangling {
        localized!(
            println,
            "dangling: {} refs=[{}]",
            "悬空对象：{} 引用=[{}]",
            d.hash.to_hex(),
            d.references.join(", ")
        );
    }
    for w in &report.warnings {
        localized!(println, "warning: {w}", "警告：{w}");
    }
    if report.incremental_requested || report.incremental_used || report.watermark_seq.is_some() {
        let wm_disp = report
            .watermark_seq
            .map_or_else(|| "-".to_string(), |s| s.to_string());
        localized!(
            println,
            "incremental: requested={} used={} watermark_seq={}",
            "增量巡检：已请求={} 实际启用={} 水位线序号={}",
            report.incremental_requested,
            report.incremental_used,
            wm_disp,
        );
    }
    for e in &report.errors {
        localized!(println, "error: {e}", "错误：{e}");
    }
}

pub fn format_stale_reason(reason: &StaleReason) -> String {
    let curr = opt_short_digest(reason.current_hash.as_ref());
    let culprit = reason.changed_by.as_deref().unwrap_or("-");
    let seq = reason
        .changed_at_seq
        .map_or_else(|| "-".to_string(), |s| format!("@seq:{s}"));
    let op = reason.op.map_or_else(|| "-".to_string(), op_kind_label);
    let reverted = match (reason.content_reverted, crate::i18n::chinese()) {
        (false, _) => "",
        (true, false) => "; content changed back",
        (true, true) => "；内容已改回",
    };
    localized!(
        format,
        "{} ({}: bound={} curr={} by={} {} op={}{})",
        "{}（{}：绑定版本={} 当前版本={} 修改者={} {} 操作={}{}）",
        reason.path,
        stale_cause_label(reason.reason),
        short_digest(&reason.bound_hash),
        curr,
        culprit,
        seq,
        op,
        reverted,
    )
}

fn claim_status(status: ClaimStatus) -> &'static str {
    if !crate::i18n::chinese() {
        return status.as_str();
    }
    match status {
        ClaimStatus::Fresh => "有效",
        ClaimStatus::Stale => "已过期",
    }
}

fn coverage_note(note: &str) -> &str {
    if crate::i18n::chinese() && note == epochfs_core::readset::COVERAGE_NOTE {
        "仅覆盖本会话通过 EpochFS 读取的受控文件。挂载点外的文件、旁路路径（含 .git 和忽略规则匹配项）与未登记的推理不在跟踪范围内。"
    } else {
        note
    }
}

pub fn print_readset_status(entries: &[ReadSetStatusEntry]) {
    if entries.is_empty() {
        localized!(println, "no readset entries found", "暂无读取依赖");
        return;
    }
    for entry in entries {
        let actor = if entry.actor_id.as_str().is_empty() {
            "-"
        } else {
            entry.actor_id.as_str()
        };
        let tool = if entry.last_tool_name.is_empty() {
            "-"
        } else {
            entry.last_tool_name.as_str()
        };
        // Older workspaces do not record sources; their output stays as it was.
        let sources = if entry.sources.is_unknown() {
            String::new()
        } else {
            let label = if crate::i18n::chinese() {
                "读取来源"
            } else {
                "sources"
            };
            format!(" {label}={}", entry.sources.names().join(","))
        };
        localized!(
            println,
            "{} [{}] branch={} session={} actor={} tool={} trust={:?} read={} curr={} first_seq={} last_read_ns={}{}",
            "{} [{}] 分支={} 会话={} 主体={} 工具={} 可信等级={:?} 读取版本={} 当前版本={} 首次序号={} 最后读取时间（纳秒）={}{}",
            entry.rel_path,
            claim_status(entry.status),
            entry.branch_id,
            entry.session_id,
            actor,
            tool,
            entry.trust_level,
            short_digest(&entry.content_hash),
            opt_short_digest(entry.current_hash.as_ref()),
            entry.first_seq,
            entry.last_read_ns,
            sources,
        );
    }
}

pub fn print_claim_record(rec: &ClaimRecord) {
    let actor = rec.actor_id.as_ref().map_or(none_label(), ActorId::as_str);
    localized!(
        println,
        "claim_id: {}\nstatus: {}\nkind: {}\nbranch: {}\nsession: {}\nactor: {}\ncreated_seq: {}\ncreated_ns: {}\nsummary: {}\ndependencies: {}",
        "结论编号：{}\n适用状态：{}\n类别：{}\n分支：{}\n会话：{}\n操作者：{}\n创建序号：{}\n创建时间（纳秒）：{}\n摘要：{}\n依赖数：{}",
        rec.display_id,
        claim_status(rec.status),
        claim_kind_label(rec.kind),
        rec.branch_id,
        rec.session_id,
        actor,
        rec.created_seq,
        rec.created_ns,
        rec.summary,
        rec.dependencies.len(),
    );
    for dep in &rec.dependencies {
        localized!(
            println,
            "  - {} bound={} bound_seq={}",
            "  - {} 绑定版本={} 绑定序号={}",
            dep.rel_path,
            short_digest(&dep.bound_hash),
            dep.bound_seq
        );
    }
    if let Some(stale_seq) = rec.stale_seq {
        localized!(println, "stale_seq: {stale_seq}", "过期序号：{stale_seq}");
    }
    for reason in &rec.stale_reasons {
        localized!(
            println,
            "  stale: {}",
            "  已过期：{}",
            format_stale_reason(reason)
        );
    }
}

pub fn print_claims_list(claims: &[ClaimRecord]) {
    if claims.is_empty() {
        localized!(println, "no claims found", "暂无已登记结论");
        return;
    }
    for rec in claims {
        let actor = rec.actor_id.as_ref().map_or("-", ActorId::as_str);
        let stale_note = rec.stale_seq.map_or_else(String::new, |s| {
            localized!(format, " stale_seq={s}", " 过期序号={s}")
        });
        localized!(
            println,
            "{} [{}] kind={} branch={} session={} actor={} deps={} seq={}{} summary={:?}",
            "{} [{}] 类别={} 分支={} 会话={} 操作者={} 依赖数={} 序号={}{} 摘要={:?}",
            rec.display_id,
            claim_status(rec.status),
            claim_kind_label(rec.kind),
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
    localized!(
        println,
        "claims: {} (verified={}, stale={})",
        "结论核验：{}（共核验 {} 项，已过期 {} 项）",
        claim_status(overall_status),
        reports.len(),
        stale_count,
    );
    for rep in reports {
        localized!(
            println,
            "  {} [{}] (stored={}) kind={} branch={} session={} deps={} summary={:?}",
            "  {} [{}]（记录状态={}）类别={} 分支={} 会话={} 依赖数={} 摘要={:?}",
            rep.display_id,
            claim_status(rep.status),
            claim_status(rep.stored_status),
            claim_kind_label(rep.kind),
            rep.branch_id,
            rep.session_id,
            rep.covered_dependencies_count,
            rep.summary,
        );
        for reason in &rep.stale_reasons {
            localized!(
                println,
                "    stale: {}",
                "    已过期：{}",
                format_stale_reason(reason)
            );
        }
    }
    if let Some(first) = reports.first() {
        localized!(
            println,
            "coverage_note: {}",
            "覆盖范围说明：{}",
            coverage_note(&first.coverage_note)
        );
    }
}

pub fn print_handoff_export_summary(out_path: &Path, bundle: &HandoffBundle) {
    let excluded: Vec<String> = bundle
        .excluded_stale_claims
        .iter()
        .map(|id| format!("clm-{id}"))
        .collect();
    localized!(
        println,
        "out: {}\nformat: {}\nworkspace_id: {}\nbranch: {}\nsession: {}\nexported_seq: {}\ntree_root: {}\nbundle_digest: {}\nclaims: {}\nreadset: {}\nexcluded_stale_claims: {}",
        "交接包：{}\n格式：{}\n工作区：{}\n分支：{}\n会话：{}\n导出序号：{}\n文件树根哈希：{}\n交接包摘要：{}\n结论数：{}\n读取依赖数：{}\n排除的过期结论：{}",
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
            none_label().to_string()
        } else {
            excluded.join(", ")
        },
    );
    if let Some(cp) = &bundle.checkpoint {
        localized!(
            println,
            "checkpoint: {} (seq={}, root={})",
            "检查点：{}（序号={}，根哈希={}）",
            cp.name,
            cp.seq,
            short_digest(&cp.tree_root)
        );
    }
    for warn in &bundle.export_warnings {
        localized!(println, "warning: {warn}", "警告：{warn}");
    }
}

pub fn print_handoff_verify_report(report: &HandoffVerifyReport) {
    if crate::i18n::chinese() && report.verdict == epochfs_core::readset::HandoffVerdict::Reject {
        if report.integrity_ok && report.workspace_match && report.status == ClaimStatus::Stale {
            println!("核验未通过：任务交接包所依赖的文件版本已过期（退出状态码: 3）");
        } else {
            println!("核验未通过：已拒收任务交接包（退出状态码: 3）");
        }
    }
    localized!(
        println,
        "verdict: {}\nstatus: {}\nintegrity_ok: {}\nworkspace_match: {}\nbranch: {}\ntree_root_match: {} (bundle={}, current={})\ncheckpoint_present: {}\ncovered_dependencies_count: {}\nclaims: {}\nreadset_changes: {}",
        "核验结果：{}\n适用状态：{}\n完整性通过：{}\n工作区匹配：{}\n分支：{}\n文件树根哈希匹配：{}（交接包={}，当前={}）\n存在检查点：{}\n已覆盖依赖数：{}\n结论数：{}\n读取依赖变化数：{}",
        handoff_verdict_label(report.verdict),
        claim_status(report.status),
        report.integrity_ok,
        report.workspace_match,
        report.branch_id,
        report.tree_root_match,
        short_digest(&report.bundle_tree_root),
        short_digest(&report.current_tree_root),
        report
            .checkpoint_present
            .map_or_else(|| none_label().to_string(), |b| b.to_string()),
        report.covered_dependencies_count,
        report.claims.len(),
        report.readset_changes.len(),
    );
    for claim in &report.claims {
        localized!(
            println,
            "  claim {} [{}] kind={} deps={} summary={:?}",
            "  结论 {} [{}] 类别={} 依赖数={} 摘要={:?}",
            claim.display_id,
            claim_status(claim.status),
            claim_kind_label(claim.kind),
            claim.covered_dependencies_count,
            claim.summary,
        );
        for reason in &claim.stale_reasons {
            localized!(
                println,
                "    stale: {}",
                "    已过期：{}",
                format_stale_reason(reason)
            );
        }
    }
    for change in &report.readset_changes {
        localized!(
            println,
            "  readset_stale: {}",
            "  读取依赖已过期：{}",
            format_stale_reason(change)
        );
    }
    for reason in &report.reject_reasons {
        localized!(println, "reject_reason: {reason}", "拒收原因：{reason}");
    }
    localized!(
        println,
        "coverage_note: {}",
        "覆盖范围说明：{}",
        coverage_note(&report.coverage_note)
    );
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
    fn format_history_line_and_fsck_report_render_recovery_fields() {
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
                unstored_refs: 0,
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
            ..Default::default()
        };
        print_fsck_report(&report);
    }

    #[test]
    fn cli_printers_cover_readset_claims_and_handoff() {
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
            content_reverted: false,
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
            actor_id: ActorId::new("agent:antigravity"),
            last_tool_name: "read_file".to_string(),
            trust_level: TrustLevel::L3,
            sources: epochfs_core::model::ReadSources::GIT,
            first_read_ns: 90,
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

        assert_eq!(op_kind_zh(OpKind::Write), "修改写入");
        assert_eq!(
            evidence_source_zh(EvidenceSource::MountView),
            "独立挂载视图"
        );
        assert_eq!(claim_kind_zh(ClaimKind::TestResult), "测试结果");
        assert_eq!(conflict_status_zh(&ConflictStatus::None), "无冲突");
        assert_eq!(conflict_record_status_zh("Open"), "待裁决");
        assert_eq!(conflict_record_status_zh("Resolved"), "已裁决");
        assert_eq!(stale_cause_zh(StaleCause::Modified), "已修改");
        assert_eq!(fsck_mode_zh(FsckMode::OfflineCheck), "离线只读检查");
    }
}
