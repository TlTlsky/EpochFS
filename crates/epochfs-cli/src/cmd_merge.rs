//! `epochfs merge <source> --into <target>`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Args;
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::merge::alerts::NameAlert;
use epochfs_core::merge::commit::{CommitOutcome, PreparedMerge, commit_merge};
use epochfs_core::merge::lineage::Version;
use epochfs_core::merge::plan::{MergeRequest, Refusal};
use epochfs_core::merge::run::{
    Branches, MergeReport, MergeStatus, RunOptions, Settled, run_merge as run_core_merge,
};
use epochfs_core::merge::tree::{Choice, Conflict, ConflictKind, MergeOptions, Notice, Resolution};
use epochfs_core::merge::trial::TestSpec;
use epochfs_core::model::{
    ActorId, BranchId, EpochError, ReadsetCoverage, RelPath, SessionId, ToolContext,
};
use epochfs_core::runtime::{DaemonRequest, DaemonResponse};

use crate::cmd_workspace::{
    BranchDaemonCall, OfflineUse, ResolvedWorkspace, WorkspaceLocator, parse_rel_paths,
    resolve_workspace, run_branch_daemon_or_offline, try_send_branch_daemon_request,
    validate_identity_pair, validate_ws_name,
};

pub const DEFAULT_TEST_TIMEOUT_SECS: u64 = 30 * 60;
const MAX_LISTED: usize = 20;

#[derive(Debug, Clone, Args)]
pub struct MergeArgs {
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    /// Branch whose changes are merged. It is not changed
    pub source: String,
    /// Branch that receives the changes
    #[arg(long)]
    pub into: String,
    /// Check, and run the test if there is one, but do not merge
    #[arg(long)]
    pub dry_run: bool,
    /// Shell command that has to succeed on a private copy of the result before it is committed
    #[arg(long, value_name = "COMMAND")]
    pub test: Option<String>,
    /// Seconds after which the test counts as failed
    #[arg(long, value_name = "SECS", default_value_t = DEFAULT_TEST_TIMEOUT_SECS)]
    pub test_timeout: u64,
    /// Ignored path of the target, such as node_modules, that the test needs
    #[arg(long, value_name = "PATH", requires = "test")]
    pub test_copy: Vec<String>,
    /// Refuse to merge without --test
    #[arg(long)]
    pub require_tests: bool,
    /// Keep the lines of both sides where they conflict in this file, as for a changelog
    #[arg(long, value_name = "PATH")]
    pub union: Vec<String>,
    /// Settle a conflict: PATH=source|target|base|file:LOCAL_FILE, optionally with @TOKEN as
    /// printed with the conflict
    #[arg(long, value_name = "PATH=CHOICE")]
    pub resolve: Vec<String>,
    /// Write the versions of conflicting files to this new directory outside of the workspace
    #[arg(long, value_name = "DIR")]
    pub write_conflicts: Option<PathBuf>,
    /// Merge even if this brings back changes that the target dropped by a restore
    #[arg(long)]
    pub allow_reintroduce: bool,
    /// Merge only if the result is the one with this plan_token, as printed by --dry-run --json
    #[arg(long, value_name = "TOKEN")]
    pub expect_plan: Option<String>,
    /// Include conflicting text files with conflict markers in the --json output
    #[arg(long, requires = "json")]
    pub conflict_text: bool,
    #[arg(long, requires = "session")]
    pub actor: Option<String>,
    #[arg(long, requires = "actor")]
    pub session: Option<String>,
    #[arg(long)]
    pub json: bool,
}

/// Exit code for each way a merge can end. 1 is left for errors, 2 for wrong usage.
const fn exit_code(status: MergeStatus) -> u8 {
    match status {
        MergeStatus::Merged | MergeStatus::UpToDate | MergeStatus::Ready => 0,
        MergeStatus::Conflict => 3,
        MergeStatus::TestFailed => 4,
        MergeStatus::Refused => 5,
        MergeStatus::TargetBusy => 6,
    }
}

pub fn run_merge(args: MergeArgs) -> Result<u8> {
    validate_ws_name(&args.source)?;
    validate_ws_name(&args.into)?;
    let (actor_id, session_id) = validate_identity_pair(args.actor, args.session)?
        .unwrap_or_else(|| (ActorId::new("system:epochfs"), SessionId::new("merge")));
    let ws = resolve_workspace(&args.locator)?;
    let write_conflicts = args
        .write_conflicts
        .map(|dir| outside_workspace(&ws, &args.source, &args.into, &dir))
        .transpose()?;
    let options = RunOptions {
        request: MergeRequest {
            source: BranchId::new(&args.source),
            target: BranchId::new(&args.into),
            options: MergeOptions {
                union_paths: parse_rel_paths(&args.union)?.into_iter().collect(),
                resolutions: parse_resolutions(&args.resolve)?,
                bypass_enabled: true,
            },
            allow_reintroduce: args.allow_reintroduce,
        },
        test: args
            .test
            .map(|command| -> Result<TestSpec> {
                Ok(TestSpec {
                    command,
                    timeout: Duration::from_secs(args.test_timeout),
                    copy_paths: parse_rel_paths(&args.test_copy)?,
                    output: None,
                })
            })
            .transpose()?,
        require_test: args.require_tests,
        dry_run: args.dry_run,
        write_conflicts,
        conflict_texts: args.conflict_text,
        expected_plan: args.expect_plan,
        actor_id,
        session_id,
        tool: ToolContext {
            tool_name: "epochfs-merge".into(),
            pid: std::process::id(),
            ppid: 0,
            exe_basename: "epochfs".into(),
        },
    };
    let report = merge_branches(&ws, &options)?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_report(&report);
    }
    Ok(exit_code(report.status))
}

/// The merge itself, for every front end. Branch names must have been validated.
pub fn merge_branches(ws: &ResolvedWorkspace, options: &RunOptions) -> Result<MergeReport> {
    let (source, target) = (&options.request.source, &options.request.target);
    let work_dir = ws.work_dir(target.as_str())?;
    let mut branches = CliBranches {
        ws,
        source: source.clone(),
        target: target.clone(),
    };
    Ok(run_core_merge(
        &ws.state_dir,
        &work_dir,
        options,
        &mut branches,
    )?)
}

struct CliBranches<'a> {
    ws: &'a ResolvedWorkspace,
    source: BranchId,
    target: BranchId,
}

impl CliBranches<'_> {
    /// Returns unsaved files and whether build directories are ignored.
    fn settle_branch(
        &self,
        branch: &BranchId,
        offline_use: OfflineUse,
    ) -> Result<(Vec<RelPath>, bool)> {
        run_branch_daemon_or_offline(
            &self.ws.state_dir,
            branch,
            &DaemonRequest::SettleForMerge,
            &self.ws.work_dir(branch.as_str())?,
            offline_use,
            |resp| match resp {
                DaemonResponse::SettledForMerge {
                    unsaved,
                    bypass_enabled,
                } => Ok((unsaved, bypass_enabled)),
                other => bail!("unexpected daemon response to SettleForMerge: {other:?}"),
            },
            |_| Ok((Vec::new(), true)),
        )
    }

    fn commit_merge(&self, merge: &PreparedMerge) -> Result<CommitOutcome> {
        let work_dir = self.ws.work_dir(merge.target.as_str())?;
        run_branch_daemon_or_offline(
            &self.ws.state_dir,
            &merge.target,
            &DaemonRequest::Merge {
                merge_id: merge.meta.merge_id.clone(),
            },
            &work_dir,
            OfflineUse::ReplaceFiles,
            |resp| match resp {
                DaemonResponse::Merged { outcome } => Ok(outcome),
                other => bail!("unexpected daemon response to Merge: {other:?}"),
            },
            |journal| {
                let cas = CasStore::open(&self.ws.state_dir, CasConfig::default())?;
                let router = PathRouter::load(&work_dir)?;
                Ok(commit_merge(
                    journal,
                    &self.ws.state_dir,
                    &work_dir,
                    &cas,
                    &router,
                    merge,
                )?)
            },
        )
    }
}

impl Branches for CliBranches<'_> {
    fn settle(&mut self) -> epochfs_core::model::Result<Settled> {
        // A crash may have rolled back part of the source. Merging what is left without a word would
        // look as if everything had been merged.
        let (unsaved, _) = self
            .settle_branch(&self.source, OfflineUse::RecordFiles)
            .map_err(core_error)?;
        let (_, bypass_enabled) = self
            .settle_branch(&self.target, OfflineUse::ReplaceFiles)
            .map_err(core_error)?;
        Ok(Settled {
            refusal: (!unsaved.is_empty()).then_some(Refusal::OpenFilesInSource { paths: unsaved }),
            bypass_enabled,
        })
    }

    fn commit(&mut self, merge: &PreparedMerge) -> epochfs_core::model::Result<CommitOutcome> {
        self.commit_merge(merge).map_err(core_error)
    }
}

/// Keeps the original error where there is one, because the messages for the terminal depend on it.
fn core_error(err: anyhow::Error) -> EpochError {
    match err.downcast::<EpochError>() {
        Ok(err) => err,
        Err(err) => EpochError::Platform(format!("{err:#}")),
    }
}

fn parse_resolutions(raw: &[String]) -> Result<BTreeMap<RelPath, Resolution>> {
    let mut out = BTreeMap::new();
    for item in raw {
        let (path, choice, token) = split_resolution(item).with_context(|| {
            format!("--resolve '{item}': expected PATH=source|target|base|file:LOCAL_FILE")
        })?;
        let path = RelPath::new(path)?;
        let choice = match choice {
            "source" => Choice::Source,
            "target" => Choice::Target,
            "base" => Choice::Base,
            other => {
                let file = other.strip_prefix("file:").unwrap_or(other);
                Choice::Content(
                    std::fs::read(file).with_context(|| format!("cannot read '{file}'"))?,
                )
            }
        };
        let token = token.map(str::to_owned);
        if out
            .insert(path.clone(), Resolution { choice, token })
            .is_some()
        {
            bail!("--resolve names '{path}' twice");
        }
    }
    Ok(out)
}

/// `PATH=CHOICE[@TOKEN]`. Paths may contain `=` themselves.
fn split_resolution(raw: &str) -> Option<(&str, &str, Option<&str>)> {
    raw.match_indices('=').find_map(|(at, _)| {
        let (path, rest) = (&raw[..at], &raw[at + 1..]);
        let (choice, token) = match rest.rsplit_once('@') {
            Some((choice, token))
                if token.len() == 16 && token.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                (choice, Some(token))
            }
            _ => (rest, None),
        };
        let known = matches!(choice, "source" | "target" | "base")
            || choice.strip_prefix("file:").is_some_and(|f| !f.is_empty());
        (known && !path.is_empty()).then_some((path, choice, token))
    })
}

/// Makes `dir` absolute and refuses it if writing there would change a branch or its records.
fn outside_workspace(
    ws: &ResolvedWorkspace,
    source: &str,
    target: &str,
    dir: &Path,
) -> Result<PathBuf> {
    let dir = std::path::absolute(dir)?;
    let mut existing = dir.as_path();
    let mut rest = Vec::new();
    let real = loop {
        match std::fs::canonicalize(existing) {
            Ok(real) => break real,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let (Some(parent), Some(name)) = (existing.parent(), existing.file_name()) else {
                    return Err(err.into());
                };
                rest.push(name.to_owned());
                existing = parent;
            }
            Err(err) => return Err(err.into()),
        }
    };
    let real = rest.iter().rev().fold(real, |path, name| path.join(name));

    let mut inside: BTreeSet<PathBuf> = [ws.state_dir.clone(), ws.meta.lower_dir.clone()].into();
    inside.extend(ws.mount.clone());
    for branch in ["main", source, target] {
        if let Ok(BranchDaemonCall::Responded(DaemonResponse::Views { views })) =
            try_send_branch_daemon_request(&ws.state_dir, branch, &DaemonRequest::ListViews)
        {
            inside.extend(views.into_iter().map(|v| v.mountpoint));
        }
    }
    for root in inside {
        let root = std::fs::canonicalize(&root).unwrap_or(root);
        if real.starts_with(&root) {
            bail!(
                "--write-conflicts '{}' must be outside of the workspace",
                dir.display()
            );
        }
    }
    Ok(real)
}

fn at(version: &Version) -> String {
    format!("{}@seq:{}", version.branch, version.seq)
}

fn list(paths: &[RelPath]) {
    for path in paths.iter().take(MAX_LISTED) {
        println!("  {path}");
    }
    if paths.len() > MAX_LISTED {
        let more = paths.len() - MAX_LISTED;
        localized!(println, "  … and {} more", "  … 另有 {} 项", more);
    }
}

fn print_report(report: &MergeReport) {
    let (source, target) = (&report.source.branch, &report.target.branch);
    match report.status {
        MergeStatus::Merged => localized!(
            println,
            "status: merged\nmerged {} into {} (event {}, {} path(s) changed)",
            "状态：已合并\n已把 {} 合入 {}（事件序号 {}，改动 {} 个路径）",
            at(&report.source),
            target,
            report.merge_seq.unwrap_or_default(),
            report.changed_paths.len(),
        ),
        MergeStatus::UpToDate => localized!(
            println,
            "status: up_to_date\n{} already has everything from {}",
            "状态：无需合并\n{} 已包含 {} 的全部改动",
            target,
            source,
        ),
        MergeStatus::Ready => localized!(
            println,
            "status: ready\ndry run, nothing was merged: {} would go into {} ({} path(s) changed)",
            "状态：可以合并\n这是试运行，没有合并：{} 可以合入 {}（将改动 {} 个路径）",
            at(&report.source),
            target,
            report.changed_paths.len(),
        ),
        MergeStatus::Conflict => localized!(
            println,
            "status: conflict\nnothing was merged: {} conflict(s) between {} and {}",
            "状态：有冲突\n没有合并：{1} 与 {2} 之间有 {0} 处冲突",
            report.conflicts.len(),
            source,
            target,
        ),
        MergeStatus::TestFailed => localized!(
            println,
            "status: test_failed\nnothing was merged: the test failed",
            "状态：测试失败\n没有合并：测试未通过",
        ),
        MergeStatus::Refused => {
            localized!(
                println,
                "status: refused\nnothing was merged:",
                "状态：已拒绝\n没有合并：",
            );
            if let Some(refusal) = &report.refusal {
                print_refusal(refusal, target);
            }
        }
        MergeStatus::TargetBusy => localized!(
            println,
            "status: target_busy\nnothing was merged: the branches kept changing, gave up after {} attempts",
            "状态：目标分支繁忙\n没有合并：分支一直在变化，尝试 {} 次后停止",
            report.attempts,
        ),
    }

    for conflict in &report.conflicts {
        print_conflict(conflict);
    }
    if !report.conflicts.is_empty() {
        if let Some(dir) = &report.conflict_files {
            localized!(
                println,
                "the versions of these files are in {}",
                "这些文件的各个版本已写入 {}",
                dir.display(),
            );
        }
        localized!(
            println,
            "settle them with --resolve, or merge {1} into {0}, fix and test there, and merge again",
            "可以用 --resolve 逐个决定；或先把 {1} 合入 {0}，在那里改好并测试，再合并一次",
            source,
            target,
        );
    }
    if !report.text_merged.is_empty() {
        localized!(
            println,
            "merged line by line, both sides changed these:",
            "两边都改过、已按行合并的文件：",
        );
        list(&report.text_merged);
    }
    for notice in &report.notices {
        print_notice(notice);
    }
    if !report.reintroduced.is_empty() {
        localized!(
            println,
            "{} had dropped these changes by a restore, they come back:",
            "{} 曾用 restore 撤掉以下改动，合并会把它们带回来：",
            target,
        );
        list(&report.reintroduced);
    }
    if !report.not_brought_back.is_empty() {
        localized!(
            println,
            "{} put these paths back after an earlier merge, this merge does not bring them in again:",
            "{} 在以前合并后单独恢复过以下路径，这次合并不会重新带入：",
            target,
        );
        list(&report.not_brought_back);
    }
    if !report.kept_dirs.is_empty() {
        localized!(
            println,
            "deleted in {}, but kept because ignored files are in them:",
            "{} 删除了以下目录，但里面有被忽略的文件，所以保留：",
            source,
        );
        list(&report.kept_dirs);
    }
    if report.base.is_some() && report.status != MergeStatus::Conflict {
        print_checks(report);
    }
    if let Some(revision) = &report.undo_revision {
        localized!(
            println,
            "undo: epochfs restore {} --branch {}  (also drops whatever is committed to {} from now on)",
            "撤销：epochfs restore {} --branch {}（{} 从现在起的新提交也会一并撤掉）",
            revision,
            target,
            target,
        );
    }
}

fn print_checks(report: &MergeReport) {
    let (source, target) = (&report.source.branch, &report.target.branch);
    for alert in report.alerts.iter().take(MAX_LISTED) {
        print_alert(alert, source, target);
    }
    if report.alerts.len() > MAX_LISTED {
        let more = report.alerts.len() - MAX_LISTED;
        localized!(
            println,
            "warning: {} more like this",
            "提醒：另有 {} 条",
            more
        );
    }
    if !report.alerts_not_checked.is_empty() {
        localized!(
            println,
            "could not be checked for removed names:",
            "以下文件无法检查名字是否已被删除：",
        );
        list(&report.alerts_not_checked);
    }
    if !report.alerts.is_empty() {
        print_evidence(report);
    }
    match &report.test {
        None => localized!(println, "test: not run", "测试：未运行测试"),
        Some(test) if test.passed => localized!(
            println,
            "test: passed ({})",
            "测试：通过（{}）",
            test.command
        ),
        Some(test) => {
            let how = match test.exit_code {
                Some(code) => localized!(format, "exit code {}", "退出码 {}", code),
                None if test.timed_out => localized!(format, "timed out", "超时"),
                None => localized!(format, "killed", "被终止"),
            };
            localized!(
                println,
                "test: failed, {} ({})",
                "测试：失败，{}（{}）",
                how,
                test.command
            );
            if let Some(copy) = &test.copy {
                localized!(
                    println,
                    "the copy it ran on is kept until the next merge: {}",
                    "测试用的副本保留到下次合并：{}",
                    copy.display(),
                );
            }
        }
    }
    if report.test.is_none() && !report.alerts.is_empty() {
        localized!(
            println,
            "with warnings like these, running with --test \"<command>\" is advisable",
            "有提醒时，建议加上 --test \"<命令>\" 运行测试",
        );
    }
    localized!(
        println,
        "note: these checks cannot see that something kept its name but behaves differently; only a test can",
        "注意：这些检查发现不了“名字没变、行为变了”的情况，只有测试能发现",
    );
}

fn print_alert(alert: &NameAlert, source: &BranchId, target: &BranchId) {
    let (remover, user) = if alert.removed_by_source {
        (source, target)
    } else {
        (target, source)
    };
    let lines: Vec<String> = alert.lines.iter().take(5).map(usize::to_string).collect();
    localized!(
        println,
        "warning: '{}' is gone from {} in {}, but new code in {} uses it: {} line {}",
        "提醒：{2} 的 {1} 里已没有“{0}”，但 {3} 的新代码用到了它：{4} 第 {5} 行",
        alert.name,
        alert.removed_in,
        remover,
        user,
        alert.used_in,
        lines.join(", "),
    );
    if alert.still_elsewhere == Some(true) {
        localized!(
            println,
            "  the name still occurs in other files of {}",
            "  {} 的其他文件里仍有这个名字",
            remover,
        );
    }
    if alert.language_unverified {
        localized!(
            println,
            "  this check has not been tried out on this language",
            "  这项检查没有在该语言上试验过",
        );
    }
}

fn print_evidence(report: &MergeReport) {
    let files: BTreeSet<&RelPath> = report.alerts.iter().map(|a| &a.removed_in).collect();
    let reads = report
        .stale_reads
        .iter()
        .filter(|r| files.contains(&r.path));
    for read in reads.take(MAX_LISTED) {
        let when = i64::max(read.first_read_ns, 0) / 1_000_000_000;
        localized!(
            println,
            "  session {} on {} had read the old version of {} (first at unix time {}, 0 = unknown)",
            "  会话 {}（{}）读过 {} 的旧版本（首次读取的 Unix 时间 {}，0 表示未知）",
            read.session_id,
            read.branch,
            read.path,
            when,
        );
        if read.shared_session {
            localized!(
                println,
                "    several Claude processes share this session and cannot be told apart",
                "    多个 Claude 共用这个会话，无法区分",
            );
        }
    }
    if report.readset_coverage != ReadsetCoverage::Complete {
        localized!(
            println,
            "  read records are incomplete; whether others read the old versions cannot be confirmed",
            "  读取记录不完整，无法确认是否还有会话读过旧版本",
        );
    }
}

fn print_conflict(conflict: &Conflict) {
    let what = match &conflict.kind {
        ConflictKind::Text { only_insertions } => {
            let text = localized!(format, "both changed the same lines", "两边改了相同的行");
            if *only_insertions {
                let hint = localized!(
                    format,
                    "both only added lines; if all of them should stay, use --union {}",
                    "两边都只是新增行；如果都要保留，可用 --union {}",
                    conflict.path,
                );
                format!("{text} ({hint})")
            } else {
                text
            }
        }
        ConflictKind::Binary => localized!(
            format,
            "both changed a file that is not merged as text",
            "两边都改了，且不能按文本合并"
        ),
        ConflictKind::DeletedAndChanged { deleted_by_source } => {
            if *deleted_by_source {
                localized!(
                    format,
                    "deleted in the source, changed in the target",
                    "源分支删除了它，目标分支改了它"
                )
            } else {
                localized!(
                    format,
                    "changed in the source, deleted in the target",
                    "源分支改了它，目标分支删除了它"
                )
            }
        }
        ConflictKind::BothAdded => {
            localized!(
                format,
                "both added it, differently",
                "两边都新增了它，内容不同"
            )
        }
        ConflictKind::Type => localized!(format, "its type was changed", "类型被改变"),
        ConflictKind::Mode => {
            localized!(format, "both changed its mode", "两边改成了不同的权限")
        }
        ConflictKind::SymlinkTarget => localized!(
            format,
            "both changed where the symlink points",
            "两边改了符号链接的目标"
        ),
        ConflictKind::BothRenamed => {
            localized!(
                format,
                "both renamed it, differently",
                "两边改成了不同的名字"
            )
        }
        ConflictKind::SamePath => localized!(
            format,
            "two different files end up here",
            "两个不同的文件会落在这里"
        ),
        ConflictKind::NotADirectory => localized!(
            format,
            "a file on one side, a directory with files on the other",
            "一边是文件，另一边是有内容的目录"
        ),
        ConflictKind::ContentUnavailable { reason } => {
            localized!(
                format,
                "content unavailable: {}",
                "内容取不回来：{}",
                reason
            )
        }
        ConflictKind::IgnoreRules => localized!(
            format,
            "the versions of .epochfsignore disagree about this path",
            "两边的 .epochfsignore 对这个路径的规则不同"
        ),
        ConflictKind::InvalidJson => localized!(
            format,
            "the merged text is no valid JSON, although both sides are",
            "两边都是有效的 JSON，合并后却不是"
        ),
    };
    localized!(
        println,
        "conflict: {}: {}",
        "冲突：{}：{}",
        conflict.path,
        what
    );
    if conflict.kind.can_be_resolved_by_choice() {
        println!(
            "  --resolve '{}=source|target|base|file:…@{}'",
            conflict.path, conflict.token
        );
    }
}

fn print_notice(notice: &Notice) {
    match notice {
        Notice::LeftInOldDirectory {
            path,
            old_dir,
            new_dir,
        } => localized!(
            println,
            "note: {} stays in {}, which the other side renamed to {}",
            "注意：{} 留在 {}，另一边已把该目录改名为 {}",
            path,
            old_dir,
            new_dir,
        ),
        Notice::RegenerateLockFile { path } => localized!(
            println,
            "note: both sides changed {}; generate it again",
            "注意：两边都改了 {}，请重新生成它",
            path,
        ),
        Notice::UnknownMergeDriver { path, driver } => localized!(
            println,
            "note: {} asks for the merge driver '{}', which EpochFS does not have; merged as text",
            "注意：{} 指定了 EpochFS 没有的合并方式“{}”，已按文本合并",
            path,
            driver,
        ),
        Notice::StaleResolution { path } => localized!(
            println,
            "note: --resolve for {} was made for other versions of the file and was not applied",
            "注意：{} 的 --resolve 是针对其他版本作出的，没有采用",
            path,
        ),
        Notice::UnusedResolution { path } => localized!(
            println,
            "note: --resolve for {} was not needed",
            "注意：{} 的 --resolve 没有用到",
            path,
        ),
    }
}

fn print_refusal(refusal: &Refusal, target: &BranchId) {
    match refusal {
        Refusal::NeedsV3 => localized!(
            println,
            "merging needs a workspace in format v3",
            "只有 v3 格式的工作区可以合并",
        ),
        Refusal::SameBranch => localized!(
            println,
            "source and target are the same branch",
            "源分支和目标分支相同",
        ),
        Refusal::CrissCross { bases } => {
            let bases: Vec<String> = bases.iter().map(at).collect();
            localized!(
                println,
                "the branches have several latest common versions ({}), so what each side changed is ambiguous",
                "两个分支有多个最近的共同版本（{}），无法确定各自改了什么",
                bases.join(", "),
            );
        }
        Refusal::Unrelated => localized!(
            println,
            "the branches have no common version",
            "两个分支没有共同版本",
        ),
        Refusal::OpenConflictsInSource { paths } => {
            localized!(
                println,
                "the source has conflicts that are not resolved yet (see `epochfs conflicts`):",
                "源分支还有未解决的冲突（见 `epochfs conflicts`）：",
            );
            list(paths);
        }
        Refusal::OpenFilesInSource { paths } => {
            localized!(
                println,
                "files of the source are open and have unsaved changes; close them first:",
                "源分支有打开且未保存完的文件，请先关闭：",
            );
            list(paths);
        }
        Refusal::Reintroduces { paths } => {
            localized!(
                println,
                "{} dropped these changes by a restore, and the merge would bring them back; add --allow-reintroduce if you want that:",
                "{} 曾用 restore 撤掉以下改动，合并会把它们带回来；确实需要时加 --allow-reintroduce：",
                target,
            );
            list(paths);
        }
        Refusal::TargetNotReady { reason } => println!("{reason}"),
        Refusal::TestRequired => localized!(
            println,
            "--require-tests is set, but there is no --test",
            "指定了 --require-tests，但没有 --test",
        ),
        Refusal::PlanChanged => localized!(
            println,
            "a branch has changed since the plan given with --expect-plan; preview the merge again",
            "--expect-plan 对应的预览之后，分支又有变化；请重新预览",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolutions_are_split_at_the_right_equals_sign() {
        let token = "0123456789abcdef";
        assert_eq!(split_resolution("a=source"), Some(("a", "source", None)));
        assert_eq!(
            split_resolution(&format!("a=b=target@{token}")),
            Some(("a=b", "target", Some(token)))
        );
        assert_eq!(
            split_resolution("d/x=file:/tmp/a=b@home"),
            Some(("d/x", "file:/tmp/a=b@home", None))
        );
        for bad in ["a", "a=", "=source", "a=ours", "a=file:"] {
            assert_eq!(split_resolution(bad), None, "{bad}");
        }
    }

    #[test]
    fn only_a_finished_merge_exits_with_zero() {
        use MergeStatus::{Conflict, Merged, Ready, Refused, TargetBusy, TestFailed, UpToDate};
        for status in [
            Merged, UpToDate, Ready, Conflict, TestFailed, Refused, TargetBusy,
        ] {
            assert_eq!(exit_code(status) == 0, status.is_success(), "{status:?}");
        }
    }
}
