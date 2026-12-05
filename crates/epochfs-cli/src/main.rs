//! `epochfs` CLI entrypoint.

mod cmd_checkpoint;
mod cmd_claim;
mod cmd_conflicts;
mod cmd_diff;
mod cmd_fork;
mod cmd_fsck;
mod cmd_gc;
mod cmd_handoff;
mod cmd_history;
mod cmd_mount;
mod cmd_purge;
mod cmd_readset;
mod cmd_restore;
mod cmd_stats;
mod cmd_view;
mod cmd_workspace;
mod launcher;
mod output;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{ArgGroup, Parser, Subcommand};
use epochfs_core::model::{ConflictMode, OpKind};

use crate::cmd_history::parse_op_kind;
use crate::cmd_workspace::WorkspaceLocator;

#[derive(Debug, Parser)]
#[command(
    name = "epochfs",
    version,
    about = "EpochFS: versioned, attributable user-space workspace for coding agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize a controlled EpochFS workspace (Day 2)
    Init {
        #[arg(long)]
        lower: PathBuf,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Mount a controlled workspace view via /dev/fuse (Day 2-5)
    #[command(group(
        ArgGroup::new("mount_source")
            .required(true)
            .multiple(false)
            .args(["lower", "workspace"])
    ))]
    Mount {
        #[arg(long)]
        lower: Option<PathBuf>,
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long)]
        mountpoint: PathBuf,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        ready_file: Option<PathBuf>,
        #[arg(long, default_value_t = 200)]
        coalesce_ms: u64,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long, requires = "session")]
        actor: Option<String>,
        #[arg(long, requires = "actor")]
        session: Option<String>,
        #[arg(long, default_value_t = ConflictMode::Sidecar, value_name = "MODE")]
        conflict_mode: ConflictMode,
        #[arg(long)]
        no_bypass: bool,
        /// Pure FUSE pass-through control mode (no WAL/CAS/SQLite state; `--coalesce-ms` and `--conflict-mode` are ignored)
        #[arg(long, conflicts_with_all = ["no_bypass", "actor", "session"])]
        passthrough: bool,
    },
    /// Unmount a controlled workspace view (Day 2)
    Unmount {
        #[arg(long)]
        mountpoint: PathBuf,
    },
    /// Manage per-session isolated mount views (Day 4-5)
    View {
        #[command(subcommand)]
        action: cmd_view::ViewCommand,
    },
    /// Launch a controlled session with cgroup/subreaper attribution (Day 4)
    Run {
        #[arg(long)]
        actor: String,
        #[arg(long)]
        session: String,
        #[arg(long)]
        cwd: Option<PathBuf>,
        #[arg(long)]
        no_cgroup: bool,
        #[arg(
            required = true,
            num_args = 1..,
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        command: Vec<String>,
    },
    /// Show workspace status, mounts, and attribution boundaries (Day 2-5)
    Status {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        security: bool,
        #[arg(long)]
        json: bool,
    },
    /// Query workspace event history (Day 3-5)
    History {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long, value_parser = parse_op_kind)]
        op: Option<OpKind>,
        #[arg(long)]
        since_seq: Option<u64>,
        #[arg(long)]
        until_seq: Option<u64>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    /// Show workspace attribution and storage statistics (Day 3-5)
    Stats {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show content diffs between revisions or checkpoints (Day 5)
    Diff {
        #[command(flatten)]
        locator: WorkspaceLocator,
        rev1: String,
        rev2: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long = "path", value_delimiter = ',')]
        paths: Vec<String>,
        #[arg(long)]
        context: Option<usize>,
        #[arg(long)]
        json: bool,
    },
    /// Create, list, or inspect workspace checkpoints (Day 5)
    Checkpoint {
        #[command(subcommand)]
        action: cmd_checkpoint::CheckpointCommand,
    },
    /// Restore workspace state with an append-only audit event (Day 5)
    Restore {
        #[command(flatten)]
        locator: WorkspaceLocator,
        rev: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, value_delimiter = ',')]
        paths: Vec<String>,
        #[arg(long)]
        force: bool,
        #[arg(long, requires = "session")]
        actor: Option<String>,
        #[arg(long, requires = "actor")]
        session: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Roll back workspace state to an earlier checkpoint or sequence (Day 5)
    Rollback {
        #[command(flatten)]
        locator: WorkspaceLocator,
        rev: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        force: bool,
        #[arg(long, requires = "session")]
        actor: Option<String>,
        #[arg(long, requires = "actor")]
        session: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Fork an isolated workspace branch from a historical revision (Day 5)
    Fork {
        #[command(flatten)]
        locator: WorkspaceLocator,
        rev: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, requires = "session")]
        actor: Option<String>,
        #[arg(long, requires = "actor")]
        session: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List workspace branches (Day 5)
    Branches {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        json: bool,
    },
    /// List, inspect, or resolve write-write conflicts (Day 6)
    Conflicts {
        #[command(subcommand)]
        action: cmd_conflicts::ConflictsCommand,
    },
    /// Manage ReadSet-bound derived claims and handoff verification (Day 8)
    Claim {
        #[command(subcommand)]
        action: cmd_claim::ClaimCommand,
    },
    /// Inspect session ReadSet dependencies (Day 8)
    Readset {
        #[command(subcommand)]
        action: cmd_readset::ReadsetCommand,
    },
    /// Export or verify a cross-agent handoff bundle (Day 8)
    Handoff {
        #[command(subcommand)]
        action: cmd_handoff::HandoffCommand,
    },
    /// Verify and repair WAL/SQLite/CAS consistency (Day 7)
    Fsck {
        #[command(flatten)]
        locator: WorkspaceLocator,
        /// Target branch to check/repair (defaults to mounted branch or "main")
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        check_only: bool,
        #[arg(long)]
        verify_content: bool,
    },
    /// Start synchronous stdio JSON-RPC 2.0 MCP server (Day 9)
    Mcp {
        #[command(flatten)]
        locator: WorkspaceLocator,
    },
    /// Garbage-collect unreferenced CAS objects (Day 9)
    Gc {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        dry_run: bool,
        #[arg(long, default_value_t = 300)]
        grace_secs: u64,
        #[arg(long)]
        keep_events: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Physically purge a sensitive path from all history (Day 9)
    Purge {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        path: String,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        json: bool,
    },
}

impl Command {
    #[cfg(test)]
    const fn planned_day(&self) -> u8 {
        match self {
            Self::Init { .. } | Self::Mount { .. } | Self::Unmount { .. } | Self::Status { .. } => {
                2
            }
            Self::History { .. } | Self::Stats { .. } => 3,
            Self::View { .. } | Self::Run { .. } => 4,
            Self::Diff { .. }
            | Self::Checkpoint { .. }
            | Self::Restore { .. }
            | Self::Rollback { .. }
            | Self::Fork { .. }
            | Self::Branches { .. } => 5,
            Self::Conflicts { .. } => 6,
            Self::Fsck { .. } => 7,
            Self::Claim { .. } | Self::Readset { .. } | Self::Handoff { .. } => 8,
            Self::Mcp { .. } | Self::Gc { .. } | Self::Purge { .. } => 9,
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let res = match cli.command {
        Command::Init {
            lower,
            state_dir,
            name,
        } => cmd_workspace::run_init(lower, state_dir, name),
        Command::Mount {
            lower,
            workspace,
            mountpoint,
            state_dir,
            ready_file,
            coalesce_ms,
            branch,
            actor,
            session,
            conflict_mode,
            no_bypass,
            passthrough,
        } => cmd_mount::run_mount(
            lower,
            workspace,
            mountpoint,
            state_dir,
            ready_file,
            coalesce_ms,
            branch,
            actor,
            session,
            conflict_mode,
            no_bypass,
            passthrough,
        ),
        Command::Unmount { mountpoint } => cmd_mount::run_unmount(mountpoint),
        Command::View { action } => cmd_view::run_view(action),
        Command::Run {
            actor,
            session,
            cwd,
            no_cgroup,
            command,
        } => match launcher::run_session(actor, session, cwd, no_cgroup, command) {
            Ok(code) => return ExitCode::from(code.clamp(0, 255) as u8),
            Err(err) => Err(err),
        },
        Command::Status {
            locator,
            security,
            json,
        } => cmd_workspace::run_status(locator, security, json),
        Command::History {
            locator,
            branch,
            path,
            actor,
            session,
            op,
            since_seq,
            until_seq,
            limit,
            json,
        } => cmd_history::run_history(
            locator, branch, path, actor, session, op, since_seq, until_seq, limit, json,
        ),
        Command::Stats {
            locator,
            branch,
            json,
        } => cmd_stats::run_stats(locator, branch, json),
        Command::Diff {
            locator,
            rev1,
            rev2,
            branch,
            paths,
            context,
            json,
        } => cmd_diff::run_diff(locator, rev1, rev2, branch, paths, context, json),
        Command::Checkpoint { action } => cmd_checkpoint::run_checkpoint(action),
        Command::Restore {
            locator,
            rev,
            branch,
            paths,
            force,
            actor,
            session,
            json,
        } => cmd_restore::run_restore(
            locator, rev, branch, paths, force, false, actor, session, json,
        ),
        Command::Rollback {
            locator,
            rev,
            branch,
            force,
            actor,
            session,
            json,
        } => cmd_restore::run_restore(
            locator,
            rev,
            branch,
            Vec::new(),
            force,
            true,
            actor,
            session,
            json,
        ),
        Command::Fork {
            locator,
            rev,
            name,
            branch,
            actor,
            session,
            json,
        } => cmd_fork::run_fork(locator, rev, name, branch, actor, session, json),
        Command::Branches { locator, json } => cmd_fork::run_branches(locator, json),
        Command::Conflicts { action } => cmd_conflicts::run_conflicts(action),
        Command::Claim { action } => match cmd_claim::run_claim(action) {
            Ok(code) => return ExitCode::from(code),
            Err(err) => Err(err),
        },
        Command::Readset { action } => cmd_readset::run_readset(action),
        Command::Handoff { action } => match cmd_handoff::run_handoff(action) {
            Ok(code) => return ExitCode::from(code),
            Err(err) => Err(err),
        },
        Command::Fsck {
            locator,
            branch,
            json,
            check_only,
            verify_content,
        } => match cmd_fsck::run_fsck(locator, branch, json, check_only, verify_content) {
            Ok(true) => return ExitCode::SUCCESS,
            Ok(false) => return ExitCode::from(1),
            Err(err) => Err(err),
        },
        Command::Mcp { locator } => {
            let locator_args = epochfs_mcp::build_locator_args(
                locator.lower.as_deref(),
                locator.state_dir.as_deref(),
                locator.workspace.as_deref(),
                locator.mount.as_deref(),
            );
            std::env::current_exe()
                .map_err(anyhow::Error::from)
                .and_then(|epochfs_bin| {
                    epochfs_mcp::serve_stdio(epochfs_bin, locator_args).map_err(anyhow::Error::from)
                })
        }
        Command::Gc {
            locator,
            branch,
            dry_run,
            grace_secs,
            keep_events,
            json,
        } => cmd_gc::run_gc(locator, branch, dry_run, grace_secs, keep_events, json),
        Command::Purge {
            locator,
            path,
            dry_run,
            json,
        } => cmd_purge::run_purge(locator, path, dry_run, json),
    };
    if let Err(err) = res {
        eprintln!("error: {err:#}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_locator_enforces_four_way_mutual_exclusion() {
        for sub in ["status", "history", "stats", "branches", "mcp"] {
            assert!(Cli::try_parse_from(["epochfs", sub]).is_err());
            assert!(Cli::try_parse_from(["epochfs", sub, "--lower", "/tmp/l"]).is_ok());
            assert!(Cli::try_parse_from(["epochfs", sub, "--state-dir", "/tmp/s"]).is_ok());
            assert!(Cli::try_parse_from(["epochfs", sub, "--workspace", "demo"]).is_ok());
            assert!(Cli::try_parse_from(["epochfs", sub, "--mount", "/tmp/m"]).is_ok());
            assert!(
                Cli::try_parse_from(["epochfs", sub, "--lower", "/tmp/l", "--workspace", "demo"])
                    .is_err()
            );
            assert!(
                Cli::try_parse_from(["epochfs", sub, "--state-dir", "/tmp/s", "--mount", "/tmp/m"])
                    .is_err()
            );
        }
    }

    #[test]
    fn mount_requires_actor_and_session_pair_and_lower_or_workspace() {
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--workspace",
                "demo",
                "--branch",
                "branch-a",
                "--mountpoint",
                "/tmp/m"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--workspace",
                "demo",
                "--mountpoint",
                "/tmp/m"
            ])
            .is_err()
        );
        assert!(Cli::try_parse_from(["epochfs", "mount", "--mountpoint", "/tmp/m"]).is_err());
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--actor",
                "agent:antigravity",
                "--session",
                "agy-s1"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--actor",
                "agent:antigravity"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--session",
                "agy-s1"
            ])
            .is_err()
        );
        let parsed_no_bypass = Cli::try_parse_from([
            "epochfs",
            "mount",
            "--lower",
            "/tmp/l",
            "--mountpoint",
            "/tmp/m",
            "--no-bypass",
        ])
        .unwrap();
        match parsed_no_bypass.command {
            Command::Mount {
                no_bypass,
                passthrough,
                ..
            } => {
                assert!(no_bypass);
                assert!(!passthrough);
            }
            other => panic!("unexpected command: {other:?}"),
        }
        let parsed_passthrough = Cli::try_parse_from([
            "epochfs",
            "mount",
            "--lower",
            "/tmp/l",
            "--mountpoint",
            "/tmp/m",
            "--passthrough",
        ])
        .unwrap();
        match parsed_passthrough.command {
            Command::Mount {
                no_bypass,
                passthrough,
                ..
            } => {
                assert!(!no_bypass);
                assert!(passthrough);
            }
            other => panic!("unexpected command: {other:?}"),
        }
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--passthrough",
                "--no-bypass",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--passthrough",
                "--actor",
                "agent:antigravity",
                "--session",
                "agy-s1",
            ])
            .is_err()
        );
    }

    #[test]
    fn view_subcommands_parse_locators_branches_and_aliases() {
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "view",
                "create",
                "--workspace",
                "demo",
                "--branch",
                "branch-a",
                "--actor",
                "agent:antigravity",
                "--session",
                "agy-s1",
                "--dir",
                "/tmp/ws_a",
                "--json"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "view",
                "create",
                "--lower",
                "/tmp/l",
                "--actor",
                "agent:antigravity",
                "--session",
                "agy-s2",
                "--mountpoint",
                "/tmp/ws_b",
                "--view-id",
                "custom-b"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs", "view", "list", "--mount", "/tmp/ws", "--branch", "branch-a", "--json"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "view",
                "remove",
                "--workspace",
                "demo",
                "--branch",
                "branch-a",
                "--dir",
                "/tmp/ws_a"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "view",
                "remove",
                "--workspace",
                "demo",
                "--view-id",
                "agy-s1"
            ])
            .is_ok()
        );
        // Must reject missing or both remove targets.
        assert!(Cli::try_parse_from(["epochfs", "view", "remove", "--workspace", "demo"]).is_err());
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "view",
                "remove",
                "--workspace",
                "demo",
                "--dir",
                "/tmp/ws_a",
                "--view-id",
                "agy-s1"
            ])
            .is_err()
        );
    }

    #[test]
    fn run_subcommand_parses_trailing_hyphenated_args() {
        let parsed = Cli::try_parse_from([
            "epochfs",
            "run",
            "--no-cgroup",
            "--actor",
            "agent:codex",
            "--session",
            "smoke-cg",
            "--",
            "python3",
            "-c",
            "print(1)",
        ])
        .unwrap();
        match parsed.command {
            Command::Run {
                actor,
                session,
                no_cgroup,
                command,
                ..
            } => {
                assert_eq!(actor, "agent:codex");
                assert_eq!(session, "smoke-cg");
                assert!(no_cgroup);
                assert_eq!(command, vec!["python3", "-c", "print(1)"]);
            }
            other => panic!("unexpected parsed command: {other:?}"),
        }
    }

    #[test]
    fn day5_history_diff_checkpoint_restore_rollback_fork_parse_cleanly() {
        // history --op --since-seq --until-seq
        let hist = Cli::try_parse_from([
            "epochfs",
            "history",
            "--mount",
            "/tmp/ws",
            "--op",
            "Restore",
            "--since-seq",
            "3",
            "--until-seq",
            "10",
            "--json",
        ])
        .unwrap();
        match hist.command {
            Command::History {
                op,
                since_seq,
                until_seq,
                ..
            } => {
                assert_eq!(op, Some(OpKind::Restore));
                assert_eq!(since_seq, Some(3));
                assert_eq!(until_seq, Some(10));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        // diff with 1 or 2 revisions, --path, --context
        let d1 = Cli::try_parse_from([
            "epochfs",
            "diff",
            "--mount",
            "/tmp/ws",
            "@cp:cp-init",
            "--path",
            "src/lib.rs,README.md",
            "--context",
            "1",
            "--json",
        ])
        .unwrap();
        match d1.command {
            Command::Diff {
                rev1,
                rev2,
                paths,
                context,
                json,
                ..
            } => {
                assert_eq!(rev1, "@cp:cp-init");
                assert_eq!(rev2, None);
                assert_eq!(paths, vec!["src/lib.rs", "README.md"]);
                assert_eq!(context, Some(1));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        assert!(
            Cli::try_parse_from([
                "epochfs",
                "diff",
                "--workspace",
                "demo",
                "branch-a@head",
                "branch-b@head",
            ])
            .is_ok()
        );

        // checkpoint create/list/inspect & actor/session pairing
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "checkpoint",
                "create",
                "--mount",
                "/tmp/ws",
                "cp-init",
                "--note",
                "baseline",
                "--actor",
                "user:local",
                "--session",
                "s1",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "checkpoint",
                "create",
                "--mount",
                "/tmp/ws",
                "cp-init",
                "--actor",
                "user:local",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "checkpoint",
                "list",
                "--workspace",
                "demo",
                "--all"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "checkpoint",
                "list",
                "--workspace",
                "demo",
                "--branch",
                "main",
                "--all",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "checkpoint",
                "inspect",
                "--workspace",
                "demo",
                "cp-init",
                "--json",
            ])
            .is_ok()
        );

        // restore --paths comma-separated & repeatable
        let rest = Cli::try_parse_from([
            "epochfs",
            "restore",
            "--mount",
            "/tmp/ws",
            "cp-init",
            "--paths",
            "a.txt,b.txt",
            "--paths",
            "c.txt",
            "--force",
            "--json",
        ])
        .unwrap();
        match rest.command {
            Command::Restore {
                rev,
                paths,
                force,
                json,
                ..
            } => {
                assert_eq!(rev, "cp-init");
                assert_eq!(paths, vec!["a.txt", "b.txt", "c.txt"]);
                assert!(force);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        assert!(
            Cli::try_parse_from([
                "epochfs",
                "rollback",
                "--mount",
                "/tmp/ws",
                "cp-init",
                "--actor",
                "user:local",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["epochfs", "rollback", "--mount", "/tmp/ws", "cp-init",]).is_ok()
        );

        // fork requires --name
        assert!(Cli::try_parse_from(["epochfs", "fork", "--mount", "/tmp/ws", "cp-init"]).is_err());
        assert!(
            Cli::try_parse_from([
                "epochfs", "fork", "--mount", "/tmp/ws", "cp-init", "--name", "branch-a", "--json",
            ])
            .is_ok()
        );
    }

    #[test]
    fn day6_mount_conflict_mode_and_conflicts_subcommands_parse_cleanly() {
        use epochfs_core::model::{ConflictKeepStrategy, ConflictStatusFilter};

        let default_mount = Cli::try_parse_from([
            "epochfs",
            "mount",
            "--lower",
            "/tmp/l",
            "--mountpoint",
            "/tmp/m",
        ])
        .unwrap();
        match default_mount.command {
            Command::Mount { conflict_mode, .. } => {
                assert_eq!(conflict_mode, ConflictMode::Sidecar);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let reject_mount = Cli::try_parse_from([
            "epochfs",
            "mount",
            "--lower",
            "/tmp/l",
            "--mountpoint",
            "/tmp/m",
            "--conflict-mode",
            "reject",
        ])
        .unwrap();
        match reject_mount.command {
            Command::Mount { conflict_mode, .. } => {
                assert_eq!(conflict_mode, ConflictMode::Reject);
            }
            other => panic!("unexpected command: {other:?}"),
        }
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "mount",
                "--lower",
                "/tmp/l",
                "--mountpoint",
                "/tmp/m",
                "--conflict-mode",
                "invalid",
            ])
            .is_err()
        );

        let c_list = Cli::try_parse_from([
            "epochfs",
            "conflicts",
            "list",
            "--workspace",
            "demo",
            "--branch",
            "branch-a",
            "--status",
            "all",
            "--path",
            "src/shared.rs",
            "--json",
        ])
        .unwrap();
        match c_list.command {
            Command::Conflicts {
                action:
                    cmd_conflicts::ConflictsCommand::List {
                        branch,
                        status,
                        path,
                        json,
                        ..
                    },
            } => {
                assert_eq!(branch.as_deref(), Some("branch-a"));
                assert_eq!(status, ConflictStatusFilter::All);
                assert_eq!(path.as_deref(), Some("src/shared.rs"));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let c_list_default =
            Cli::try_parse_from(["epochfs", "conflicts", "list", "--mount", "/tmp/ws"]).unwrap();
        match c_list_default.command {
            Command::Conflicts {
                action: cmd_conflicts::ConflictsCommand::List { status, path, .. },
            } => {
                assert_eq!(status, ConflictStatusFilter::Open);
                assert!(path.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "conflicts",
                "list",
                "--workspace",
                "demo",
                "--status",
                "bogus",
            ])
            .is_err()
        );

        let c_inspect = Cli::try_parse_from([
            "epochfs",
            "conflicts",
            "inspect",
            "--workspace",
            "demo",
            "@seq:12",
            "--branch",
            "main",
            "--json",
        ])
        .unwrap();
        match c_inspect.command {
            Command::Conflicts {
                action:
                    cmd_conflicts::ConflictsCommand::Inspect {
                        target,
                        branch,
                        json,
                        ..
                    },
            } => {
                assert_eq!(target, "@seq:12");
                assert_eq!(branch.as_deref(), Some("main"));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        for (raw, expected) in [
            ("curr", ConflictKeepStrategy::Curr),
            ("theirs", ConflictKeepStrategy::Curr),
            ("latest", ConflictKeepStrategy::Curr),
            ("head", ConflictKeepStrategy::Curr),
            ("prev", ConflictKeepStrategy::Prev),
            ("ours", ConflictKeepStrategy::Prev),
            ("sidecar", ConflictKeepStrategy::Prev),
            ("displaced", ConflictKeepStrategy::Prev),
            ("base", ConflictKeepStrategy::Base),
        ] {
            let parsed = Cli::try_parse_from([
                "epochfs",
                "conflicts",
                "resolve",
                "--mount",
                "/tmp/ws",
                "cfl-1",
                "--keep",
                raw,
                "--force",
                "--actor",
                "user:local",
                "--session",
                "human",
                "--json",
            ])
            .unwrap();
            match parsed.command {
                Command::Conflicts {
                    action:
                        cmd_conflicts::ConflictsCommand::Resolve {
                            target,
                            keep,
                            force,
                            actor,
                            session,
                            json,
                            ..
                        },
                } => {
                    assert_eq!(target, "cfl-1");
                    assert_eq!(keep, expected);
                    assert!(force);
                    assert_eq!(actor.as_deref(), Some("user:local"));
                    assert_eq!(session.as_deref(), Some("human"));
                    assert!(json);
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }

        // Missing --keep or unpaired --actor/--session must fail.
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "conflicts",
                "resolve",
                "--mount",
                "/tmp/ws",
                "cfl-1"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "conflicts",
                "resolve",
                "--mount",
                "/tmp/ws",
                "cfl-1",
                "--keep",
                "prev",
                "--actor",
                "user:local",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "conflicts",
                "resolve",
                "--mount",
                "/tmp/ws",
                "cfl-1",
                "--keep",
                "prev",
                "--session",
                "human",
            ])
            .is_err()
        );
    }

    #[test]
    fn day7_fsck_and_history_recoverysync_parse_cleanly() {
        assert!(Cli::try_parse_from(["epochfs", "fsck"]).is_err());
        assert!(Cli::try_parse_from(["epochfs", "fsck", "--lower", "/tmp/l"]).is_ok());
        assert!(Cli::try_parse_from(["epochfs", "fsck", "--state-dir", "/tmp/s"]).is_ok());
        assert!(Cli::try_parse_from(["epochfs", "fsck", "--workspace", "demo"]).is_ok());
        assert!(Cli::try_parse_from(["epochfs", "fsck", "--mount", "/tmp/m"]).is_ok());
        assert!(
            Cli::try_parse_from(["epochfs", "fsck", "--lower", "/tmp/l", "--mount", "/tmp/m"])
                .is_err()
        );

        let parsed = Cli::try_parse_from([
            "epochfs",
            "fsck",
            "--workspace",
            "demo",
            "--branch",
            "branch-a",
            "--json",
            "--check-only",
            "--verify-content",
        ])
        .unwrap();
        match parsed.command {
            Command::Fsck {
                branch,
                json,
                check_only,
                verify_content,
                ..
            } => {
                assert_eq!(branch.as_deref(), Some("branch-a"));
                assert!(json);
                assert!(check_only);
                assert!(verify_content);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let hist = Cli::try_parse_from([
            "epochfs",
            "history",
            "--workspace",
            "demo",
            "--op",
            "recoverysync",
        ])
        .unwrap();
        match hist.command {
            Command::History { op, .. } => {
                assert_eq!(op, Some(OpKind::RecoverySync));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn day8_readset_claim_and_handoff_subcommands_parse_cleanly() {
        use epochfs_core::readset::{ClaimKind, ClaimStatus};

        let rs = Cli::try_parse_from([
            "epochfs",
            "readset",
            "show",
            "--workspace",
            "demo",
            "--branch",
            "branch-a",
            "--session",
            "agy-s1",
            "--all-versions",
            "--json",
        ])
        .unwrap();
        match rs.command {
            Command::Readset {
                action:
                    cmd_readset::ReadsetCommand::Show {
                        branch,
                        session,
                        all_versions,
                        json,
                        ..
                    },
            } => {
                assert_eq!(branch.as_deref(), Some("branch-a"));
                assert_eq!(session.as_deref(), Some("agy-s1"));
                assert!(all_versions);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        // claim add with comma-separated and repeated --paths, plus kebab-case --kind
        let ca = Cli::try_parse_from([
            "epochfs",
            "claim",
            "add",
            "--mount",
            "/tmp/ws",
            "--session",
            "agy-s1",
            "--actor",
            "agent:antigravity",
            "--kind",
            "test-result",
            "--summary",
            "unit tests pass",
            "--paths",
            "src/lib.rs,src/util.rs",
            "--paths",
            "README.md",
            "--json",
        ])
        .unwrap();
        match ca.command {
            Command::Claim {
                action:
                    cmd_claim::ClaimCommand::Add {
                        session,
                        actor,
                        kind,
                        summary,
                        paths,
                        json,
                        ..
                    },
            } => {
                assert_eq!(session, "agy-s1");
                assert_eq!(actor.as_deref(), Some("agent:antigravity"));
                assert_eq!(kind, ClaimKind::TestResult);
                assert_eq!(summary, "unit tests pass");
                assert_eq!(paths, vec!["src/lib.rs", "src/util.rs", "README.md"]);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cl = Cli::try_parse_from([
            "epochfs",
            "claim",
            "list",
            "--workspace",
            "demo",
            "--status",
            "Stale",
            "--json",
        ])
        .unwrap();
        match cl.command {
            Command::Claim {
                action: cmd_claim::ClaimCommand::List { status, json, .. },
            } => {
                assert_eq!(status, Some(ClaimStatus::Stale));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cv = Cli::try_parse_from([
            "epochfs",
            "claim",
            "verify",
            "--workspace",
            "demo",
            "--session",
            "agy-s1",
            "clm-12",
            "15",
            "--json",
        ])
        .unwrap();
        match cv.command {
            Command::Claim {
                action:
                    cmd_claim::ClaimCommand::Verify {
                        session,
                        claim_ids,
                        json,
                        ..
                    },
            } => {
                assert_eq!(session.as_deref(), Some("agy-s1"));
                assert_eq!(claim_ids, vec!["clm-12", "15"]);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let he = Cli::try_parse_from([
            "epochfs",
            "handoff",
            "export",
            "--workspace",
            "demo",
            "--session",
            "agy-s1",
            "--checkpoint",
            "cp-init",
            "--out",
            "/tmp/handoff.json",
            "--json",
        ])
        .unwrap();
        match he.command {
            Command::Handoff {
                action:
                    cmd_handoff::HandoffCommand::Export {
                        session,
                        checkpoint,
                        out,
                        json,
                        ..
                    },
            } => {
                assert_eq!(session, "agy-s1");
                assert_eq!(checkpoint.as_deref(), Some("cp-init"));
                assert_eq!(out, Some(PathBuf::from("/tmp/handoff.json")));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let hv = Cli::try_parse_from([
            "epochfs",
            "handoff",
            "verify",
            "--workspace",
            "demo",
            "/tmp/handoff.json",
            "--strict-tree",
            "--json",
        ])
        .unwrap();
        match hv.command {
            Command::Handoff {
                action:
                    cmd_handoff::HandoffCommand::Verify {
                        bundle,
                        strict_tree,
                        json,
                        ..
                    },
            } => {
                assert_eq!(bundle, PathBuf::from("/tmp/handoff.json"));
                assert!(strict_tree);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let sec_status = Cli::try_parse_from([
            "epochfs",
            "status",
            "--workspace",
            "demo",
            "--security",
            "--json",
        ])
        .unwrap();
        match sec_status.command {
            Command::Status { security, json, .. } => {
                assert!(security);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let gc_cmd = Cli::try_parse_from([
            "epochfs",
            "gc",
            "--workspace",
            "demo",
            "--branch",
            "main",
            "--dry-run",
            "--grace-secs",
            "60",
            "--keep-events",
            "10",
            "--json",
        ])
        .unwrap();
        assert_eq!(gc_cmd.command.planned_day(), 9);
        match gc_cmd.command {
            Command::Gc {
                branch,
                dry_run,
                grace_secs,
                keep_events,
                json,
                ..
            } => {
                assert_eq!(branch.as_deref(), Some("main"));
                assert!(dry_run);
                assert_eq!(grace_secs, 60);
                assert_eq!(keep_events, Some(10));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let purge_cmd = Cli::try_parse_from([
            "epochfs",
            "purge",
            "--workspace",
            "demo",
            "--path",
            "secrets/token.txt",
            "--dry-run",
            "--json",
        ])
        .unwrap();
        assert_eq!(purge_cmd.command.planned_day(), 9);
        match purge_cmd.command {
            Command::Purge {
                path,
                dry_run,
                json,
                ..
            } => {
                assert_eq!(path, "secrets/token.txt");
                assert!(dry_run);
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
