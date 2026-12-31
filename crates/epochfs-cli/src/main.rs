//! `epochfs` CLI entrypoint.

#[macro_use]
mod i18n;
mod cmd_agent;
mod cmd_checkpoint;
mod cmd_claim;
mod cmd_config;
mod cmd_conflicts;
mod cmd_diff;
mod cmd_fork;
mod cmd_fsck;
mod cmd_gc;
mod cmd_handoff;
mod cmd_history;
mod cmd_merge;
mod cmd_migrate;
mod cmd_mount;
mod cmd_purge;
mod cmd_readset;
mod cmd_restore;
mod cmd_stats;
mod cmd_ui;
mod cmd_view;
mod cmd_workspace;
mod launcher;
mod output;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use crate::cmd_workspace::WorkspaceLocator;

#[derive(Debug, Parser)]
#[command(
    name = "epochfs",
    version,
    about = "EpochFS: versioned, attributable user-space workspace for coding agents"
)]
struct Cli {
    /// Terminal language. Overrides EPOCHFS_LANG and leaves JSON unchanged.
    #[arg(long, global = true, value_enum)]
    lang: Option<i18n::Lang>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Initialize a controlled EpochFS workspace
    Init {
        #[arg(long)]
        lower: PathBuf,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Mount a controlled workspace view via /dev/fuse
    Mount(cmd_mount::MountArgs),
    /// Unmount a controlled workspace view
    Unmount {
        #[arg(long)]
        mountpoint: PathBuf,
    },
    /// Manage per-session isolated mount views
    View {
        #[command(subcommand)]
        action: cmd_view::ViewCommand,
    },
    /// Launch a controlled session with cgroup/subreaper attribution
    Run {
        /// Principal actor ID (auto-inferred from command when omitted, e.g. agent:claude-code)
        #[arg(long)]
        actor: Option<String>,
        /// Session ID (auto-generated as <cmd>-<8hex> when omitted)
        #[arg(long)]
        session: Option<String>,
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
    /// Show workspace status, mounts, and attribution boundaries
    Status {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        security: bool,
        #[arg(long)]
        json: bool,
    },
    /// Query workspace event history
    History(cmd_history::HistoryArgs),
    /// Show workspace attribution and storage statistics
    Stats {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show content diffs between revisions or checkpoints
    Diff {
        #[command(flatten)]
        locator: WorkspaceLocator,
        rev1: String,
        rev2: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long = "path", value_delimiter = ',')]
        paths: Vec<String>,
        #[arg(long = "path-literal", hide = true)]
        literal_paths: Vec<String>,
        #[arg(long)]
        context: Option<usize>,
        #[arg(long)]
        json: bool,
    },
    /// Create, list, or inspect workspace checkpoints
    Checkpoint {
        #[command(subcommand)]
        action: cmd_checkpoint::CheckpointCommand,
    },
    /// Restore workspace state with an append-only audit event
    Restore(cmd_restore::RestoreArgs),
    /// Roll back workspace state to an earlier checkpoint or sequence
    Rollback(cmd_restore::RollbackArgs),
    /// Fork an isolated workspace branch from a historical revision
    Fork(cmd_fork::ForkArgs),
    /// Merge the changes of one branch into another, completely or not at all
    Merge(Box<cmd_merge::MergeArgs>),
    /// List workspace branches
    Branches {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        json: bool,
    },
    /// List, inspect, or resolve write-write conflicts
    Conflicts {
        #[command(subcommand)]
        action: cmd_conflicts::ConflictsCommand,
    },
    /// Manage ReadSet-bound derived claims and handoff verification
    Claim {
        #[command(subcommand)]
        action: cmd_claim::ClaimCommand,
    },
    /// Inspect session ReadSet dependencies
    Readset {
        #[command(subcommand)]
        action: cmd_readset::ReadsetCommand,
    },
    /// Export or verify a cross-agent handoff bundle
    Handoff {
        #[command(subcommand)]
        action: cmd_handoff::HandoffCommand,
    },
    /// Verify and repair WAL/SQLite/CAS consistency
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
        /// Fast incremental consistency check starting from fsck_watermark.json
        #[arg(long)]
        incremental: bool,
    },
    /// Convert the workspace to storage format 3, or back
    Migrate(cmd_migrate::MigrateArgs),
    /// Start synchronous stdio JSON-RPC 2.0 MCP server
    Mcp {
        #[command(flatten)]
        locator: WorkspaceLocator,
        /// Shell command that must succeed before `merge_apply` commits. MCP clients cannot
        /// choose or skip it
        #[arg(long, value_name = "COMMAND")]
        merge_test: Option<String>,
        /// Seconds after which the merge test counts as failed
        #[arg(long, value_name = "SECS", default_value_t = cmd_merge::DEFAULT_TEST_TIMEOUT_SECS)]
        merge_test_timeout: u64,
    },
    /// Launch embedded full-Chinese Web Workbench over local HTTP/1.1
    Ui(cmd_ui::UiArgs),
    /// Generate MCP configurations and AGENTS.md instructions for coding agent tools
    Agent {
        #[command(subcommand)]
        action: cmd_agent::AgentCommand,
    },
    /// Show or change workspace settings
    Config {
        #[command(subcommand)]
        action: cmd_config::ConfigCommand,
    },
    /// Garbage-collect unreferenced CAS objects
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
    /// Physically purge a sensitive path from all history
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

fn main() -> ExitCode {
    let cli = Cli::parse();
    i18n::set_language(cli.lang);
    let res = match cli.command {
        Command::Init {
            lower,
            state_dir,
            name,
        } => cmd_workspace::run_init(lower, state_dir, name),
        Command::Mount(args) => cmd_mount::run_mount(args),
        Command::Unmount { mountpoint } => cmd_mount::run_unmount(mountpoint),
        Command::View { action } => match cmd_view::run_view(action) {
            Ok(code) => return ExitCode::from(code),
            Err(err) => Err(err),
        },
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
        Command::History(args) => cmd_history::run_history(args),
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
            literal_paths,
            context,
            json,
        } => cmd_diff::run_diff(
            locator,
            rev1,
            rev2,
            branch,
            cmd_diff::merge_diff_paths(paths, literal_paths),
            context,
            json,
        ),
        Command::Checkpoint { action } => cmd_checkpoint::run_checkpoint(action),
        Command::Restore(args) => cmd_restore::run_restore(args, false),
        Command::Rollback(args) => cmd_restore::run_restore(args.into(), true),
        Command::Fork(args) => cmd_fork::run_fork(args),
        Command::Merge(args) => match cmd_merge::run_merge(*args) {
            Ok(code) => return ExitCode::from(code),
            Err(err) => Err(err),
        },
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
            incremental,
        } => match cmd_fsck::run_fsck(
            locator,
            branch,
            json,
            check_only,
            verify_content,
            incremental,
        ) {
            Ok(true) => return ExitCode::SUCCESS,
            Ok(false) => return ExitCode::from(1),
            Err(err) => Err(err),
        },
        Command::Migrate(args) => cmd_migrate::run_migrate(args),
        Command::Mcp {
            locator,
            merge_test,
            merge_test_timeout,
        } => {
            let merge_test = merge_test.map(|command| epochfs_mcp::MergeTest {
                command,
                timeout_secs: merge_test_timeout,
            });
            let locator_args = epochfs_mcp::build_locator_args(
                locator.lower.as_deref(),
                locator.state_dir.as_deref(),
                locator.workspace.as_deref(),
                locator.mount.as_deref(),
            );
            std::env::current_exe()
                .map_err(anyhow::Error::from)
                .and_then(|epochfs_bin| {
                    epochfs_mcp::serve_stdio(epochfs_bin, locator_args, merge_test)
                        .map_err(anyhow::Error::from)
                })
        }
        Command::Ui(args) => cmd_ui::run_ui(args),
        Command::Agent { action } => cmd_agent::run_agent(action),
        Command::Config { action } => cmd_config::run_config(action),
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
        i18n::print_cli_error(&err);
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use epochfs_core::model::{ConflictMode, OpKind};

    use super::*;

    #[test]
    fn workspace_locator_allows_omission_and_enforces_four_way_mutual_exclusion() {
        for sub in [
            "status", "history", "stats", "branches", "mcp", "fsck", "ui",
        ] {
            assert!(Cli::try_parse_from(["epochfs", sub]).is_ok());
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
    fn mount_requires_actor_and_session_pair_and_forbids_both_lower_and_workspace() {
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
        // Zero-config mount discovers workspace from CWD/env when only --mountpoint is provided.
        assert!(Cli::try_parse_from(["epochfs", "mount", "--mountpoint", "/tmp/m"]).is_ok());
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
            Command::Mount(args) => {
                assert!(args.no_bypass);
                assert!(!args.passthrough);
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
            Command::Mount(args) => {
                assert!(!args.no_bypass);
                assert!(args.passthrough);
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
    fn run_subcommand_parses_explicit_and_omitted_actor_session() {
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
                assert_eq!(actor.as_deref(), Some("agent:codex"));
                assert_eq!(session.as_deref(), Some("smoke-cg"));
                assert!(no_cgroup);
                assert_eq!(command, vec!["python3", "-c", "print(1)"]);
            }
            other => panic!("unexpected parsed command: {other:?}"),
        }

        let inferred = Cli::try_parse_from(["epochfs", "run", "--", "claude", "-p", "hi"]).unwrap();
        match inferred.command {
            Command::Run {
                actor,
                session,
                command,
                ..
            } => {
                assert!(actor.is_none());
                assert!(session.is_none());
                assert_eq!(command, vec!["claude", "-p", "hi"]);
            }
            other => panic!("unexpected parsed command: {other:?}"),
        }
    }

    #[test]
    fn cli_history_diff_checkpoint_restore_rollback_fork_parse_cleanly() {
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
            Command::History(args) => {
                assert_eq!(args.op, Some(OpKind::Restore));
                assert_eq!(args.since_seq, Some(3));
                assert_eq!(args.until_seq, Some(10));
            }
            other => panic!("unexpected command: {other:?}"),
        }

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
            Command::Restore(args) => {
                assert_eq!(args.base.rev, "cp-init");
                assert_eq!(args.paths, vec!["a.txt", "b.txt", "c.txt"]);
                assert!(args.base.force);
                assert!(args.base.json);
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
            Cli::try_parse_from(["epochfs", "rollback", "--mount", "/tmp/ws", "cp-init"]).is_ok()
        );

        assert!(Cli::try_parse_from(["epochfs", "fork", "--mount", "/tmp/ws", "cp-init"]).is_err());
        assert!(
            Cli::try_parse_from([
                "epochfs", "fork", "--mount", "/tmp/ws", "cp-init", "--name", "branch-a", "--json",
            ])
            .is_ok()
        );
    }

    #[test]
    fn cli_mount_conflict_mode_and_conflicts_subcommands_parse_cleanly() {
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
            Command::Mount(args) => {
                assert_eq!(args.conflict_mode, ConflictMode::Sidecar);
                assert_eq!(args.attr_ttl_ms, 0);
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
            "--attr-ttl-ms",
            "750",
        ])
        .unwrap();
        match reject_mount.command {
            Command::Mount(args) => {
                assert_eq!(args.conflict_mode, ConflictMode::Reject);
                assert_eq!(args.attr_ttl_ms, 750);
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
                    action: cmd_conflicts::ConflictsCommand::Resolve(args),
                } => {
                    assert_eq!(args.target, "cfl-1");
                    assert_eq!(args.keep, expected);
                    assert!(args.force);
                    assert_eq!(args.actor.as_deref(), Some("user:local"));
                    assert_eq!(args.session.as_deref(), Some("human"));
                    assert!(args.json);
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }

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
    fn cli_fsck_agent_and_history_recoverysync_parse_cleanly() {
        assert!(Cli::try_parse_from(["epochfs", "fsck"]).is_ok());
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
            Command::History(args) => {
                assert_eq!(args.op, Some(OpKind::RecoverySync));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        assert!(Cli::try_parse_from(["epochfs", "agent", "list", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["epochfs", "agent", "config", "claude-code"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "agent",
                "config",
                "codex",
                "--workspace",
                "demo",
                "--bin",
                "/usr/local/bin/epochfs",
                "--out",
                "/tmp/config.toml",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "agent",
                "config",
                "cursor",
                "--workspace",
                "demo",
                "--mount",
                "/tmp/ws",
            ])
            .is_err()
        );
    }

    #[test]
    fn cli_readset_claim_and_handoff_subcommands_parse_cleanly() {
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
                action: cmd_claim::ClaimCommand::Add(args),
            } => {
                assert_eq!(args.session.as_deref(), Some("agy-s1"));
                assert_eq!(args.actor.as_deref(), Some("agent:antigravity"));
                assert_eq!(args.kind, ClaimKind::TestResult);
                assert_eq!(args.summary, "unit tests pass");
                assert_eq!(args.paths, vec!["src/lib.rs", "src/util.rs", "README.md"]);
                assert!(args.json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        // claim add & handoff export allow omitting --session and workspace locator for env/CWD fallback.
        assert!(
            Cli::try_parse_from([
                "epochfs",
                "claim",
                "add",
                "--kind",
                "Summary",
                "--summary",
                "ok"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["epochfs", "handoff", "export", "--out", "/tmp/h.json"]).is_ok()
        );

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
                assert_eq!(session.as_deref(), Some("agy-s1"));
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

    #[test]
    fn cli_path_literal_preserves_commas_while_cli_path_keeps_comma_delimiter() {
        let diff_parsed = Cli::try_parse_from([
            "epochfs",
            "diff",
            "--workspace",
            "demo",
            "--path",
            "src/lib.rs,README.md",
            "--path-literal",
            "dir,1/file,2.rs",
            "--json",
            "@cp:init",
            "@work",
        ])
        .unwrap();
        match diff_parsed.command {
            Command::Diff {
                rev1,
                rev2,
                paths,
                literal_paths,
                json,
                ..
            } => {
                assert_eq!(rev1, "@cp:init");
                assert_eq!(rev2.as_deref(), Some("@work"));
                assert_eq!(paths, vec!["src/lib.rs", "README.md"]);
                assert_eq!(literal_paths, vec!["dir,1/file,2.rs"]);
                assert_eq!(
                    cmd_diff::merge_diff_paths(paths, literal_paths),
                    vec!["src/lib.rs", "README.md", "dir,1/file,2.rs"]
                );
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let claim_parsed = Cli::try_parse_from([
            "epochfs",
            "claim",
            "add",
            "--workspace",
            "demo",
            "--session",
            "agy-s1",
            "--kind",
            "TestResult",
            "--summary",
            "comma files pass",
            "--json",
            "--path-literal",
            "dir,1/file,2.rs",
            "--path-literal",
            "root,comma.txt",
        ])
        .unwrap();
        match claim_parsed.command {
            Command::Claim {
                action: cmd_claim::ClaimCommand::Add(args),
            } => {
                assert!(args.paths.is_empty());
                assert_eq!(
                    args.literal_paths,
                    vec!["dir,1/file,2.rs", "root,comma.txt"]
                );
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let hist_parsed = Cli::try_parse_from([
            "epochfs",
            "history",
            "--workspace",
            "demo",
            "--path",
            "dir,1/file,2.rs",
            "--json",
        ])
        .unwrap();
        match hist_parsed.command {
            Command::History(args) => {
                assert_eq!(args.path.as_deref(), Some("dir,1/file,2.rs"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        // End-to-end MCP -> CLI argv bridge verification on comma-containing filenames.
        #[cfg(unix)]
        {
            use std::fs;
            use std::io::{BufReader, Cursor};
            use std::os::unix::fs::PermissionsExt;
            use std::time::Duration;

            use epochfs_core::cas::{CasConfig, CasStore};
            use epochfs_core::coalesce::PathRouter;
            use epochfs_core::model::{BranchId, ContentHash, RelPath, SessionId};
            use epochfs_core::readset::{ClaimFilter, ClaimStatus, list_claims};
            use epochfs_core::version::{CheckpointOptions, create_checkpoint};
            use epochfs_core::wal_meta::{Journal, MetaDb};
            use epochfs_core::workspace::write_workspace_json;

            let dir = std::env::temp_dir()
                .join(format!("epochfs_mcp_cli_comma_e2e_{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            let lower = dir.join("lower");
            let state = dir.join("state");
            fs::create_dir_all(lower.join("dir,1")).unwrap();
            fs::write(lower.join("dir,1/file,2.rs"), b"v1\n").unwrap();
            fs::write(lower.join("root,comma.txt"), b"r1\n").unwrap();

            let branch = BranchId::new("main");
            {
                let (mut journal, _) = Journal::open(&state).unwrap();
                let cas = CasStore::open(&state, CasConfig::default()).unwrap();
                let router = PathRouter::load(&lower).unwrap();
                journal
                    .ensure_baseline_seeded(&lower, &cas, &router, &branch)
                    .unwrap();
                journal
                    .db()
                    .upsert_readset_entry(
                        &SessionId::new("mcp-s1"),
                        &branch,
                        &RelPath::new("dir,1/file,2.rs").unwrap(),
                        &ContentHash::of(b"v1\n"),
                        1,
                        100,
                    )
                    .unwrap();
                journal
                    .db()
                    .upsert_readset_entry(
                        &SessionId::new("mcp-s1"),
                        &branch,
                        &RelPath::new("root,comma.txt").unwrap(),
                        &ContentHash::of(b"r1\n"),
                        1,
                        101,
                    )
                    .unwrap();
            }
            write_workspace_json(&state, "mcp-comma-ws", &lower).unwrap();
            create_checkpoint(
                &state,
                &branch,
                &CheckpointOptions {
                    name: "init".into(),
                    ..Default::default()
                },
            )
            .unwrap();
            fs::write(lower.join("dir,1/file,2.rs"), b"v2\n").unwrap();

            let capture_dir = dir.join("calls");
            fs::create_dir_all(&capture_dir).unwrap();
            let recorder = dir.join("record-argv.sh");
            fs::write(
                &recorder,
                format!(
                    "#!/bin/sh\nn=0\nwhile [ -e '{}/call_'\"$n\" ]; do n=$((n+1)); done\nprintf '%s\\0' \"$@\" > '{}/call_'\"$n\"\nprintf '{{\"ok\":true}}\\n'\n",
                    capture_dir.display(),
                    capture_dir.display()
                ),
            )
            .unwrap();
            fs::set_permissions(&recorder, fs::Permissions::from_mode(0o755)).unwrap();

            let rpc_in = format!(
                "{}\n{}\n",
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "workspace_diff",
                        "arguments": {
                            "from": "@cp:init",
                            "to": "@work",
                            "path": "dir,1/file,2.rs"
                        }
                    }
                }),
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "claim_register",
                        "arguments": {
                            "session": "mcp-s1",
                            "kind": "Summary",
                            "summary": "comma paths via mcp",
                            "paths": ["dir,1/file,2.rs", "root,comma.txt"]
                        }
                    }
                }),
            );
            let mut rpc_out = Vec::new();
            let loc_args = epochfs_mcp::build_locator_args(None, Some(&state), None, None);
            epochfs_mcp::serve_stdio_with_io(
                BufReader::new(Cursor::new(rpc_in.into_bytes())),
                &mut rpc_out,
                recorder,
                loc_args,
                Duration::from_secs(5),
            )
            .unwrap();

            for call_idx in [0, 1] {
                let raw = fs::read(capture_dir.join(format!("call_{call_idx}"))).unwrap();
                let mut argv = vec!["epochfs".to_string()];
                for part in raw.split(|&b| b == 0).filter(|s| !s.is_empty()) {
                    argv.push(String::from_utf8(part.to_vec()).unwrap());
                }
                let cli = Cli::try_parse_from(&argv).unwrap();
                match cli.command {
                    Command::Diff {
                        locator,
                        rev1,
                        rev2,
                        branch,
                        paths,
                        literal_paths,
                        context,
                        json,
                    } => {
                        let merged = cmd_diff::merge_diff_paths(paths, literal_paths);
                        assert_eq!(merged, vec!["dir,1/file,2.rs"]);
                        cmd_diff::run_diff(locator, rev1, rev2, branch, merged, context, json)
                            .unwrap();
                    }
                    Command::Claim { action } => {
                        assert_eq!(cmd_claim::run_claim(action).unwrap(), 0);
                    }
                    other => panic!("unexpected MCP-dispatched command: {other:?}"),
                }
            }

            let db_ro = MetaDb::open_read_only(state.join("meta.db")).unwrap();
            let claims = list_claims(
                &db_ro,
                &ClaimFilter {
                    branch_id: Some(branch),
                    session_id: Some(SessionId::new("mcp-s1")),
                    ids: Vec::new(),
                    status: None,
                },
            )
            .unwrap();
            assert_eq!(claims.len(), 1);
            // `dir,1/file,2.rs` changed on disk (`v1` -> `v2`) only in lower (@work), not in MetaDb branch head,
            // so both ReadSet entries against branch head are Fresh and bound as exact 2 comma-containing paths!
            assert_eq!(claims[0].status, ClaimStatus::Fresh);
            let mut dep_paths: Vec<&str> = claims[0]
                .dependencies
                .iter()
                .map(|d| d.rel_path.as_str())
                .collect();
            dep_paths.sort_unstable();
            assert_eq!(dep_paths, vec!["dir,1/file,2.rs", "root,comma.txt"]);

            let _ = fs::remove_dir_all(&dir);
        }
    }
}
