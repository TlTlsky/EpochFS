//! `epochfs` CLI entrypoint.

mod cmd_history;
mod cmd_mount;
mod cmd_stats;
mod cmd_workspace;
mod launcher;
mod output;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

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
    /// Mount a controlled workspace view via /dev/fuse (Day 2-3)
    Mount {
        #[arg(long)]
        lower: PathBuf,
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
    },
    /// Unmount a controlled workspace view (Day 2)
    Unmount {
        #[arg(long)]
        mountpoint: PathBuf,
    },
    /// Manage per-session isolated mount views (Day 4)
    View,
    /// Launch a controlled session with cgroup/subreaper attribution (Day 4)
    Run,
    /// Show workspace status, mounts, and attribution boundaries (Day 2)
    Status {
        #[arg(
            long,
            conflicts_with = "state_dir",
            required_unless_present = "state_dir"
        )]
        lower: Option<PathBuf>,
        #[arg(long, conflicts_with = "lower", required_unless_present = "lower")]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Query workspace event history (Day 3)
    History {
        #[arg(
            long,
            conflicts_with = "state_dir",
            required_unless_present = "state_dir"
        )]
        lower: Option<PathBuf>,
        #[arg(long, conflicts_with = "lower", required_unless_present = "lower")]
        state_dir: Option<PathBuf>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    /// Show workspace attribution and storage statistics (Day 3)
    Stats {
        #[arg(
            long,
            conflicts_with = "state_dir",
            required_unless_present = "state_dir"
        )]
        lower: Option<PathBuf>,
        #[arg(long, conflicts_with = "lower", required_unless_present = "lower")]
        state_dir: Option<PathBuf>,
        #[arg(long, default_value = "main")]
        branch: String,
        #[arg(long)]
        json: bool,
    },
    /// Show content diffs between versions or checkpoints (Day 5)
    Diff,
    /// Create or list workspace checkpoints (Day 5)
    Checkpoint,
    /// Restore workspace state with an append-only audit event (Day 5)
    Restore,
    /// Roll back workspace state to an earlier checkpoint or sequence (Day 5)
    Rollback,
    /// Fork an isolated workspace branch (Day 5)
    Fork,
    /// Inspect detected write-write conflicts (Day 6)
    Conflicts,
    /// Manage ReadSet-bound derived claims and handoff verification (Day 8)
    Claim,
    /// Inspect or export session ReadSet dependencies (Day 8)
    Readset,
    /// Verify or generate a cross-agent handoff bundle (Day 8)
    Handoff,
    /// Verify and repair WAL/SQLite/CAS consistency (Day 7)
    Fsck,
    /// Garbage-collect unreferenced CAS objects (Day 9)
    Gc,
    /// Physically purge a sensitive path from all history (Day 9)
    Purge,
}

impl Command {
    const fn planned_day(&self) -> u8 {
        match self {
            Self::Init { .. } | Self::Mount { .. } | Self::Unmount { .. } | Self::Status { .. } => {
                2
            }
            Self::History { .. } | Self::Stats { .. } => 3,
            Self::View | Self::Run => 4,
            Self::Diff | Self::Checkpoint | Self::Restore | Self::Rollback | Self::Fork => 5,
            Self::Conflicts => 6,
            Self::Fsck => 7,
            Self::Claim | Self::Readset | Self::Handoff => 8,
            Self::Gc | Self::Purge => 9,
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
            mountpoint,
            state_dir,
            ready_file,
            coalesce_ms,
            branch,
        } => cmd_mount::run_mount(
            lower,
            mountpoint,
            state_dir,
            ready_file,
            coalesce_ms,
            branch,
        ),
        Command::Unmount { mountpoint } => cmd_mount::run_unmount(mountpoint),
        Command::Status {
            lower,
            state_dir,
            json,
        } => cmd_workspace::run_status(lower, state_dir, json),
        Command::History {
            lower,
            state_dir,
            branch,
            path,
            actor,
            session,
            limit,
            json,
        } => cmd_history::run_history(lower, state_dir, branch, path, actor, session, limit, json),
        Command::Stats {
            lower,
            state_dir,
            branch,
            json,
        } => cmd_stats::run_stats(lower, state_dir, branch, json),
        other => {
            eprintln!("not implemented yet (Day {})", other.planned_day());
            return ExitCode::from(2);
        }
    };
    if let Err(err) = res {
        eprintln!("error: {err:#}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
