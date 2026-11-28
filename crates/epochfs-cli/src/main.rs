//! `epochfs` CLI entrypoint.

mod launcher;
mod output;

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
    Init,
    /// Mount a controlled workspace view via /dev/fuse (Day 2)
    Mount,
    /// Unmount a controlled workspace view (Day 2)
    Unmount,
    /// Manage per-session isolated mount views (Day 4)
    View,
    /// Launch a controlled session with cgroup/subreaper attribution (Day 4)
    Run,
    /// Show workspace status, mounts, and attribution boundaries (Day 2)
    Status,
    /// Query workspace event history (Day 3)
    History,
    /// Show workspace attribution and storage statistics (Day 3)
    Stats,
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
            Self::Init | Self::Mount | Self::Unmount | Self::Status => 2,
            Self::History | Self::Stats => 3,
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
    eprintln!("not implemented yet (Day {})", cli.command.planned_day());
    ExitCode::from(2)
}
