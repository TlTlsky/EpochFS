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
    /// Manage per-session isolated mount views (Day 4)
    View,
    /// Launch a controlled session with cgroup/subreaper attribution (Day 4)
    Run,
    /// Show workspace status, mounts, and attribution boundaries (Day 2)
    Status,
    /// Query workspace event history (Day 3)
    History,
    /// Show content diffs between versions or checkpoints (Day 5)
    Diff,
    /// Create or list workspace checkpoints (Day 5)
    Checkpoint,
    /// Restore workspace state with an append-only audit event (Day 5)
    Restore,
    /// Fork an isolated workspace branch (Day 5)
    Fork,
    /// Manage ReadSet-bound derived claims and handoff verification (Day 8)
    Claim,
    /// Verify and repair WAL/SQLite/CAS consistency (Day 7)
    Fsck,
}

impl Command {
    const fn planned_day(&self) -> u8 {
        match self {
            Self::Init | Self::Mount | Self::Status => 2,
            Self::History => 3,
            Self::View | Self::Run => 4,
            Self::Diff | Self::Checkpoint | Self::Restore | Self::Fork => 5,
            Self::Fsck => 7,
            Self::Claim => 8,
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    eprintln!("not implemented yet (Day {})", cli.command.planned_day());
    ExitCode::from(2)
}
