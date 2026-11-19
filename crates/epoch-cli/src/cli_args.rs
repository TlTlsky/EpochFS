use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

/// EpochFS CLI entrypoint (`epoch`).
#[derive(Parser, Debug)]
#[command(
    name = "epoch",
    version,
    about = "EpochFS: versioned, attributable, crash-safe workspace filesystem for coding agents"
)]
pub struct Cli {
    /// Override workspace sidecar store directory (defaults to ~/.epochfs/workspaces/<id>).
    #[arg(long, global = true, env = "EPOCH_STORE_DIR", value_name = "DIR")]
    pub store: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Mount an EpochFS loopback workspace over FUSE (zone_a).
    Mount(MountArgs),
    /// Manage explicit named checkpoints (`ckpt/<name>`) (zone_a).
    Checkpoint(CheckpointArgs),
    /// Restore the workspace to a historical epoch or checkpoint (zone_a).
    Restore(RestoreArgs),
    /// Fork an isolated branch workspace from an epoch or checkpoint (zone_a).
    Fork(ForkArgs),
    /// Reclaim unreachable cold CAS objects safely (zone_a, P1).
    Gc(GcArgs),
    /// Run a process inside an attributed EpochFS session (zone_b).
    Run(RunArgs),
    /// Inspect committed epoch history (zone_b).
    History(HistoryArgs),
    /// Compare file changes between two epochs or against the worktree (zone_b).
    Diff(DiffArgs),
    /// Inspect or export six-element attribution audit logs (zone_b).
    Audit(AuditArgs),
    /// Record, query, invalidate, or revalidate version-bound knowledge artifacts (zone_b).
    Knowledge(KnowledgeArgs),
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictPolicyArg {
    ShadowDiverge,
    StrictCas,
    AuditedLww,
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterProfileArg {
    Full,
    BuildBypass,
}

#[derive(Args, Debug, Clone)]
pub struct MountArgs {
    /// Backing source workspace directory to expose via FUSE.
    pub workspace: PathBuf,
    /// Target FUSE mountpoint directory.
    pub mountpoint: PathBuf,
    /// Keep the FUSE daemon attached in the foreground.
    #[arg(long)]
    pub foreground: bool,
    /// Optional path where a readiness marker is written after /dev/fuse mount succeeds.
    #[arg(long, value_name = "PATH")]
    pub ready_file: Option<PathBuf>,
    /// Allow mounting over a non-empty mountpoint directory.
    #[arg(long)]
    pub allow_non_empty: bool,
    /// Same-file concurrent write conflict policy.
    #[arg(long, value_enum, default_value_t = ConflictPolicyArg::AuditedLww)]
    pub conflict_policy: ConflictPolicyArg,
    /// Archive filtering profile (P0 full vs P1 build-bypass).
    #[arg(long, value_enum, default_value_t = FilterProfileArg::Full)]
    pub filter_profile: FilterProfileArg,
}

#[derive(Args, Debug, Clone)]
pub struct CheckpointArgs {
    #[command(subcommand)]
    pub action: CheckpointCommand,
}

#[derive(Subcommand, Debug, Clone)]
pub enum CheckpointCommand {
    /// Create a named checkpoint at the current drained cut-off point.
    Create {
        /// Unique checkpoint name (must not contain '/' or start with 'E#').
        name: String,
        /// Optional human-readable description.
        #[arg(long, short = 'm')]
        message: Option<String>,
    },
    /// List existing checkpoints.
    List {
        #[arg(long)]
        json: bool,
    },
}

#[derive(Args, Debug, Clone)]
pub struct RestoreArgs {
    /// Target reference (`E#<id>`, `ckpt/<name>`, or epoch ID).
    pub target_ref: Option<String>,
    /// Also restore `.git/` metadata alongside the working tree.
    #[arg(long)]
    pub include_git: bool,
    /// Abort an interrupted two-phase restore by rolling back to pre-restore anchor.
    #[arg(long, conflicts_with = "resume_unfinished")]
    pub abort_unfinished: bool,
    /// Resume an interrupted two-phase restore idempotently.
    #[arg(long, conflicts_with = "abort_unfinished")]
    pub resume_unfinished: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ForkArgs {
    /// Source reference (`E#<id>`, `ckpt/<name>`, or epoch ID).
    pub source_ref: String,
    /// New independent mountpoint directory for the forked branch.
    #[arg(long, value_name = "DIR")]
    pub mountpoint: PathBuf,
    /// Optional branch name override.
    #[arg(long)]
    pub branch: Option<String>,
}

#[derive(Args, Debug, Clone)]
pub struct GcArgs {
    /// Retain micro-burst epochs newer than `<keep_days>` days.
    #[arg(long, default_value_t = 7)]
    pub keep_days: u32,
    /// Print reclaimable objects and bytes without deleting anything.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Args, Debug, Clone)]
pub struct RunArgs {
    /// Attribution principal identifier (`user:<name>:<sess>` or `agent:<type>:<sess>`).
    #[arg(long)]
    pub principal: Option<String>,
    /// Explicit session identifier.
    #[arg(long)]
    pub session: Option<String>,
    /// Optional task identifier within the session.
    #[arg(long)]
    pub task: Option<String>,
    /// Principal role hint (`user` or `agent`).
    #[arg(long)]
    pub role: Option<String>,
    /// Command and arguments to execute inside the attributed session.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    pub command: Vec<String>,
}

#[derive(Args, Debug, Clone)]
pub struct HistoryArgs {
    /// Maximum number of epoch records to display.
    #[arg(long, default_value_t = 20)]
    pub limit: usize,
    /// Filter by principal identifier.
    #[arg(long)]
    pub principal: Option<String>,
    /// Filter by workspace-relative path.
    #[arg(long)]
    pub path: Option<String>,
    /// Emit structured JSON output (consumed by P1-Stretch viewer per H-04).
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug, Clone)]
pub struct DiffArgs {
    /// Base epoch or checkpoint reference.
    pub from_ref: String,
    /// Target epoch or checkpoint reference (defaults to current worktree).
    pub to_ref: Option<String>,
    /// Limit diff to a workspace-relative path.
    #[arg(long)]
    pub path: Option<String>,
    /// Include `.git/` metadata differences.
    #[arg(long)]
    pub include_git: bool,
    /// Show summary diffstat only.
    #[arg(long)]
    pub stat: bool,
}

#[derive(Args, Debug, Clone)]
pub struct AuditArgs {
    /// Maximum number of attribution events to show.
    #[arg(long, default_value_t = 50)]
    pub limit: usize,
    /// Filter by principal identifier.
    #[arg(long)]
    pub principal: Option<String>,
    /// Export audit stream to a JSONL file (consumed by P1-Stretch viewer per H-04).
    #[arg(long, value_name = "JSONL_PATH")]
    pub export: Option<PathBuf>,
    /// Redact sensitive file names and user home paths during export.
    #[arg(long)]
    pub redact_paths: bool,
    /// Verify CAS integrity across audited history.
    #[arg(long)]
    pub verify: bool,
}

#[derive(Args, Debug, Clone)]
pub struct KnowledgeArgs {
    #[command(subcommand)]
    pub action: KnowledgeCommand,
}

#[derive(Subcommand, Debug, Clone)]
pub enum KnowledgeCommand {
    /// Record a new version-bound knowledge artifact.
    Record {
        #[arg(long)]
        kind: String,
        #[arg(long)]
        title: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        from_readset: bool,
        #[arg(long = "dep")]
        deps: Vec<String>,
        #[arg(long)]
        body: Option<String>,
        #[arg(long)]
        body_file: Option<PathBuf>,
    },
    /// Query knowledge artifacts and validity status.
    Query {
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        only_valid: bool,
        #[arg(long)]
        include_stale: bool,
        #[arg(long)]
        json: bool,
    },
    /// List knowledge artifacts (JSON output consumed by P1-Stretch viewer per H-04).
    List {
        #[arg(long, default_value = "all")]
        status: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    /// Manually mark a knowledge artifact as STALE.
    Invalidate {
        artifact_id: String,
        #[arg(long)]
        reason: String,
    },
    /// Revalidate a STALE knowledge artifact against current file hashes.
    Revalidate {
        artifact_id: String,
        #[arg(long)]
        update_deps_to_head: bool,
        #[arg(long)]
        note: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn cli_parses_mount_and_all_subcommands() {
        let dir = tempdir().expect("tempdir");
        let ws = dir.path().join("ws");
        let mnt = dir.path().join("mnt");
        let ready = dir.path().join("ready");

        let cli = Cli::try_parse_from([
            "epoch",
            "mount",
            ws.to_str().unwrap(),
            mnt.to_str().unwrap(),
            "--foreground",
            "--allow-non-empty",
            "--ready-file",
            ready.to_str().unwrap(),
        ])
        .expect("parse mount args");

        match cli.command {
            Command::Mount(args) => {
                assert!(args.foreground);
                assert!(args.allow_non_empty);
                assert_eq!(args.ready_file, Some(ready));
            }
            other => panic!("unexpected command parsed: {other:?}"),
        }

        assert!(Cli::try_parse_from(["epoch", "history", "--json"]).is_ok());
        assert!(Cli::try_parse_from(["epoch", "diff", "E#1", "E#2", "--stat"]).is_ok());
        assert!(Cli::try_parse_from(["epoch", "gc", "--dry-run"]).is_ok());
    }
}
