//! Standalone stdio JSON-RPC 2.0 MCP server binary (`epochfs-mcp`).

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{ArgGroup, Parser};
use epochfs_mcp::{MergeTest, build_locator_args, resolve_epochfs_bin, serve_stdio};

#[derive(Debug, Parser)]
#[command(
    name = "epochfs-mcp",
    version,
    about = "EpochFS synchronous stdio JSON-RPC 2.0 MCP server"
)]
#[command(group(
    ArgGroup::new("workspace_locator")
        .required(false)
        .multiple(false)
        .args(["lower", "state_dir", "workspace", "mount"])
))]
struct Cli {
    /// Locate workspace by backing lower directory
    #[arg(long)]
    lower: Option<PathBuf>,

    /// Locate workspace by explicit state directory
    #[arg(long)]
    state_dir: Option<PathBuf>,

    /// Locate workspace by workspace ID or name
    #[arg(long)]
    workspace: Option<String>,

    /// Locate workspace by active FUSE mountpoint
    #[arg(long)]
    mount: Option<PathBuf>,

    /// Explicit path to the `epochfs` CLI binary
    #[arg(long)]
    epochfs_bin: Option<PathBuf>,

    /// Shell command that must succeed before `merge_apply` commits. MCP clients cannot choose or
    /// skip it
    #[arg(long, value_name = "COMMAND")]
    merge_test: Option<String>,

    /// Seconds after which the merge test counts as failed
    #[arg(long, value_name = "SECS", default_value_t = 1800)]
    merge_test_timeout: u64,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let epochfs_bin = resolve_epochfs_bin(cli.epochfs_bin.as_deref());
    let locator_args = build_locator_args(
        cli.lower.as_deref(),
        cli.state_dir.as_deref(),
        cli.workspace.as_deref(),
        cli.mount.as_deref(),
    );

    let merge_test = cli.merge_test.map(|command| MergeTest {
        command,
        timeout_secs: cli.merge_test_timeout,
    });

    if let Err(err) = serve_stdio(epochfs_bin, locator_args, merge_test) {
        eprintln!("epochfs-mcp error: {err}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
