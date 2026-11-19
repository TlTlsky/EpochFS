use anyhow::Result;
use clap::Parser;
use serde::Serialize;
use tracing_subscriber::EnvFilter;

mod cli_args;
mod cmd_checkpoint;
mod cmd_fork;
mod cmd_gc;
mod cmd_mount;
mod cmd_restore;

use cli_args::{Cli, Command};

#[derive(Serialize)]
struct PendingZoneBStatus<'a> {
    status: &'static str,
    zone: &'static str,
    subcommand: &'a str,
    message: &'static str,
}

fn emit_zone_b_pending(subcommand: &str) -> Result<()> {
    let payload = PendingZoneBStatus {
        status: "not_implemented_in_m1",
        zone: "zone_b",
        subcommand,
        message: "Subcommand is owned by Member B (zone_b) and deferred to M2.",
    };
    println!("{}", serde_json::to_string_pretty(&payload)?);
    Ok(())
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init()
        .ok();

    let cli = Cli::parse();
    let store = cli.store.as_deref();

    match cli.command {
        Command::Mount(args) => cmd_mount::execute(args, store),
        Command::Checkpoint(args) => cmd_checkpoint::execute(args, store),
        Command::Restore(args) => cmd_restore::execute(args, store),
        Command::Fork(args) => cmd_fork::execute(args, store),
        Command::Gc(args) => cmd_gc::execute(args, store),
        Command::Run(_) => emit_zone_b_pending("run"),
        Command::History(_) => emit_zone_b_pending("history"),
        Command::Diff(_) => emit_zone_b_pending("diff"),
        Command::Audit(_) => emit_zone_b_pending("audit"),
        Command::Knowledge(_) => emit_zone_b_pending("knowledge"),
    }
}
