use std::path::PathBuf;

use anyhow::Result;
use epochfs_core::model::RelPath;
use epochfs_core::version::HistoryFilter;
use epochfs_core::wal_meta::MetaDb;

use crate::cmd_workspace::resolve_workspace;
use crate::output::print_history;

#[allow(clippy::too_many_arguments)]
pub fn run_history(
    lower: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    branch: Option<String>,
    path: Option<String>,
    actor: Option<String>,
    session: Option<String>,
    limit: usize,
    json_out: bool,
) -> Result<()> {
    let (state_dir, _meta) = resolve_workspace(lower, state_dir)?;
    let parsed_path = match path {
        Some(raw) if raw == "." => Some(RelPath::root()),
        Some(raw) => Some(RelPath::parse_or_root(&raw)?),
        None => None,
    };
    let filter = HistoryFilter {
        branch,
        path: parsed_path,
        actor,
        session,
        limit,
    };
    let db = MetaDb::open_read_only(state_dir.join("meta.db"))?;
    let events = db.query_history(&filter)?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&events)?);
    } else {
        print_history(&events);
    }
    Ok(())
}
