use anyhow::{Context, Result, bail};
use clap::Subcommand;
use epochfs_core::wal_meta::{FormatVersion, Journal, MetaDb};

use crate::cmd_gc::ensure_no_live_daemon;
use crate::cmd_workspace::{WorkspaceLocator, resolve_workspace};

const NO_LIMIT: &str = "none";

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Show or set the size above which only the hash of a file is kept, not its content
    LargeFileLimit {
        #[command(flatten)]
        locator: WorkspaceLocator,
        /// Bytes, or 'none' to store files of any size; omit to show the current value
        limit: Option<String>,
    },
}

pub fn run_config(action: ConfigCommand) -> Result<()> {
    let ConfigCommand::LargeFileLimit { locator, limit } = action;
    let ws = resolve_workspace(&locator)?;
    let db_path = ws.state_dir.join("meta.db");
    let Some(limit) = limit else {
        let current = MetaDb::open_read_only(&db_path)?.large_file_limit()?;
        println!("{}", describe(current));
        return Ok(());
    };
    let limit = parse_limit(&limit)?;
    ensure_no_live_daemon(&ws.state_dir)?;
    // Held until the end so that no other process mounts the workspace meanwhile.
    let (journal, _) = Journal::open(&ws.state_dir)?;
    if journal.db().format()? == FormatVersion::V2 {
        bail!("this workspace uses format v2, which never stores files above 64 MiB");
    }
    MetaDb::open(&db_path)?.set_large_file_limit(limit)?;
    println!("{}", describe(limit));
    Ok(())
}

fn parse_limit(raw: &str) -> Result<Option<u64>> {
    if raw == NO_LIMIT {
        return Ok(None);
    }
    raw.parse()
        .map(Some)
        .with_context(|| format!("'{raw}' is neither a number of bytes nor '{NO_LIMIT}'"))
}

fn describe(limit: Option<u64>) -> String {
    limit.map_or_else(|| NO_LIMIT.to_string(), |l| l.to_string())
}

#[cfg(test)]
mod tests {
    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    #[test]
    fn limit_is_set_only_in_an_unmounted_v3_workspace() {
        let dir = std::env::temp_dir().join(format!("epochfs_cli_config_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (lower, state) = (dir.join("lower"), dir.join("state"));
        std::fs::create_dir_all(&lower).unwrap();
        write_workspace_json(&state, "cli-config", &lower).unwrap();
        drop(Journal::open(&state).unwrap());
        let set = |limit: &str| {
            run_config(ConfigCommand::LargeFileLimit {
                locator: WorkspaceLocator {
                    state_dir: Some(state.clone()),
                    ..Default::default()
                },
                limit: Some(limit.into()),
            })
        };
        let db = || MetaDb::open(state.join("meta.db")).unwrap();

        assert!(set("100000000").unwrap_err().to_string().contains("v2"));
        epochfs_core::wal_meta::migrate_to_v3(&state).unwrap();
        for refused in ["1024", "1G", "-1"] {
            assert!(set(refused).is_err(), "{refused}");
        }
        {
            let _held = Journal::open(&state).unwrap();
            assert!(set("100000000").is_err());
        }
        assert_eq!(db().large_file_limit().unwrap(), None);
        set("100000000").unwrap();
        assert_eq!(db().large_file_limit().unwrap(), Some(100_000_000));
        set("none").unwrap();
        assert_eq!(db().large_file_limit().unwrap(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
