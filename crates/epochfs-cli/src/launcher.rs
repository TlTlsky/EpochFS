//! Day 4 (§5.10, §7.1): Controlled session launcher (`epochfs run`) with cgroup scope and subreaper support.

use std::path::PathBuf;

use anyhow::{Context, Result};
use epochfs_core::model::{ActorId, SessionId};
use epochfs_core::platform::LaunchSpec;

#[cfg(target_os = "linux")]
use epochfs_linux::proc_probe::{LaunchOptions, LinuxSessionLauncher};

pub fn run_session(
    actor: String,
    session: String,
    cwd: Option<PathBuf>,
    no_cgroup: bool,
    command: Vec<String>,
) -> Result<i32> {
    let workdir = match cwd {
        Some(dir) => dir,
        None => std::env::current_dir().context("failed to determine current working directory")?,
    };
    let spec = LaunchSpec {
        actor_id: ActorId::new(actor),
        session_id: SessionId::new(session),
        workdir,
        command,
    };

    #[cfg(target_os = "linux")]
    {
        let code = LinuxSessionLauncher::new().run_with_options(&LaunchOptions {
            spec,
            allow_cgroup: !no_cgroup,
            runtime_dir: None,
        })?;
        Ok(code)
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (spec, no_cgroup);
        anyhow::bail!("controlled session launcher (`epochfs run`) is only supported on Linux")
    }
}
