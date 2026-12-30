//! Controlled session launcher (`epochfs run`) with cgroup scope and subreaper support.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use epochfs_core::attribution::{classify_agent_process, generate_session_token};
use epochfs_core::model::{ActorId, SessionId};
use epochfs_core::platform::LaunchSpec;
#[cfg(windows)]
use epochfs_core::platform::LauncherRuntime;
#[cfg(target_os = "linux")]
use epochfs_linux::proc_probe::{LaunchOptions, LinuxSessionLauncher};
#[cfg(windows)]
use epochfs_win::WinJobLauncher;

use crate::cmd_workspace::validate_identity_flag;

fn extract_command_basename(command: &[String]) -> Result<String> {
    let first = command.first().context("command must not be empty")?;
    let leaf = Path::new(first)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(first.as_str());
    let lower = leaf.to_ascii_lowercase();
    let stripped = [".exe", ".cmd", ".bat"]
        .into_iter()
        .find_map(|ext| {
            lower
                .ends_with(ext)
                .then(|| &leaf[..leaf.len() - ext.len()])
        })
        .unwrap_or(leaf);
    let sanitized: String = stripped
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches('-');
    Ok(if trimmed.is_empty() {
        "cmd".to_string()
    } else {
        trimmed.to_string()
    })
}

pub fn infer_run_identity(
    actor: Option<String>,
    session: Option<String>,
    command: &[String],
) -> Result<(ActorId, SessionId)> {
    if command.is_empty() {
        bail!("command must not be empty");
    }
    let raw_base = extract_command_basename(command)?;
    let matched_sig =
        classify_agent_process(Some(Path::new(&command[0])), &raw_base, None, command);
    let session_base = matched_sig.map_or(raw_base.as_str(), |sig| {
        if sig
            .exe_names
            .iter()
            .any(|n| raw_base.eq_ignore_ascii_case(n))
        {
            raw_base.as_str()
        } else {
            sig.default_cmd
        }
    });

    let resolved_actor = match actor {
        Some(a) => {
            validate_identity_flag("--actor", &a)?;
            a
        }
        None => matched_sig.map_or_else(|| format!("tool:{raw_base}"), |sig| sig.actor.to_string()),
    };

    let resolved_session = match session {
        Some(s) => {
            validate_identity_flag("--session", &s)?;
            s
        }
        None => {
            let token = generate_session_token();
            format!("{session_base}-{}", &token[..8])
        }
    };

    Ok((
        ActorId::new(resolved_actor),
        SessionId::new(resolved_session),
    ))
}

pub fn run_session(
    actor: Option<String>,
    session: Option<String>,
    cwd: Option<PathBuf>,
    no_cgroup: bool,
    command: Vec<String>,
) -> Result<i32> {
    let (actor_id, session_id) = infer_run_identity(actor, session, &command)?;
    let workdir = match cwd {
        Some(dir) => dir,
        None => std::env::current_dir().context("failed to determine current working directory")?,
    };
    let spec = LaunchSpec {
        actor_id,
        session_id,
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

    #[cfg(windows)]
    {
        let _ = no_cgroup;
        let code = WinJobLauncher::default()
            .with_inherit_stdio(true)
            .spawn_session(&spec)?;
        Ok(code)
    }

    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (spec, no_cgroup);
        bail!("controlled session launcher (`epochfs run`) is only supported on Linux and Windows")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infer_run_identity_maps_known_agents_and_generates_hex_session() {
        let cases = [
            (
                vec!["/usr/local/bin/claude", "-p", "hi"],
                "agent:claude-code",
                "claude-",
            ),
            (vec!["codex", "--full-auto"], "agent:codex", "codex-"),
            (vec!["gemini.exe"], "agent:gemini-cli", "gemini-"),
            (vec!["opencode"], "agent:opencode", "opencode-"),
            (vec!["aider", "--model", "sonnet"], "agent:aider", "aider-"),
            (vec!["cursor"], "agent:cursor", "cursor-"),
            (vec!["windsurf"], "agent:windsurf", "windsurf-"),
            (vec!["zed"], "agent:zed", "zed-"),
            (vec!["copilot"], "agent:copilot-cli", "copilot-"),
            (
                vec!["gh", "copilot", "suggest"],
                "agent:copilot-cli",
                "copilot-",
            ),
            (
                vec!["python3", "-c", "print(1)"],
                "tool:python3",
                "python3-",
            ),
        ];
        for (cmd, expected_actor, expected_prefix) in cases {
            let cmd_vec: Vec<String> = cmd.into_iter().map(str::to_string).collect();
            let (actor, session) = infer_run_identity(None, None, &cmd_vec).unwrap();
            assert_eq!(actor.as_str(), expected_actor);
            let suffix = session
                .as_str()
                .strip_prefix(expected_prefix)
                .unwrap_or_else(|| panic!("expected prefix '{expected_prefix}' in '{session}'"));
            assert_eq!(suffix.len(), 8);
            assert!(
                suffix
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            );
        }

        // Explicit --actor / --session override inferred defaults.
        let (actor, session) = infer_run_identity(
            Some("user:alice".into()),
            Some("manual-1".into()),
            &["claude".into()],
        )
        .unwrap();
        assert_eq!(actor.as_str(), "user:alice");
        assert_eq!(session.as_str(), "manual-1");

        assert!(infer_run_identity(Some("   ".into()), None, &["echo".into()]).is_err());
        assert!(infer_run_identity(None, Some("bad\ns1".into()), &["echo".into()]).is_err());
    }
}
