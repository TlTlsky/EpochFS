//! `epochfs view create|list|remove` CLI subcommands.

#[cfg(any(target_os = "linux", test))]
use std::fs;
#[cfg(target_os = "linux")]
use std::io;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::path::PathBuf;

#[cfg(any(target_os = "linux", test))]
use anyhow::Context;
use anyhow::{Result, bail};
use clap::{ArgGroup, Subcommand};
#[cfg(target_os = "linux")]
use epochfs_core::model::{ActorId, EpochError, SessionId};
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    ActiveViewInfo, DaemonRequest, DaemonResponse, daemon_socket_for_branch, query_daemon_views,
    send_branch_daemon_request,
};
#[cfg(target_os = "linux")]
use serde_json::{Value, json};

use crate::cmd_workspace::WorkspaceLocator;
#[cfg(target_os = "linux")]
use crate::cmd_workspace::{
    detect_mounted_branch, localized_view_mode_label, resolve_workspace, validate_identity_flag,
    validate_ws_name, view_to_json,
};

#[derive(Debug, Subcommand)]
pub enum ViewCommand {
    /// Create an isolated L3 per-session mount view attached to the running workspace daemon
    Create {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        actor: String,
        #[arg(long)]
        session: String,
        #[arg(long, visible_alias = "mountpoint")]
        dir: PathBuf,
        #[arg(long)]
        view_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// List active workspace mount views
    List {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Remove an isolated secondary mount view by directory or view ID
    #[command(group(
        ArgGroup::new("remove_target")
            .required(true)
            .multiple(false)
            .args(["dir", "view_id"])
    ))]
    Remove {
        #[command(flatten)]
        locator: WorkspaceLocator,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long, visible_alias = "mountpoint")]
        dir: Option<PathBuf>,
        #[arg(long)]
        view_id: Option<String>,
        #[arg(long)]
        json: bool,
    },
}

#[cfg(target_os = "linux")]
fn send_view_branch_daemon_request(
    state_dir: &Path,
    branch: &str,
    req: &DaemonRequest,
) -> Result<DaemonResponse> {
    validate_ws_name(branch)?;
    let sock = daemon_socket_for_branch(state_dir, branch);
    if fs::symlink_metadata(&sock).is_err() {
        bail!(
            "workspace branch '{branch}' is not currently mounted (missing '{}'); start 'epochfs mount' first",
            sock.display()
        );
    }
    send_branch_daemon_request(state_dir, branch, req).map_err(|err| match err {
        EpochError::Io(ref io_err)
            if matches!(
                io_err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            anyhow::anyhow!(
                "workspace branch '{branch}' is not currently mounted ({io_err}); start 'epochfs mount' first"
            )
        }
        other => anyhow::Error::new(other),
    })
}

#[cfg(any(target_os = "linux", test))]
fn absolutize_client_path(path: PathBuf) -> Result<PathBuf> {
    if path.is_relative() {
        Ok(std::env::current_dir()
            .context("failed to determine current working directory")?
            .join(path))
    } else {
        Ok(path)
    }
}

#[cfg(any(target_os = "linux", test))]
fn resolve_remove_dir_target(dir: PathBuf) -> Result<String> {
    let d = absolutize_client_path(dir)?;
    match fs::canonicalize(&d) {
        Ok(canon) => Ok(canon.to_string_lossy().into_owned()),
        Err(_) => Ok(d.to_string_lossy().into_owned()),
    }
}

#[cfg(target_os = "linux")]
fn print_views_output(views: &[ActiveViewInfo], json_out: bool) -> Result<()> {
    if json_out {
        let items: Vec<Value> = views.iter().map(view_to_json).collect();
        println!("{}", serde_json::to_string_pretty(&items)?);
    } else if views.is_empty() {
        localized!(println, "no active views", "暂无活动视图");
    } else {
        for v in views {
            localized!(
                println,
                "{} is_primary={} mode={} actor={} session={} trust={:?} mountpoint={}",
                "视图 {} 主视图={} 模式={} 操作者={} 会话={} 可信度={:?} 挂载点={}",
                v.view_id,
                v.is_primary,
                localized_view_mode_label(v),
                v.actor_id,
                v.session_id,
                v.trust_level,
                v.mountpoint.display()
            );
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub fn run_view(cmd: ViewCommand) -> Result<()> {
    match cmd {
        ViewCommand::Create {
            locator,
            branch,
            actor,
            session,
            dir,
            view_id,
            json: json_out,
        } => {
            validate_identity_flag("--actor", &actor)?;
            validate_identity_flag("--session", &session)?;
            if let Some(ref id) = view_id {
                validate_identity_flag("--view-id", id)?;
            }

            let ws = resolve_workspace(&locator)?;
            let target_branch = ws.target_branch(branch)?;
            let mountpoint = absolutize_client_path(dir)?;
            let req = DaemonRequest::CreateView {
                view_id,
                mountpoint,
                actor_id: ActorId::new(actor),
                session_id: SessionId::new(session),
            };

            match send_view_branch_daemon_request(&ws.state_dir, &target_branch, &req)? {
                DaemonResponse::ViewCreated { view } => {
                    if json_out {
                        println!("{}", serde_json::to_string_pretty(&view_to_json(&view))?);
                    } else {
                        localized!(
                            println,
                            "branch: {}\nview_id: {}\nis_primary: {}\nmode: {}\nactor_id: {}\nsession_id: {}\ntrust_level: {:?}\nmountpoint: {}",
                            "已创建视图，分支：{}\n视图编号：{}\n主视图：{}\n模式：{}\n操作者：{}\n会话：{}\n可信度：{:?}\n挂载点：{}",
                            target_branch,
                            view.view_id,
                            view.is_primary,
                            localized_view_mode_label(&view),
                            view.actor_id,
                            view.session_id,
                            view.trust_level,
                            view.mountpoint.display()
                        );
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => bail!("{message}"),
                other => bail!("unexpected daemon response: {other:?}"),
            }
        }
        ViewCommand::List {
            locator,
            branch,
            json: json_out,
        } => {
            let ws = resolve_workspace(&locator)?;
            if branch.is_none() && ws.mount.is_none() {
                if let Some(views) = query_daemon_views(&ws.state_dir) {
                    return print_views_output(&views, json_out);
                }
                match send_view_branch_daemon_request(
                    &ws.state_dir,
                    "main",
                    &DaemonRequest::ListViews,
                )? {
                    DaemonResponse::Views { views } => return print_views_output(&views, json_out),
                    DaemonResponse::Error { message } => bail!("{message}"),
                    other => bail!("unexpected daemon response: {other:?}"),
                }
            }

            let target_branch = ws.target_branch(branch)?;
            match send_view_branch_daemon_request(
                &ws.state_dir,
                &target_branch,
                &DaemonRequest::ListViews,
            )? {
                DaemonResponse::Views { views } => print_views_output(&views, json_out),
                DaemonResponse::Error { message } => bail!("{message}"),
                other => bail!("unexpected daemon response: {other:?}"),
            }
        }
        ViewCommand::Remove {
            locator,
            branch,
            dir,
            view_id,
            json: json_out,
        } => {
            let ws = resolve_workspace(&locator)?;
            let target_branch = match branch {
                Some(b) => {
                    validate_ws_name(&b)?;
                    b
                }
                None => {
                    if let Some(ref mnt) = ws.mount {
                        detect_mounted_branch(&ws.state_dir, mnt)
                            .unwrap_or_else(|| "main".to_string())
                    } else if let Some(ref d) = dir {
                        detect_mounted_branch(&ws.state_dir, d)
                            .unwrap_or_else(|| "main".to_string())
                    } else {
                        "main".to_string()
                    }
                }
            };

            let target = match (dir, view_id) {
                (Some(d), None) => resolve_remove_dir_target(d)?,
                (None, Some(id)) => {
                    validate_identity_flag("--view-id", &id)?;
                    id
                }
                _ => bail!("specify exactly one of --dir or --view-id"),
            };

            match send_view_branch_daemon_request(
                &ws.state_dir,
                &target_branch,
                &DaemonRequest::RemoveView { target },
            )? {
                DaemonResponse::ViewRemoved {
                    view_id,
                    mountpoint,
                } => {
                    if json_out {
                        let payload = json!({
                            "view_id": view_id,
                            "mountpoint": mountpoint,
                            "removed": true,
                        });
                        println!("{}", serde_json::to_string_pretty(&payload)?);
                    } else {
                        localized!(
                            println,
                            "removed view '{}' (mountpoint={})",
                            "已移除视图“{}”（挂载点={}）",
                            view_id,
                            mountpoint.display()
                        );
                    }
                    Ok(())
                }
                DaemonResponse::Error { message } => bail!("{message}"),
                other => bail!("unexpected daemon response: {other:?}"),
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn run_view(cmd: ViewCommand) -> Result<()> {
    let _ = cmd;
    bail!("per-session mount views (`epochfs view`) are only supported on Linux")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn send_view_daemon_request_reports_unmounted_workspace_clearly() {
        let dir =
            std::env::temp_dir().join(format!("epochfs_view_unmounted_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let err =
            send_view_branch_daemon_request(&dir, "main", &DaemonRequest::ListViews).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("not currently mounted"), "{msg}");
        assert!(msg.contains("epochfs mount"), "{msg}");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_remove_dir_target_absolutizes_relative_unmounted_path() {
        let cwd = std::env::current_dir().unwrap();
        let rel = PathBuf::from(format!("./nonexistent_view_{}", std::process::id()));
        let resolved = resolve_remove_dir_target(rel.clone()).unwrap();
        assert!(Path::new(&resolved).is_absolute(), "{resolved}");
        assert_eq!(PathBuf::from(resolved), cwd.join(rel));
    }
}
