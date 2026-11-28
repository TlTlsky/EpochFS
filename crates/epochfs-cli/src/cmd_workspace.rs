use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::model::ContentHash;
use epochfs_core::wal_meta::{Journal, JournalOpenReport};
use epochfs_linux::mount::validate_lower_dir;
use serde_json::{Value, json};

pub fn default_ws_id(canon_lower: &Path) -> String {
    let hash = ContentHash::of(canon_lower.as_os_str().as_bytes());
    hash.to_hex()[..16].to_string()
}

pub fn default_state_dir(ws_id: &str) -> Result<PathBuf> {
    let base = match std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        Some(v) => PathBuf::from(v),
        None => {
            let home = std::env::var_os("HOME").context("HOME is not set")?;
            PathBuf::from(home).join(".local/state")
        }
    };
    Ok(base.join("epochfs/workspaces").join(ws_id))
}

pub fn validate_ws_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        bail!("invalid workspace name '{name}'");
    }
    Ok(())
}

pub fn load_workspace_json(state_dir: &Path) -> Result<Value> {
    let meta_path = state_dir.join("workspace.json");
    let raw = fs::read_to_string(&meta_path).with_context(|| {
        format!(
            "workspace metadata not found at '{}'; run `epochfs init` first",
            meta_path.display()
        )
    })?;
    serde_json::from_str(&raw)
        .with_context(|| format!("invalid workspace.json at '{}'", meta_path.display()))
}

pub fn verify_workspace_lower(meta: &Value, canon_lower: &Path) -> Result<String> {
    let stored_lower = meta
        .get("lower_dir")
        .and_then(Value::as_str)
        .context("workspace.json missing lower_dir")?;
    if Path::new(stored_lower) != canon_lower {
        bail!(
            "workspace lower_dir mismatch: expected '{}', found '{}' (re-run `epochfs init` with matching --state-dir)",
            canon_lower.display(),
            stored_lower
        );
    }
    meta.get("ws_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .context("workspace.json missing ws_id")
}

fn ensure_dir_0700(path: &Path) -> Result<()> {
    if let Ok(m) = fs::symlink_metadata(path) {
        if m.file_type().is_symlink() || !m.is_dir() {
            bail!("expected non-symlink directory: {}", path.display());
        }
    } else {
        DirBuilder::new().mode(0o700).create(path)?;
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn write_workspace_json(state_dir: &Path, ws_id: &str, canon_lower: &Path) -> Result<()> {
    let path = state_dir.join("workspace.json");
    let created_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64;
    let body = serde_json::to_vec_pretty(&json!({
        "format": 1,
        "ws_id": ws_id,
        "lower_dir": canon_lower.to_string_lossy(),
        "created_ns": created_ns,
    }))?;
    let tmp = state_dir.join(format!(".workspace.json.tmp.{}", std::process::id()));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(&body)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn run_init(lower: PathBuf, state_dir: Option<PathBuf>, name: Option<String>) -> Result<()> {
    if let Some(ref n) = name {
        validate_ws_name(n)?;
    }
    let canon_lower = validate_lower_dir(&lower)?;
    let ws_id = name.unwrap_or_else(|| default_ws_id(&canon_lower));
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => default_state_dir(&ws_id)?,
    };

    let meta_path = state_dir.join("workspace.json");
    let existing = if meta_path.exists() {
        let meta = load_workspace_json(&state_dir)?;
        let existing_id = verify_workspace_lower(&meta, &canon_lower)?;
        Some(existing_id)
    } else {
        None
    };

    let (_journal, report) = Journal::open(&state_dir)?;
    let _cas = CasStore::open(&state_dir, CasConfig::default())?;
    ensure_dir_0700(&state_dir.join("forks"))?;
    ensure_dir_0700(&state_dir.join("lost+found"))?;

    let final_ws_id = match existing {
        Some(id) => id,
        None => {
            write_workspace_json(&state_dir, &ws_id, &canon_lower)?;
            ws_id
        }
    };
    if report.replayed_txs > 0 || report.torn_tail_repaired {
        eprintln!(
            "epochfs init: replayed {} wal tx(s), torn_tail_repaired={}",
            report.replayed_txs, report.torn_tail_repaired
        );
    }
    println!("ws_id: {final_ws_id}\nstate_dir: {}", state_dir.display());
    Ok(())
}

fn find_mounts_for_ws(ws_id: &str) -> Result<Vec<String>> {
    let expected_src = format!("epochfs:{ws_id}");
    let raw = fs::read_to_string("/proc/self/mountinfo")
        .context("failed to read /proc/self/mountinfo")?;
    let mut mounts = Vec::new();
    for line in raw.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let pre_fields: Vec<&str> = pre.split_whitespace().collect();
        let post_fields: Vec<&str> = post.split_whitespace().collect();
        if pre_fields.len() >= 5 && post_fields.len() >= 2 && post_fields[1] == expected_src {
            mounts.push(pre_fields[4].replace("\\040", " "));
        }
    }
    Ok(mounts)
}

pub fn run_status(
    lower: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    json_out: bool,
) -> Result<()> {
    let state_dir = match (lower, state_dir) {
        (Some(l), None) => {
            let canon = fs::canonicalize(&l)
                .with_context(|| format!("invalid lower dir '{}'", l.display()))?;
            default_state_dir(&default_ws_id(&canon))?
        }
        (None, Some(s)) => s,
        _ => bail!("specify exactly one of --lower or --state-dir"),
    };
    let meta = load_workspace_json(&state_dir)?;
    let ws_id = meta
        .get("ws_id")
        .and_then(Value::as_str)
        .context("workspace.json missing ws_id")?
        .to_string();
    let lower_dir = meta
        .get("lower_dir")
        .and_then(Value::as_str)
        .context("workspace.json missing lower_dir")?
        .to_string();

    let (journal, report): (Journal, JournalOpenReport) = Journal::open(&state_dir)?;
    let event_count = journal.db().event_count()?;
    let max_seq = journal.db().max_seq()?;
    let schema_version = journal.db().schema_version()?;
    let mounts = find_mounts_for_ws(&ws_id)?;

    if json_out {
        let payload = json!({
            "ws_id": ws_id,
            "lower_dir": lower_dir,
            "state_dir": state_dir.to_string_lossy(),
            "wal_frames": report.wal_frames,
            "wal_valid_len": report.wal_valid_len,
            "torn_tail_repaired": report.torn_tail_repaired,
            "incomplete_txs": report.incomplete_txs,
            "invalid_txs": report.invalid_txs,
            "event_count": event_count,
            "max_seq": max_seq,
            "schema_version": schema_version,
            "mounts": mounts,
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        println!(
            "ws_id: {ws_id}\nlower: {lower_dir}\nstate_dir: {}\nschema_version: {schema_version}\nwal_frames: {} (valid_len={}, torn={}, incomplete={}, invalid={})\nevents: {event_count} (max_seq={:?})\nmounts: {}",
            state_dir.display(),
            report.wal_frames,
            report.wal_valid_len,
            report.torn_tail_repaired,
            report.incomplete_txs.len(),
            report.invalid_txs.len(),
            max_seq,
            if mounts.is_empty() {
                "(none)".to_string()
            } else {
                mounts.join(", ")
            }
        );
    }
    Ok(())
}
