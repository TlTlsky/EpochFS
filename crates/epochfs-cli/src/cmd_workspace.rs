use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::ensure_private_dir;
use epochfs_core::model::{BranchId, ContentHash};
use epochfs_core::wal_meta::{Journal, JournalStatus};
use epochfs_linux::mount::{validate_lower_dir, validate_state_dir_placement};
use serde_json::{Value, json};

pub fn default_ws_id(canon_lower: &Path) -> String {
    let hash = ContentHash::of(canon_lower.as_os_str().as_bytes());
    hash.to_hex()[..16].to_string()
}

fn state_base_dir() -> Result<PathBuf> {
    let base = match std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        Some(v) => PathBuf::from(v),
        None => {
            let home = std::env::var_os("HOME").context("HOME is not set")?;
            PathBuf::from(home).join(".local/state")
        }
    };
    Ok(base)
}

pub fn default_state_dir(ws_id: &str) -> Result<PathBuf> {
    Ok(state_base_dir()?.join("epochfs/workspaces").join(ws_id))
}

pub fn discover_state_dir(canon_lower: &Path) -> Result<PathBuf> {
    let default_dir = default_state_dir(&default_ws_id(canon_lower))?;
    if default_dir.join("workspace.json").is_file() {
        return Ok(default_dir);
    }
    let workspaces_root = state_base_dir()?.join("epochfs/workspaces");
    discover_state_dir_in(&workspaces_root, canon_lower)
}

fn discover_state_dir_in(workspaces_root: &Path, canon_lower: &Path) -> Result<PathBuf> {
    let mut matches = Vec::new();
    if workspaces_root.is_dir() {
        for entry in fs::read_dir(workspaces_root)? {
            let entry = entry?;
            let candidate = entry.path();
            let meta_path = candidate.join("workspace.json");
            if !meta_path.is_file() {
                continue;
            }
            let Ok(raw) = fs::read_to_string(&meta_path) else {
                continue;
            };
            let Ok(meta) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            let Some(stored) = meta.get("lower_dir").and_then(Value::as_str) else {
                continue;
            };
            let stored_path = Path::new(stored);
            if stored_path == canon_lower
                || fs::canonicalize(stored_path).is_ok_and(|p| p == canon_lower)
            {
                matches.push(candidate);
            }
        }
    }
    matches.sort();
    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("one match")),
        0 => bail!(
            "no workspace found for '{}'; run `epochfs init --lower {}` or pass --state-dir",
            canon_lower.display(),
            canon_lower.display()
        ),
        _ => {
            let dirs: Vec<String> = matches.iter().map(|p| p.display().to_string()).collect();
            bail!(
                "multiple workspaces found for '{}': {}; specify --state-dir",
                canon_lower.display(),
                dirs.join(", ")
            )
        }
    }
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
    let state_dir = validate_state_dir_placement(&state_dir, &canon_lower, None)?;

    let meta_path = state_dir.join("workspace.json");
    let existing = if meta_path.exists() {
        let meta = load_workspace_json(&state_dir)?;
        let existing_id = verify_workspace_lower(&meta, &canon_lower)?;
        Some(existing_id)
    } else {
        None
    };

    let (mut journal, report) = Journal::open(&state_dir)?;
    let cas = CasStore::open(&state_dir, CasConfig::default())?;
    ensure_private_dir(&state_dir.join("staging"), 0o700)?;
    ensure_private_dir(&state_dir.join("forks"), 0o700)?;
    ensure_private_dir(&state_dir.join("lost+found"), 0o700)?;
    let router = PathRouter::load(&canon_lower)?;
    let seeded =
        journal.ensure_baseline_seeded(&canon_lower, &cas, &router, &BranchId::new("main"))?;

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
    println!(
        "ws_id: {final_ws_id}\nstate_dir: {}\nseeded_entries: {seeded}",
        state_dir.display()
    );
    Ok(())
}

pub fn resolve_workspace(
    lower: Option<PathBuf>,
    state_dir: Option<PathBuf>,
) -> Result<(PathBuf, Value)> {
    let state_dir = match (lower, state_dir) {
        (Some(l), None) => {
            let canon = fs::canonicalize(&l)
                .with_context(|| format!("invalid lower dir '{}'", l.display()))?;
            discover_state_dir(&canon)?
        }
        (None, Some(s)) => s,
        _ => bail!("specify exactly one of --lower or --state-dir"),
    };
    let meta = load_workspace_json(&state_dir)?;
    Ok((state_dir, meta))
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
    let (state_dir, meta) = resolve_workspace(lower, state_dir)?;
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

    let status: JournalStatus = Journal::inspect(&state_dir)?;
    let mounts = find_mounts_for_ws(&ws_id)?;

    if json_out {
        let payload = json!({
            "ws_id": ws_id,
            "lower_dir": lower_dir,
            "state_dir": state_dir.to_string_lossy(),
            "wal_frames": status.wal_frames,
            "wal_valid_len": status.wal_valid_len,
            "wal_file_len": status.wal_file_len,
            "tail": status.tail,
            "committed_txs": status.committed_txs,
            "incomplete_txs": status.incomplete_txs,
            "invalid_txs": status.invalid_txs,
            "unmaterialized_txs": status.unmaterialized_txs,
            "event_count": status.event_count,
            "max_seq": status.max_seq,
            "schema_version": status.schema_version,
            "locked": status.locked,
            "mounts": mounts,
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else {
        println!(
            "ws_id: {ws_id}\nlower: {lower_dir}\nstate_dir: {}\nlocked: {}\nschema_version: {}\nwal_frames: {} (valid_len={}, file_len={}, tail={})\ntxs: committed={}, unmaterialized={}, incomplete={}, invalid={}\nevents: {} (max_seq={:?})\nmounts: {}",
            state_dir.display(),
            status.locked,
            status.schema_version.as_deref().unwrap_or("(none)"),
            status.wal_frames,
            status.wal_valid_len,
            status.wal_file_len,
            status.tail,
            status.committed_txs,
            status.unmaterialized_txs,
            status.incomplete_txs.len(),
            status.invalid_txs.len(),
            status.event_count,
            status.max_seq,
            if mounts.is_empty() {
                "(none)".to_string()
            } else {
                mounts.join(", ")
            }
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("epochfs_cli_{name}_{}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_meta(ws_dir: &Path, ws_id: &str, lower: &Path) {
        fs::create_dir_all(ws_dir).unwrap();
        write_workspace_json(ws_dir, ws_id, lower).unwrap();
    }

    #[test]
    fn discover_state_dir_in_handles_zero_one_and_many() {
        let dir = TestDir::new("discover");
        let ws_root = dir.0.join("workspaces");
        let lower = dir.0.join("lower");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        let err_none = discover_state_dir_in(&ws_root, &canon_lower).unwrap_err();
        assert!(err_none.to_string().contains("epochfs init"));

        let first = ws_root.join("named-a");
        write_meta(&first, "named-a", &canon_lower);
        assert_eq!(
            discover_state_dir_in(&ws_root, &canon_lower).unwrap(),
            first
        );

        let second = ws_root.join("named-b");
        write_meta(&second, "named-b", &canon_lower);
        let err_many = discover_state_dir_in(&ws_root, &canon_lower).unwrap_err();
        let msg = err_many.to_string();
        assert!(msg.contains("named-a") && msg.contains("named-b"));
    }
}
