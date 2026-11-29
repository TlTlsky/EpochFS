use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::Args;
use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::PathRouter;
use epochfs_core::ensure_private_dir;
use epochfs_core::model::{BranchId, ContentHash, TrustLevel};
use epochfs_core::wal_meta::{Journal, JournalStatus};
use epochfs_linux::mount::{
    ActiveViewInfo, query_daemon_views, validate_lower_dir, validate_state_dir_placement,
};
use serde_json::{Value, json};

#[cfg(all(
    target_os = "linux",
    any(
        target_arch = "arm",
        target_arch = "aarch64",
        target_arch = "powerpc",
        target_arch = "powerpc64"
    )
))]
const O_NOFOLLOW_FLAG: i32 = 0o100000;

#[cfg(all(
    target_os = "linux",
    not(any(
        target_arch = "arm",
        target_arch = "aarch64",
        target_arch = "powerpc",
        target_arch = "powerpc64"
    ))
))]
const O_NOFOLLOW_FLAG: i32 = 0o400000;

#[cfg(target_os = "linux")]
const O_CLOEXEC_FLAG: i32 = 0o2000000;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

pub const SHARED_MOUNT_PID_NOTE: &str = "Per-session isolated mount views (`epochfs view create`) provide kernel VFS entry-level L3 session isolation (MountView). On a single shared mountpoint, multiple sessions sharing one daemon PID (e.g. Antigravity `language_server`) are honestly attributed to process/tool level (`agent:antigravity`, L2 ProcLineage) without fabricating per-session IDs.";

/// Unified four-way mutually exclusive workspace locator (§5.10).
#[derive(Debug, Clone, Default, Args)]
#[group(id = "workspace_locator", required = true, multiple = false)]
pub struct WorkspaceLocator {
    /// Locate workspace by backing lower directory
    #[arg(long)]
    pub lower: Option<PathBuf>,

    /// Locate workspace by explicit state directory
    #[arg(long)]
    pub state_dir: Option<PathBuf>,

    /// Locate workspace by workspace ID or name under $XDG_STATE_HOME/epochfs/workspaces/<ws>
    #[arg(long)]
    pub workspace: Option<String>,

    /// Locate workspace by active FUSE mountpoint
    #[arg(long)]
    pub mount: Option<PathBuf>,
}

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

fn resolve_state_dir_by_ws_id(ws_id: &str) -> Result<PathBuf> {
    validate_ws_name(ws_id)?;
    let workspaces_root = state_base_dir()?.join("epochfs/workspaces");
    resolve_state_dir_by_ws_id_in(&workspaces_root, ws_id)
}

fn resolve_state_dir_by_ws_id_in(workspaces_root: &Path, ws_id: &str) -> Result<PathBuf> {
    validate_ws_name(ws_id)?;
    let direct = workspaces_root.join(ws_id);
    if direct.join("workspace.json").is_file() {
        return Ok(direct);
    }

    let mut matches = Vec::new();
    if workspaces_root.is_dir() {
        for entry in fs::read_dir(workspaces_root)? {
            let entry = entry?;
            let candidate = entry.path();
            if candidate == direct {
                continue;
            }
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
            if meta.get("ws_id").and_then(Value::as_str) == Some(ws_id) {
                matches.push(candidate);
            }
        }
    }
    matches.sort();
    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("one match")),
        0 => bail!(
            "workspace '{}' not found at '{}'; run `epochfs init --name {ws_id} --lower <PATH>` or pass --state-dir",
            ws_id,
            direct.display()
        ),
        _ => {
            let dirs: Vec<String> = matches.iter().map(|p| p.display().to_string()).collect();
            bail!(
                "multiple state directories found for workspace '{ws_id}': {}; specify --state-dir",
                dirs.join(", ")
            )
        }
    }
}

fn unescape_mountinfo_bytes(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'3').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

fn unescape_mountinfo_path(raw: &str) -> PathBuf {
    PathBuf::from(OsString::from_vec(unescape_mountinfo_bytes(raw)))
}

fn unescape_mountinfo_str(raw: &str) -> String {
    String::from_utf8_lossy(&unescape_mountinfo_bytes(raw)).into_owned()
}

fn parse_ws_id_from_mountinfo(mountinfo: &str, canon_mnt: &Path) -> Option<String> {
    let mut matched_ws_id = None;
    for line in mountinfo.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let mut pre_fields = pre.split_whitespace();
        let Some(mnt_field) = pre_fields.nth(4) else {
            continue;
        };
        if unescape_mountinfo_path(mnt_field) != canon_mnt {
            continue;
        }
        let mut post_fields = post.split_whitespace();
        let _fstype = post_fields.next();
        let Some(src_field) = post_fields.next() else {
            continue;
        };
        let src = unescape_mountinfo_str(src_field);
        if let Some(ws_id) = src.strip_prefix("epochfs:")
            && !ws_id.is_empty()
        {
            matched_ws_id = Some(ws_id.to_string());
        }
    }
    matched_ws_id
}

fn normalize_mountpoint_arg(mnt: &Path) -> Result<PathBuf> {
    if let Ok(canon) = fs::canonicalize(mnt) {
        return Ok(canon);
    }
    let abs = if mnt.is_relative() {
        std::env::current_dir()
            .context("failed to determine current directory")?
            .join(mnt)
    } else {
        mnt.to_path_buf()
    };
    if let (Some(parent), Some(leaf)) = (abs.parent(), abs.file_name())
        && let Ok(canon_parent) = fs::canonicalize(parent)
    {
        return Ok(canon_parent.join(leaf));
    }
    bail!(
        "invalid mountpoint '{}': path does not exist",
        mnt.display()
    )
}

fn resolve_state_dir_by_mount(mnt: &Path) -> Result<PathBuf> {
    let canon_mnt = normalize_mountpoint_arg(mnt)?;
    let raw = fs::read_to_string("/proc/self/mountinfo")
        .context("failed to read /proc/self/mountinfo")?;
    let ws_id = parse_ws_id_from_mountinfo(&raw, &canon_mnt).with_context(|| {
        format!(
            "mountpoint '{}' is not an active EpochFS mount in /proc/self/mountinfo",
            canon_mnt.display()
        )
    })?;
    resolve_state_dir_by_ws_id(&ws_id)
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

fn sync_dir_nofollow(dir: &Path) -> Result<()> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW_FLAG | O_CLOEXEC_FLAG)
        .open(dir)
        .with_context(|| format!("failed to open state dir '{}' for fsync", dir.display()))?;
    f.sync_all()
        .with_context(|| format!("failed to fsync state dir '{}'", dir.display()))?;
    Ok(())
}

fn write_workspace_json_to_tmp(
    state_dir: &Path,
    tmp_path: &Path,
    ws_id: &str,
    canon_lower: &Path,
) -> Result<()> {
    let path = state_dir.join("workspace.json");
    if let Ok(meta) = fs::symlink_metadata(&path)
        && (meta.file_type().is_symlink() || meta.is_dir())
    {
        bail!(
            "refusing to overwrite symlink or directory at '{}'",
            path.display()
        );
    }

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

    let res = (|| -> Result<()> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(O_NOFOLLOW_FLAG | O_CLOEXEC_FLAG)
            .open(tmp_path)
            .with_context(|| format!("failed to create '{}'", tmp_path.display()))?;
        f.set_permissions(fs::Permissions::from_mode(0o600))?;
        f.write_all(&body)?;
        f.write_all(b"\n")?;
        f.sync_all()?;
        drop(f);

        if let Ok(meta) = fs::symlink_metadata(&path)
            && (meta.file_type().is_symlink() || meta.is_dir())
        {
            bail!(
                "refusing to overwrite symlink or directory at '{}'",
                path.display()
            );
        }

        fs::rename(tmp_path, &path)?;
        sync_dir_nofollow(state_dir)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(tmp_path);
    }
    res
}

fn write_workspace_json(state_dir: &Path, ws_id: &str, canon_lower: &Path) -> Result<()> {
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = state_dir.join(format!(".workspace.json.tmp.{}.{seq}", std::process::id()));
    write_workspace_json_to_tmp(state_dir, &tmp, ws_id, canon_lower)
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

pub fn resolve_workspace(locator: &WorkspaceLocator) -> Result<(PathBuf, Value)> {
    let state_dir = match (
        &locator.lower,
        &locator.state_dir,
        &locator.workspace,
        &locator.mount,
    ) {
        (Some(l), None, None, None) => {
            let canon = fs::canonicalize(l)
                .with_context(|| format!("invalid lower dir '{}'", l.display()))?;
            discover_state_dir(&canon)?
        }
        (None, Some(s), None, None) => s.clone(),
        (None, None, Some(ws), None) => resolve_state_dir_by_ws_id(ws)?,
        (None, None, None, Some(mnt)) => resolve_state_dir_by_mount(mnt)?,
        _ => bail!("specify exactly one of --lower, --state-dir, --workspace, or --mount"),
    };
    let meta = load_workspace_json(&state_dir)?;
    Ok((state_dir, meta))
}

fn find_mounts_for_ws_in(mountinfo: &str, ws_id: &str) -> Vec<String> {
    let expected_src = format!("epochfs:{ws_id}");
    let mut mounts = Vec::new();
    for line in mountinfo.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let pre_fields: Vec<&str> = pre.split_whitespace().collect();
        let post_fields: Vec<&str> = post.split_whitespace().collect();
        if pre_fields.len() >= 5
            && post_fields.len() >= 2
            && unescape_mountinfo_str(post_fields[1]) == expected_src
        {
            mounts.push(unescape_mountinfo_str(pre_fields[4]));
        }
    }
    mounts
}

fn find_mounts_for_ws(ws_id: &str) -> Result<Vec<String>> {
    let raw = fs::read_to_string("/proc/self/mountinfo")
        .context("failed to read /proc/self/mountinfo")?;
    Ok(find_mounts_for_ws_in(&raw, ws_id))
}

pub fn is_isolated_view(view: &ActiveViewInfo) -> bool {
    !view.is_primary || view.trust_level == TrustLevel::L3
}

pub fn view_mode_label(view: &ActiveViewInfo) -> &'static str {
    if is_isolated_view(view) {
        "isolated"
    } else {
        "shared"
    }
}

pub fn view_to_json(view: &ActiveViewInfo) -> Value {
    json!({
        "view_id": view.view_id,
        "is_primary": view.is_primary,
        "mode": view_mode_label(view),
        "actor_id": view.actor_id,
        "session_id": view.session_id,
        "trust_level": view.trust_level,
        "mountpoint": view.mountpoint,
    })
}

pub fn run_status(locator: WorkspaceLocator, json_out: bool) -> Result<()> {
    let (state_dir, meta) = resolve_workspace(&locator)?;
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
    let active_views = query_daemon_views(&state_dir).unwrap_or_default();
    let isolated_views_count = active_views.iter().filter(|v| is_isolated_view(v)).count();

    if json_out {
        let views_json: Vec<Value> = active_views.iter().map(view_to_json).collect();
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
            "views": views_json,
            "attribution_boundary": {
                "isolated_views_count": isolated_views_count,
                "shared_mount_pid_note": SHARED_MOUNT_PID_NOTE,
            },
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
        if active_views.is_empty() {
            println!("views: (none)");
        } else {
            println!(
                "views: {} (isolated={isolated_views_count})",
                active_views.len()
            );
            for v in &active_views {
                println!(
                    "  - {} [primary={}, mode={}] actor={} session={} trust={:?} mountpoint={}",
                    v.view_id,
                    v.is_primary,
                    view_mode_label(v),
                    v.actor_id,
                    v.session_id,
                    v.trust_level,
                    v.mountpoint.display()
                );
            }
        }
        println!(
            "attribution_boundary: isolated_views={isolated_views_count}; {SHARED_MOUNT_PID_NOTE}"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("epochfs_cli_{name}_{}_{seq}", std::process::id()));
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

    #[test]
    fn resolve_state_dir_by_ws_id_in_supports_direct_and_scanned_entries() {
        let dir = TestDir::new("ws_id_lookup");
        let ws_root = dir.0.join("workspaces");
        let lower_a = dir.0.join("lower_a");
        let lower_b = dir.0.join("lower_b");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower_a).unwrap();
        fs::create_dir_all(&lower_b).unwrap();

        assert!(resolve_state_dir_by_ws_id_in(&ws_root, "demo").is_err());
        assert!(resolve_state_dir_by_ws_id_in(&ws_root, "../escape").is_err());

        let direct = ws_root.join("demo");
        write_meta(&direct, "demo", &lower_a);
        assert_eq!(
            resolve_state_dir_by_ws_id_in(&ws_root, "demo").unwrap(),
            direct
        );

        let custom_folder = ws_root.join("folder-x");
        write_meta(&custom_folder, "custom-ws", &lower_b);
        assert_eq!(
            resolve_state_dir_by_ws_id_in(&ws_root, "custom-ws").unwrap(),
            custom_folder
        );

        let dup_folder = ws_root.join("folder-y");
        write_meta(&dup_folder, "custom-ws", &lower_b);
        assert!(resolve_state_dir_by_ws_id_in(&ws_root, "custom-ws").is_err());
    }

    #[test]
    fn parse_ws_id_from_mountinfo_matches_escaped_and_multi_view_mounts() {
        let mountinfo = "\
28 1 8:16 / / rw,relatime - ext4 /dev/sdb rw\n\
91 28 0:55 / /home/titi/ws rw,nosuid,nodev,relatime - fuse.epochfs epochfs:demo rw,user_id=1000,group_id=1000,default_permissions\n\
92 28 0:56 / /home/titi/ws\\040agy\\040a rw,nosuid,nodev,relatime - fuse.epochfs epochfs:demo rw,user_id=1000,group_id=1000,default_permissions\n\
93 28 0:57 / /tmp/other rw,nosuid,nodev - fuse.sshfs host:/dir rw\n";

        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/home/titi/ws")).as_deref(),
            Some("demo")
        );
        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/home/titi/ws agy a")).as_deref(),
            Some("demo")
        );
        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/tmp/other")),
            None
        );
        assert_eq!(
            parse_ws_id_from_mountinfo(mountinfo, Path::new("/nonexistent")),
            None
        );

        let mounts = find_mounts_for_ws_in(mountinfo, "demo");
        assert_eq!(mounts, vec!["/home/titi/ws", "/home/titi/ws agy a"]);
    }

    #[test]
    fn write_workspace_json_enforces_create_new_and_nofollow() {
        let dir = TestDir::new("ws_json_hardening");
        let state_dir = dir.0.join("state");
        let lower = dir.0.join("lower");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&lower).unwrap();

        write_workspace_json(&state_dir, "ws-secure", &lower).unwrap();
        let meta_path = state_dir.join("workspace.json");
        let perm = fs::symlink_metadata(&meta_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(perm, 0o600);

        // Pre-existing regular file at tmp_path must fail due to create_new(true).
        let victim = dir.0.join("victim.txt");
        fs::write(&victim, b"keep-me").unwrap();
        let collided_tmp = state_dir.join(".collided.tmp");
        fs::write(&collided_tmp, b"already-here").unwrap();
        assert!(
            write_workspace_json_to_tmp(&state_dir, &collided_tmp, "ws-secure", &lower).is_err()
        );

        // Symlink at tmp_path must fail due to create_new(true) + O_NOFOLLOW without touching victim.
        let symlink_tmp = state_dir.join(".symlink.tmp");
        symlink(&victim, &symlink_tmp).unwrap();
        assert!(
            write_workspace_json_to_tmp(&state_dir, &symlink_tmp, "ws-secure", &lower).is_err()
        );
        assert_eq!(fs::read(&victim).unwrap(), b"keep-me");

        // Symlink at destination workspace.json must also be refused.
        fs::remove_file(&meta_path).unwrap();
        symlink(&victim, &meta_path).unwrap();
        assert!(write_workspace_json(&state_dir, "ws-secure", &lower).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"keep-me");
    }
}
