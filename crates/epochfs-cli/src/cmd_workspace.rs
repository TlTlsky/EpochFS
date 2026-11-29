use std::collections::BTreeMap;
use std::fs;
#[cfg(any(target_os = "linux", test))]
use std::fs::OpenOptions;
#[cfg(any(target_os = "linux", test))]
use std::io::Write;
use std::path::{Path, PathBuf};
#[cfg(any(target_os = "linux", test))]
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(any(target_os = "linux", test))]
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::Args;
#[cfg(any(target_os = "linux", test))]
use epochfs_core::ensure_private_dir;
use epochfs_core::model::{ContentHash, TrustLevel};
#[cfg(any(target_os = "linux", test))]
use epochfs_core::runtime::parse_epochfs_mountinfo;
use epochfs_core::wal_meta::{Journal, JournalStatus};
use serde_json::{Value, json};

#[cfg(any(target_os = "linux", test))]
use epochfs_core::cas::{CasConfig, CasStore};
#[cfg(any(target_os = "linux", test))]
use epochfs_core::coalesce::PathRouter;
#[cfg(any(target_os = "linux", test))]
use epochfs_core::model::BranchId;

#[cfg(not(target_os = "linux"))]
use epochfs_core::runtime::ActiveViewInfo;
#[cfg(target_os = "linux")]
use epochfs_linux::mount::{
    ActiveViewInfo, query_daemon_views, validate_lower_dir, validate_state_dir_placement,
};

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

#[cfg(any(target_os = "linux", test))]
static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

pub const SHARED_MOUNT_PID_NOTE: &str = "Per-session isolated mount views (`epochfs view create`) provide kernel VFS entry-level L3 session isolation (MountView). On a single shared mountpoint, multiple sessions sharing one daemon PID (e.g. Antigravity `language_server`) are honestly attributed to process/tool level (`agent:antigravity`, L2 ProcLineage) without fabricating per-session IDs.";

/// Entry stored in `<state_base_dir>/epochfs/registry.json` for reverse workspace discovery (§5.10.2).
#[derive(Debug, Clone, PartialEq, Eq)]
struct RegistryEntry {
    ws_id: String,
    lower_dir: String,
    state_dir: String,
    aliases: Vec<String>,
}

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
    #[cfg(unix)]
    let bytes = {
        use std::os::unix::ffi::OsStrExt;
        canon_lower.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let bytes = canon_lower.as_os_str().as_encoded_bytes();
    let hash = ContentHash::of(bytes);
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

fn epochfs_state_root() -> Result<PathBuf> {
    Ok(state_base_dir()?.join("epochfs"))
}

fn canonicalize_existing_or_self(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn candidate_matches_lower(candidate: &Path, canon_lower: &Path) -> bool {
    let meta_path = candidate.join("workspace.json");
    if !meta_path.is_file() {
        return false;
    }
    let Ok(raw) = fs::read_to_string(&meta_path) else {
        return false;
    };
    let Ok(meta) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    let Some(stored) = meta.get("lower_dir").and_then(Value::as_str) else {
        return false;
    };
    let stored_path = Path::new(stored);
    stored_path == canon_lower || fs::canonicalize(stored_path).is_ok_and(|p| p == canon_lower)
}

fn read_workspace_ws_id(state_dir: &Path) -> Option<String> {
    let meta_path = state_dir.join("workspace.json");
    if !meta_path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(&meta_path).ok()?;
    let meta: Value = serde_json::from_str(&raw).ok()?;
    meta.get("ws_id")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn parse_registry_entries(val: &Value) -> Vec<RegistryEntry> {
    let items = if let Some(arr) = val.as_array() {
        arr
    } else if let Some(arr) = val.get("workspaces").and_then(Value::as_array) {
        arr
    } else {
        return Vec::new();
    };

    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(ws_id) = item.get("ws_id").and_then(Value::as_str) else {
            continue;
        };
        let Some(lower_dir) = item.get("lower_dir").and_then(Value::as_str) else {
            continue;
        };
        let Some(state_dir) = item.get("state_dir").and_then(Value::as_str) else {
            continue;
        };
        if ws_id.is_empty() || lower_dir.is_empty() || state_dir.is_empty() {
            continue;
        }
        let aliases = item
            .get("aliases")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .filter(|s| validate_ws_name(s).is_ok())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        out.push(RegistryEntry {
            ws_id: ws_id.to_string(),
            lower_dir: lower_dir.to_string(),
            state_dir: state_dir.to_string(),
            aliases,
        });
    }
    out
}

fn load_registry_entries_in(epochfs_root: &Path) -> Vec<RegistryEntry> {
    let reg_path = epochfs_root.join("registry.json");
    let Ok(meta) = fs::symlink_metadata(&reg_path) else {
        return Vec::new();
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Vec::new();
    }
    let Ok(raw) = fs::read_to_string(&reg_path) else {
        return Vec::new();
    };
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return Vec::new();
    };
    parse_registry_entries(&val)
}

#[cfg(any(target_os = "linux", test))]
fn upsert_workspace_registry_in(
    epochfs_root: &Path,
    ws_id: &str,
    canon_lower: &Path,
    state_dir: &Path,
    extra_aliases: &[String],
) -> Result<()> {
    ensure_private_dir(epochfs_root, 0o700)?;
    let canon_state = canonicalize_existing_or_self(state_dir);
    let canon_lower = canonicalize_existing_or_self(canon_lower);

    let existing_entries = load_registry_entries_in(epochfs_root);
    let mut kept: Vec<RegistryEntry> = Vec::with_capacity(existing_entries.len() + 1);
    let mut seen_states: BTreeMap<PathBuf, usize> = BTreeMap::new();
    let mut merged_aliases: Vec<String> = Vec::new();
    let mut target_slot: Option<usize> = None;

    for entry in existing_entries {
        let entry_state_path = Path::new(&entry.state_dir);
        let entry_canon = canonicalize_existing_or_self(entry_state_path);
        if entry_canon == canon_state {
            if entry.ws_id == ws_id {
                for alias in entry.aliases {
                    if validate_ws_name(&alias).is_ok() && !merged_aliases.contains(&alias) {
                        merged_aliases.push(alias);
                    }
                }
            }
            if target_slot.is_none() {
                let idx = kept.len();
                kept.push(RegistryEntry {
                    ws_id: String::new(),
                    lower_dir: String::new(),
                    state_dir: String::new(),
                    aliases: Vec::new(),
                });
                target_slot = Some(idx);
            }
            continue;
        }
        if !entry_state_path.join("workspace.json").is_file() {
            continue;
        }
        if seen_states.contains_key(&entry_canon) {
            continue;
        }
        seen_states.insert(entry_canon, kept.len());
        kept.push(entry);
    }

    for alias in extra_aliases {
        if validate_ws_name(alias).is_ok() && !merged_aliases.contains(alias) {
            merged_aliases.push(alias.clone());
        }
    }

    let updated = RegistryEntry {
        ws_id: ws_id.to_string(),
        lower_dir: canon_lower.to_string_lossy().into_owned(),
        state_dir: canon_state.to_string_lossy().into_owned(),
        aliases: merged_aliases,
    };
    match target_slot {
        Some(idx) => kept[idx] = updated,
        None => kept.push(updated),
    }

    let payload = json!({
        "format": 1,
        "workspaces": kept
            .iter()
            .map(|e| json!({
                "ws_id": e.ws_id,
                "lower_dir": e.lower_dir,
                "state_dir": e.state_dir,
                "aliases": e.aliases,
            }))
            .collect::<Vec<Value>>(),
    });

    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .saturating_add(u128::from(TMP_COUNTER.fetch_add(1, Ordering::Relaxed)));
    let tmp = epochfs_root.join(format!(".registry.json.tmp.{}.{ns}", std::process::id()));
    write_atomic_json_to_tmp(epochfs_root, "registry.json", &tmp, &payload)
}

/// Idempotently registers or updates `(ws_id, canon_lower, state_dir, extra_aliases)` in
/// `<state_base_dir>/epochfs/registry.json`.
#[cfg(target_os = "linux")]
pub fn register_workspace(
    ws_id: &str,
    canon_lower: &Path,
    state_dir: &Path,
    extra_aliases: &[String],
) -> Result<()> {
    let root = epochfs_state_root()?;
    upsert_workspace_registry_in(&root, ws_id, canon_lower, state_dir, extra_aliases)
}

pub fn discover_state_dir(canon_lower: &Path) -> Result<PathBuf> {
    discover_state_dir_at(&epochfs_state_root()?, canon_lower)
}

fn discover_state_dir_at(epochfs_root: &Path, canon_lower: &Path) -> Result<PathBuf> {
    let workspaces_root = epochfs_root.join("workspaces");
    let mut deduped: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
    let mut consider = |candidate: PathBuf| {
        if candidate_matches_lower(&candidate, canon_lower) {
            let canon_key = canonicalize_existing_or_self(&candidate);
            deduped.entry(canon_key).or_insert(candidate);
        }
    };

    consider(workspaces_root.join(default_ws_id(canon_lower)));

    if workspaces_root.is_dir() {
        for entry in fs::read_dir(&workspaces_root)? {
            let entry = entry?;
            consider(entry.path());
        }
    }

    for rec in load_registry_entries_in(epochfs_root) {
        let rec_lower = Path::new(&rec.lower_dir);
        if rec_lower == canon_lower || fs::canonicalize(rec_lower).is_ok_and(|p| p == canon_lower) {
            consider(PathBuf::from(rec.state_dir));
        }
    }

    let mut matches: Vec<PathBuf> = deduped.into_values().collect();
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

pub fn resolve_state_dir_by_ws_id(ws_id_or_alias: &str) -> Result<PathBuf> {
    resolve_state_dir_by_ws_id_at(&epochfs_state_root()?, ws_id_or_alias, false)
}

fn resolve_state_dir_by_ws_id_at(
    epochfs_root: &Path,
    ws_id_or_alias: &str,
    require_exact_ws_id: bool,
) -> Result<PathBuf> {
    validate_ws_name(ws_id_or_alias)?;
    let workspaces_root = epochfs_root.join("workspaces");
    let direct = workspaces_root.join(ws_id_or_alias);
    if let Some(stored_ws_id) = read_workspace_ws_id(&direct)
        && (!require_exact_ws_id || stored_ws_id == ws_id_or_alias)
    {
        return Ok(direct);
    }

    let mut ws_id_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
    let mut consider_ws_id = |candidate: PathBuf| {
        if read_workspace_ws_id(&candidate).as_deref() == Some(ws_id_or_alias) {
            let canon_key = canonicalize_existing_or_self(&candidate);
            ws_id_matches.entry(canon_key).or_insert(candidate);
        }
    };

    if workspaces_root.is_dir() {
        for entry in fs::read_dir(&workspaces_root)? {
            let entry = entry?;
            let candidate = entry.path();
            if candidate != direct {
                consider_ws_id(candidate);
            }
        }
    }

    let registry_entries = load_registry_entries_in(epochfs_root);
    for rec in &registry_entries {
        if rec.ws_id == ws_id_or_alias {
            consider_ws_id(PathBuf::from(&rec.state_dir));
        }
    }

    if !ws_id_matches.is_empty() {
        let mut matches: Vec<PathBuf> = ws_id_matches.into_values().collect();
        matches.sort();
        return match matches.len() {
            1 => Ok(matches.into_iter().next().expect("one match")),
            _ => {
                let dirs: Vec<String> = matches.iter().map(|p| p.display().to_string()).collect();
                bail!(
                    "multiple state directories found for workspace '{ws_id_or_alias}': {}; specify --state-dir",
                    dirs.join(", ")
                )
            }
        };
    }

    if !require_exact_ws_id {
        let mut alias_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
        for rec in &registry_entries {
            if rec.aliases.iter().any(|a| a == ws_id_or_alias) {
                let candidate = PathBuf::from(&rec.state_dir);
                if let Some(stored_ws_id) = read_workspace_ws_id(&candidate)
                    && stored_ws_id == rec.ws_id
                {
                    let canon_key = canonicalize_existing_or_self(&candidate);
                    alias_matches.entry(canon_key).or_insert(candidate);
                }
            }
        }
        if !alias_matches.is_empty() {
            let mut matches: Vec<PathBuf> = alias_matches.into_values().collect();
            matches.sort();
            return match matches.len() {
                1 => Ok(matches.into_iter().next().expect("one match")),
                _ => {
                    let dirs: Vec<String> =
                        matches.iter().map(|p| p.display().to_string()).collect();
                    bail!(
                        "multiple state directories found for workspace '{ws_id_or_alias}': {}; specify --state-dir",
                        dirs.join(", ")
                    )
                }
            };
        }
    }

    bail!(
        "workspace '{}' not found at '{}'; run `epochfs init --name {ws_id_or_alias} --lower <PATH>` or pass --state-dir",
        ws_id_or_alias,
        direct.display()
    )
}

#[cfg(any(target_os = "linux", test))]
fn parse_ws_id_from_mountinfo(mountinfo: &str, canon_mnt: &Path) -> Option<String> {
    parse_epochfs_mountinfo(mountinfo, None)
        .into_iter()
        .rev()
        .find(|(_, mnt)| Path::new(mnt) == canon_mnt)
        .map(|(ws_id, _)| ws_id)
}

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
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
    resolve_state_dir_by_ws_id_at(&epochfs_state_root()?, &ws_id, true)
}

#[cfg(not(target_os = "linux"))]
fn resolve_state_dir_by_mount(mnt: &Path) -> Result<PathBuf> {
    let _ = mnt;
    bail!("locating workspace by active mount (`--mount`) is only supported on Linux")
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

#[cfg(any(target_os = "linux", test))]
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

#[cfg(any(target_os = "linux", test))]
fn sync_dir_nofollow(dir: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let f = OpenOptions::new()
            .read(true)
            .custom_flags(O_NOFOLLOW_FLAG | O_CLOEXEC_FLAG)
            .open(dir)
            .with_context(|| format!("failed to open dir '{}' for fsync", dir.display()))?;
        f.sync_all()
            .with_context(|| format!("failed to fsync dir '{}'", dir.display()))?;
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let f = OpenOptions::new()
            .read(true)
            .open(dir)
            .with_context(|| format!("failed to open dir '{}' for fsync", dir.display()))?;
        f.sync_all()
            .with_context(|| format!("failed to fsync dir '{}'", dir.display()))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(any(target_os = "linux", test))]
fn write_atomic_json_to_tmp(
    parent_dir: &Path,
    dest_name: &str,
    tmp_path: &Path,
    payload: &Value,
) -> Result<()> {
    let path = parent_dir.join(dest_name);
    if let Ok(meta) = fs::symlink_metadata(&path)
        && (meta.file_type().is_symlink() || meta.is_dir())
    {
        bail!(
            "refusing to overwrite symlink or directory at '{}'",
            path.display()
        );
    }

    let body = serde_json::to_vec_pretty(payload)?;

    let res = (|| -> Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.custom_flags(O_NOFOLLOW_FLAG | O_CLOEXEC_FLAG);
        }
        let mut f = opts
            .open(tmp_path)
            .with_context(|| format!("failed to create '{}'", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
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
        sync_dir_nofollow(parent_dir)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(tmp_path);
    }
    res
}

#[cfg(any(target_os = "linux", test))]
fn write_workspace_json_to_tmp(
    state_dir: &Path,
    tmp_path: &Path,
    ws_id: &str,
    canon_lower: &Path,
) -> Result<()> {
    let created_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as i64;
    let payload = json!({
        "format": 1,
        "ws_id": ws_id,
        "lower_dir": canon_lower.to_string_lossy(),
        "created_ns": created_ns,
    });
    write_atomic_json_to_tmp(state_dir, "workspace.json", tmp_path, &payload)
}

#[cfg(any(target_os = "linux", test))]
fn write_workspace_json(state_dir: &Path, ws_id: &str, canon_lower: &Path) -> Result<()> {
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = state_dir.join(format!(".workspace.json.tmp.{}.{seq}", std::process::id()));
    write_workspace_json_to_tmp(state_dir, &tmp, ws_id, canon_lower)
}

#[cfg(any(target_os = "linux", test))]
fn init_workspace_in(
    epochfs_root: &Path,
    canon_lower: &Path,
    state_dir: &Path,
    explicit_state_dir: bool,
    name: Option<String>,
) -> Result<(String, usize)> {
    let name_was_none = name.is_none();
    let ws_id = name.unwrap_or_else(|| default_ws_id(canon_lower));

    let meta_path = state_dir.join("workspace.json");
    let existing = if meta_path.exists() {
        let meta = load_workspace_json(state_dir)?;
        let existing_id = verify_workspace_lower(&meta, canon_lower)?;
        Some(existing_id)
    } else {
        None
    };

    let (mut journal, report) = Journal::open(state_dir)?;
    let cas = CasStore::open(state_dir, CasConfig::default())?;
    ensure_private_dir(&state_dir.join("staging"), 0o700)?;
    ensure_private_dir(&state_dir.join("forks"), 0o700)?;
    ensure_private_dir(&state_dir.join("lost+found"), 0o700)?;
    let router = PathRouter::load(canon_lower)?;
    let seeded =
        journal.ensure_baseline_seeded(canon_lower, &cas, &router, &BranchId::new("main"))?;

    let final_ws_id = match existing {
        Some(id) => id,
        None => {
            write_workspace_json(state_dir, &ws_id, canon_lower)?;
            ws_id
        }
    };

    let mut aliases = Vec::new();
    if explicit_state_dir
        && name_was_none
        && let Some(leaf) = state_dir.file_name().and_then(|s| s.to_str())
        && validate_ws_name(leaf).is_ok()
    {
        aliases.push(leaf.to_string());
    }
    upsert_workspace_registry_in(epochfs_root, &final_ws_id, canon_lower, state_dir, &aliases)?;

    if report.replayed_txs > 0 || report.torn_tail_repaired {
        eprintln!(
            "epochfs init: replayed {} wal tx(s), torn_tail_repaired={}",
            report.replayed_txs, report.torn_tail_repaired
        );
    }
    Ok((final_ws_id, seeded))
}

#[cfg(target_os = "linux")]
pub fn run_init(lower: PathBuf, state_dir: Option<PathBuf>, name: Option<String>) -> Result<()> {
    if let Some(ref n) = name {
        validate_ws_name(n)?;
    }
    let canon_lower = validate_lower_dir(&lower)?;
    let explicit_state_dir = state_dir.is_some();
    let epochfs_root = epochfs_state_root()?;
    let target_ws_id = name.clone().unwrap_or_else(|| default_ws_id(&canon_lower));
    let state_dir = match state_dir {
        Some(dir) => dir,
        None => epochfs_root.join("workspaces").join(&target_ws_id),
    };
    let state_dir = validate_state_dir_placement(&state_dir, &canon_lower, None)?;
    let (final_ws_id, seeded) = init_workspace_in(
        &epochfs_root,
        &canon_lower,
        &state_dir,
        explicit_state_dir,
        name,
    )?;
    println!(
        "ws_id: {final_ws_id}\nstate_dir: {}\nseeded_entries: {seeded}",
        state_dir.display()
    );
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn run_init(lower: PathBuf, state_dir: Option<PathBuf>, name: Option<String>) -> Result<()> {
    let _ = (lower, state_dir, name);
    bail!("workspace initialization (`epochfs init`) is only supported on Linux")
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

#[cfg(any(target_os = "linux", test))]
fn find_mounts_for_ws_in(mountinfo: &str, ws_id: &str) -> Vec<String> {
    parse_epochfs_mountinfo(mountinfo, Some(ws_id))
        .into_iter()
        .map(|(_, mnt)| mnt)
        .collect()
}

#[cfg(target_os = "linux")]
fn find_mounts_for_ws(ws_id: &str) -> Result<Vec<String>> {
    let raw = fs::read_to_string("/proc/self/mountinfo")
        .context("failed to read /proc/self/mountinfo")?;
    Ok(find_mounts_for_ws_in(&raw, ws_id))
}

#[cfg(not(target_os = "linux"))]
fn find_mounts_for_ws(ws_id: &str) -> Result<Vec<String>> {
    let _ = ws_id;
    Ok(Vec::new())
}

#[cfg(target_os = "linux")]
fn query_active_views(state_dir: &Path) -> Vec<ActiveViewInfo> {
    query_daemon_views(state_dir).unwrap_or_default()
}

#[cfg(not(target_os = "linux"))]
fn query_active_views(state_dir: &Path) -> Vec<ActiveViewInfo> {
    let _ = state_dir;
    Vec::new()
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
    let active_views = query_active_views(&state_dir);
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
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};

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
    fn discover_state_dir_at_handles_zero_one_and_many() {
        let dir = TestDir::new("discover");
        let epochfs_root = dir.0.join("epochfs");
        let ws_root = epochfs_root.join("workspaces");
        let lower = dir.0.join("lower");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        let err_none = discover_state_dir_at(&epochfs_root, &canon_lower).unwrap_err();
        assert!(err_none.to_string().contains("epochfs init"));

        let first = ws_root.join("named-a");
        write_meta(&first, "named-a", &canon_lower);
        assert_eq!(
            discover_state_dir_at(&epochfs_root, &canon_lower).unwrap(),
            first
        );

        let second = ws_root.join("named-b");
        write_meta(&second, "named-b", &canon_lower);
        let err_many = discover_state_dir_at(&epochfs_root, &canon_lower).unwrap_err();
        let msg = err_many.to_string();
        assert!(msg.contains("named-a") && msg.contains("named-b"));
    }

    #[test]
    fn resolve_state_dir_by_ws_id_at_supports_direct_and_scanned_entries() {
        let dir = TestDir::new("ws_id_lookup");
        let epochfs_root = dir.0.join("epochfs");
        let ws_root = epochfs_root.join("workspaces");
        let lower_a = dir.0.join("lower_a");
        let lower_b = dir.0.join("lower_b");
        fs::create_dir_all(&ws_root).unwrap();
        fs::create_dir_all(&lower_a).unwrap();
        fs::create_dir_all(&lower_b).unwrap();

        assert!(resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", false).is_err());
        assert!(resolve_state_dir_by_ws_id_at(&epochfs_root, "../escape", false).is_err());

        let direct = ws_root.join("demo");
        write_meta(&direct, "demo", &lower_a);
        assert_eq!(
            resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", false).unwrap(),
            direct
        );

        let custom_folder = ws_root.join("folder-x");
        write_meta(&custom_folder, "custom-ws", &lower_b);
        assert_eq!(
            resolve_state_dir_by_ws_id_at(&epochfs_root, "custom-ws", false).unwrap(),
            custom_folder
        );

        let dup_folder = ws_root.join("folder-y");
        write_meta(&dup_folder, "custom-ws", &lower_b);
        assert!(resolve_state_dir_by_ws_id_at(&epochfs_root, "custom-ws", false).is_err());
    }

    #[test]
    fn custom_state_dir_registry_resolves_by_lower_alias_and_ws_id_without_dup_conflict() {
        let dir = TestDir::new("registry_lookup");
        let epochfs_root = dir.0.join("state/epochfs");
        let lower_custom = dir.0.join("lower_custom");
        let lower_default = dir.0.join("lower_default");
        fs::create_dir_all(&lower_custom).unwrap();
        fs::create_dir_all(&lower_default).unwrap();
        fs::write(lower_custom.join("hello.txt"), b"custom").unwrap();
        fs::write(lower_default.join("hello.txt"), b"default").unwrap();
        let canon_lower_custom = fs::canonicalize(&lower_custom).unwrap();
        let canon_lower_default = fs::canonicalize(&lower_default).unwrap();

        // 1. Custom --state-dir outside workspaces/ (e.g. .../custom/demo) without --name.
        let custom_state = dir.0.join("custom/demo");
        let (custom_ws_id, _) = init_workspace_in(
            &epochfs_root,
            &canon_lower_custom,
            &custom_state,
            true,
            None,
        )
        .unwrap();
        let canon_custom_state = fs::canonicalize(&custom_state).unwrap();

        // Re-running init idempotently preserves alias and does not duplicate registry entries.
        let (reinit_ws_id, _) = init_workspace_in(
            &epochfs_root,
            &canon_lower_custom,
            &custom_state,
            true,
            None,
        )
        .unwrap();
        assert_eq!(custom_ws_id, reinit_ws_id);
        // Mount-style registry refresh (no extra_aliases) preserves existing "demo" alias.
        upsert_workspace_registry_in(
            &epochfs_root,
            &custom_ws_id,
            &canon_lower_custom,
            &canon_custom_state,
            &[],
        )
        .unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_at(&epochfs_root, &canon_lower_custom).unwrap())
                .unwrap(),
            canon_custom_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", false).unwrap())
                .unwrap(),
            canon_custom_state
        );
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_at(&epochfs_root, &custom_ws_id, false).unwrap()
            )
            .unwrap(),
            canon_custom_state
        );
        // --mount lookup requires exact ws_id match (matches real ws_id, rejects alias-only).
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_at(&epochfs_root, &custom_ws_id, true).unwrap()
            )
            .unwrap(),
            canon_custom_state
        );
        assert!(resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", true).is_err());

        // 2. Default state_dir under workspaces/<default_ws_id> also written to registry.json
        // must deduplicate cleanly and NOT trigger a multiple-workspaces error.
        let def_ws_id = default_ws_id(&canon_lower_default);
        let def_state = epochfs_root.join("workspaces").join(&def_ws_id);
        init_workspace_in(&epochfs_root, &canon_lower_default, &def_state, false, None).unwrap();
        let canon_def_state = fs::canonicalize(&def_state).unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_at(&epochfs_root, &canon_lower_default).unwrap())
                .unwrap(),
            canon_def_state
        );
        assert_eq!(
            fs::canonicalize(
                resolve_state_dir_by_ws_id_at(&epochfs_root, &def_ws_id, false).unwrap()
            )
            .unwrap(),
            canon_def_state
        );

        // 3. Explicit ws_id ("demo") takes priority over an alias ("demo") in registry.json.
        let lower_named = dir.0.join("lower_named");
        fs::create_dir_all(&lower_named).unwrap();
        let canon_lower_named = fs::canonicalize(&lower_named).unwrap();
        let explicit_named_state = dir.0.join("custom_named_dir");
        init_workspace_in(
            &epochfs_root,
            &canon_lower_named,
            &explicit_named_state,
            true,
            Some("demo".to_string()),
        )
        .unwrap();
        let canon_explicit_named = fs::canonicalize(&explicit_named_state).unwrap();
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", false).unwrap())
                .unwrap(),
            canon_explicit_named
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_at(&epochfs_root, "demo", true).unwrap())
                .unwrap(),
            canon_explicit_named
        );

        #[cfg(unix)]
        {
            let root_mode = fs::symlink_metadata(&epochfs_root)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let reg_mode = fs::symlink_metadata(epochfs_root.join("registry.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(root_mode, 0o700);
            assert_eq!(reg_mode, 0o600);
        }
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

    #[cfg(unix)]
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
