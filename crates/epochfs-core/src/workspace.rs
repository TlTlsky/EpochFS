//! Platform-independent workspace metadata (`workspace.json`), state path conventions, and
//! `<state_base_dir>/registry.json` discovery shared across `epochfs-cli` and `epochfs-mcp` (§5.10).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::fsutil;
use crate::model::{ContentHash, EpochError, Result};
use crate::runtime::validate_ws_id;

const MAX_METADATA_FILE_BYTES: u64 = 4 * 1024 * 1024;
static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Entry stored in `<state_base_dir>/registry.json` for reverse workspace discovery (§5.10.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryEntry {
    pub ws_id: String,
    pub lower_dir: String,
    pub state_dir: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

/// Computes the deterministic 16-character lowercase hex workspace ID (`BLAKE3(canon_lower)[..16]`).
#[must_use]
pub fn default_ws_id(canon_lower: &Path) -> String {
    #[cfg(unix)]
    let bytes = {
        use std::os::unix::ffi::OsStrExt;
        canon_lower.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let lossy = canon_lower.to_string_lossy();
    #[cfg(not(unix))]
    let bytes = lossy.as_bytes();

    let hash = ContentHash::of(bytes);
    hash.to_hex()[..16].to_string()
}

/// Resolves the EpochFS state base directory (`<XDG_STATE_HOME>/epochfs` or `$HOME/.local/state/epochfs`).
pub fn state_base_dir() -> Result<PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(xdg).join("epochfs"));
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(home).join(".local/state/epochfs"));
    }
    #[cfg(windows)]
    if let Some(app_data) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(app_data).join("epochfs"));
    }
    Err(EpochError::Platform(
        "cannot determine state_base_dir: XDG_STATE_HOME and HOME are unset".to_string(),
    ))
}

/// Resolves `<base_dir>/workspaces/<ws_id>` after validating `ws_id`.
pub fn default_state_dir_in(base_dir: &Path, ws_id: &str) -> Result<PathBuf> {
    validate_ws_id(ws_id)?;
    Ok(base_dir.join("workspaces").join(ws_id))
}

/// Resolves `<state_base_dir>/workspaces/<ws_id>` after validating `ws_id`.
pub fn default_state_dir(ws_id: &str) -> Result<PathBuf> {
    default_state_dir_in(&state_base_dir()?, ws_id)
}

/// Validates a workspace name or alias (`1..=128` ASCII `[A-Za-z0-9._-]`, not `.` or `..`).
pub fn validate_ws_name(name: &str) -> Result<()> {
    validate_ws_id(name)
}

/// Derives implicit aliases for a workspace state directory.
///
/// When `--state-dir` was explicitly provided and `--name` was omitted, uses the leaf directory
/// name of `state_dir` if it passes [`validate_ws_id`]. Shared by both `init` and `mount`.
#[must_use]
pub fn derive_state_dir_aliases(
    state_dir: &Path,
    explicit_state_dir: bool,
    explicit_name: Option<&str>,
) -> Vec<String> {
    if explicit_state_dir
        && explicit_name.is_none()
        && let Some(leaf) = state_dir.file_name().and_then(|s| s.to_str())
        && validate_ws_id(leaf).is_ok()
    {
        vec![leaf.to_string()]
    } else {
        Vec::new()
    }
}

/// Verifies that an explicit `--name` passed during workspace re-initialization matches the
/// already-persisted `existing_ws_id` in `workspace.json`.
pub fn verify_reinit_ws_name(existing_ws_id: &str, requested_name: Option<&str>) -> Result<()> {
    validate_ws_id(existing_ws_id)?;
    if let Some(req_name) = requested_name {
        validate_ws_id(req_name)?;
        if req_name != existing_ws_id {
            return Err(EpochError::Conflict(format!(
                "workspace already initialized with ws_id '{existing_ws_id}'; cannot re-initialize with conflicting --name '{req_name}'"
            )));
        }
    }
    Ok(())
}

/// Resolves the target `ws_id` for `init` against `state_dir`, returning `(ws_id, already_initialized)`.
///
/// When `<state_dir>/workspace.json` already exists, verifies `lower_dir` matches `canon_lower`
/// and rejects conflicting explicit `requested_name` via [`verify_reinit_ws_name`].
pub fn resolve_init_ws_id(
    state_dir: &Path,
    canon_lower: &Path,
    requested_name: Option<&str>,
) -> Result<(String, bool)> {
    if let Some(req) = requested_name {
        validate_ws_id(req)?;
    }
    let meta_path = state_dir.join("workspace.json");
    match fs::symlink_metadata(&meta_path) {
        Ok(_) => {
            let meta = load_workspace_json(state_dir)?;
            let existing_id = verify_workspace_lower(&meta, canon_lower)?;
            verify_reinit_ws_name(&existing_id, requested_name)?;
            Ok((existing_id, true))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let ws_id = match requested_name {
                Some(n) => n.to_string(),
                None => default_ws_id(canon_lower),
            };
            validate_ws_id(&ws_id)?;
            Ok((ws_id, false))
        }
        Err(e) => Err(EpochError::Io(e)),
    }
}

/// Loads and parses `<state_dir>/workspace.json`, refusing symlinks and non-regular files.
pub fn load_workspace_json(state_dir: &Path) -> Result<Value> {
    let meta_path = state_dir.join("workspace.json");
    let meta = match fs::symlink_metadata(&meta_path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(EpochError::NotFound(format!(
                "workspace metadata not found at '{}'; run `epochfs init` first",
                meta_path.display()
            )));
        }
        Err(e) => return Err(EpochError::Io(e)),
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(EpochError::Storage(format!(
            "refusing non-regular file or symlink at '{}'",
            meta_path.display()
        )));
    }
    if meta.len() > MAX_METADATA_FILE_BYTES {
        return Err(EpochError::Storage(format!(
            "workspace.json exceeds size limit at '{}'",
            meta_path.display()
        )));
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let file = opts.open(&meta_path)?;
    let mut raw = String::new();
    file.take(MAX_METADATA_FILE_BYTES)
        .read_to_string(&mut raw)?;
    serde_json::from_str(&raw).map_err(|e| {
        EpochError::Storage(format!(
            "invalid workspace.json at '{}': {e}",
            meta_path.display()
        ))
    })
}

/// Verifies that `meta["lower_dir"]` matches `canon_lower` and returns the validated `ws_id`.
pub fn verify_workspace_lower(meta: &Value, canon_lower: &Path) -> Result<String> {
    let stored_lower = meta
        .get("lower_dir")
        .and_then(Value::as_str)
        .ok_or_else(|| EpochError::Storage("workspace.json missing lower_dir".to_string()))?;
    if Path::new(stored_lower) != canon_lower {
        return Err(EpochError::Conflict(format!(
            "workspace lower_dir mismatch: expected '{}', found '{}' (re-run `epochfs init` with matching --state-dir)",
            canon_lower.display(),
            stored_lower
        )));
    }
    let ws_id = meta
        .get("ws_id")
        .and_then(Value::as_str)
        .ok_or_else(|| EpochError::Storage("workspace.json missing ws_id".to_string()))?;
    validate_ws_id(ws_id)?;
    Ok(ws_id.to_string())
}

/// Atomically writes `<state_dir>/workspace.json` (`0700` dir, `0600` file, symlink-safe `.tmp` + `fsync` + `rename`).
pub fn write_workspace_json(state_dir: &Path, ws_id: &str, canon_lower: &Path) -> Result<()> {
    validate_ws_id(ws_id)?;
    fsutil::ensure_private_dir(state_dir, 0o700)?;
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = state_dir.join(format!(".workspace.json.tmp.{}.{seq}", std::process::id()));
    write_workspace_json_to_tmp(state_dir, &tmp, ws_id, canon_lower)
}

fn write_workspace_json_to_tmp(
    state_dir: &Path,
    tmp_path: &Path,
    ws_id: &str,
    canon_lower: &Path,
) -> Result<()> {
    validate_ws_id(ws_id)?;
    let created_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let payload = json!({
        "format": 1,
        "ws_id": ws_id,
        "lower_dir": canon_lower.to_string_lossy(),
        "created_ns": created_ns,
    });
    write_atomic_json_to_tmp(state_dir, "workspace.json", tmp_path, &payload)
}

fn write_atomic_json_to_tmp(
    parent_dir: &Path,
    dest_name: &str,
    tmp_path: &Path,
    payload: &Value,
) -> Result<()> {
    let dst_path = parent_dir.join(dest_name);
    if let Ok(meta) = fs::symlink_metadata(&dst_path)
        && (meta.file_type().is_symlink() || meta.is_dir())
    {
        return Err(EpochError::Storage(format!(
            "refusing to overwrite symlink or directory at '{}'",
            dst_path.display()
        )));
    }

    let mut body = serde_json::to_vec_pretty(payload)?;
    body.push(b'\n');

    let res = (|| -> Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        fsutil::open_nofollow(&mut opts);
        let mut file = opts.open(tmp_path)?;
        fsutil::set_file_mode(&file, 0o600)?;
        file.write_all(&body)?;
        file.sync_all()?;
        drop(file);

        if let Ok(meta) = fs::symlink_metadata(&dst_path)
            && (meta.file_type().is_symlink() || meta.is_dir())
        {
            return Err(EpochError::Storage(format!(
                "refusing to overwrite symlink or directory at '{}'",
                dst_path.display()
            )));
        }

        fs::rename(tmp_path, &dst_path)?;
        fsutil::fsync_dir(parent_dir)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(tmp_path);
    }
    res
}

/// Returns `true` iff `a` and `b` are equal or one is a path ancestor of the other.
#[must_use]
pub fn paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// Canonicalizes `path` even when one or more leaf components do not yet exist on disk,
/// canonicalizing the deepest existing ancestor via [`fs::symlink_metadata`] + [`fs::canonicalize`]
/// and appending normalized remaining segments.
pub fn canonicalize_maybe_missing(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(EpochError::InvalidArgument(
            "path must not be empty".to_string(),
        ));
    }
    let abs = if path.is_relative() {
        std::env::current_dir()
            .map_err(|e| EpochError::InvalidArgument(format!("cannot read current dir: {e}")))?
            .join(path)
    } else {
        path.to_path_buf()
    };

    let mut cur = abs.as_path();
    let mut suffix: Vec<OsString> = Vec::new();
    let canon_ancestor = loop {
        match fs::symlink_metadata(cur) {
            Ok(_) => {
                break fs::canonicalize(cur).map_err(|e| {
                    EpochError::InvalidArgument(format!("invalid path '{}': {e}", path.display()))
                })?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match cur.components().next_back() {
                    Some(Component::Normal(seg)) => suffix.push(seg.to_os_string()),
                    Some(Component::ParentDir) => suffix.push(OsString::from("..")),
                    Some(Component::CurDir) => {}
                    _ => {
                        return Err(EpochError::InvalidArgument(format!(
                            "invalid path '{}': no existing ancestor",
                            path.display()
                        )));
                    }
                }
                cur = cur.parent().ok_or_else(|| {
                    EpochError::InvalidArgument(format!(
                        "invalid path '{}': no existing ancestor",
                        path.display()
                    ))
                })?;
            }
            Err(e) => {
                return Err(EpochError::InvalidArgument(format!(
                    "invalid path '{}': {e}",
                    path.display()
                )));
            }
        }
    };

    let mut out = canon_ancestor;
    for comp in suffix.iter().rev() {
        if comp == ".." {
            out.pop();
            if fs::symlink_metadata(&out).is_ok()
                && let Ok(c) = fs::canonicalize(&out)
            {
                out = c;
            }
        } else if comp != "." {
            out.push(comp);
        }
    }
    Ok(out)
}

fn canonicalize_existing_or_self(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn candidate_matches_lower(candidate: &Path, canon_lower: &Path) -> bool {
    let Ok(meta) = load_workspace_json(candidate) else {
        return false;
    };
    let Some(stored) = meta.get("lower_dir").and_then(Value::as_str) else {
        return false;
    };
    let stored_path = Path::new(stored);
    stored_path == canon_lower || fs::canonicalize(stored_path).is_ok_and(|p| p == canon_lower)
}

fn read_workspace_ws_id(state_dir: &Path) -> Option<String> {
    let meta = load_workspace_json(state_dir).ok()?;
    let ws_id = meta.get("ws_id")?.as_str()?;
    validate_ws_id(ws_id).ok()?;
    Some(ws_id.to_string())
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
        if validate_ws_id(ws_id).is_err() || lower_dir.is_empty() || state_dir.is_empty() {
            continue;
        }
        let aliases = item
            .get("aliases")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .filter(|s| validate_ws_id(s).is_ok())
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

/// Loads validated [`RegistryEntry`] records from `<base_dir>/registry.json`, returning an empty
/// vector when missing, unreadable, or symlinked.
#[must_use]
pub fn load_registry_entries_in(base_dir: &Path) -> Vec<RegistryEntry> {
    let reg_path = base_dir.join("registry.json");
    if !fsutil::is_regular_file(&reg_path).unwrap_or(false) {
        return Vec::new();
    }
    let mut opts = OpenOptions::new();
    opts.read(true);
    fsutil::open_nofollow(&mut opts);
    let Ok(file) = opts.open(&reg_path) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    if !meta.is_file() || meta.len() > MAX_METADATA_FILE_BYTES {
        return Vec::new();
    }
    let mut raw = String::new();
    if file
        .take(MAX_METADATA_FILE_BYTES)
        .read_to_string(&mut raw)
        .is_err()
    {
        return Vec::new();
    }
    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
        return Vec::new();
    };
    parse_registry_entries(&val)
}

fn acquire_registry_lock(base_dir: &Path) -> Result<fs::File> {
    let lock_path = base_dir.join("registry.lock");
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    fsutil::open_nofollow(&mut opts);
    let file = opts.open(&lock_path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(EpochError::Storage(format!(
            "refusing non-regular lock file at '{}'",
            lock_path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;
        loop {
            // SAFETY: `file.as_raw_fd()` is a valid open file descriptor owned by `file`.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
            if rc == 0 {
                break;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(EpochError::Io(err));
        }
        if (meta.permissions().mode() & 0o7777) != 0o600 {
            fsutil::set_file_mode(&file, 0o600)?;
        }
    }
    Ok(file)
}

/// Idempotently registers or updates `(ws_id, canon_lower, canon_state_dir, aliases)` in
/// `<base_dir>/registry.json` (`0700` dir, `0600` file, serialized via `<base_dir>/registry.lock`
/// + atomic `.tmp` + `fsync` + `rename`).
pub fn register_workspace_in(
    base_dir: &Path,
    ws_id: &str,
    canon_lower: &Path,
    canon_state_dir: &Path,
    aliases: &[String],
) -> Result<()> {
    validate_ws_id(ws_id)?;
    for alias in aliases {
        validate_ws_id(alias)?;
    }
    fsutil::ensure_private_dir(base_dir, 0o700)?;
    let registry_lock = acquire_registry_lock(base_dir)?;
    let canon_state = canonicalize_existing_or_self(canon_state_dir);
    let canon_lower = canonicalize_existing_or_self(canon_lower);

    let existing_entries = load_registry_entries_in(base_dir);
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
                    if validate_ws_id(&alias).is_ok() && !merged_aliases.contains(&alias) {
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
        if !fsutil::is_regular_file(&entry_state_path.join("workspace.json")).unwrap_or(false) {
            continue;
        }
        if seen_states.contains_key(&entry_canon) {
            continue;
        }
        seen_states.insert(entry_canon, kept.len());
        kept.push(entry);
    }

    for alias in aliases {
        if validate_ws_id(alias).is_ok() && !merged_aliases.contains(alias) {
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
        "workspaces": kept,
    });

    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .saturating_add(u128::from(TMP_COUNTER.fetch_add(1, Ordering::Relaxed)));
    let tmp = base_dir.join(format!(".registry.json.tmp.{}.{ns}", std::process::id()));
    let res = write_atomic_json_to_tmp(base_dir, "registry.json", &tmp, &payload);
    drop(registry_lock);
    res
}

/// Idempotently registers or updates `(ws_id, canon_lower, canon_state_dir, aliases)` in
/// `<state_base_dir>/registry.json`.
pub fn register_workspace(
    ws_id: &str,
    canon_lower: &Path,
    canon_state_dir: &Path,
    aliases: &[String],
) -> Result<()> {
    register_workspace_in(
        &state_base_dir()?,
        ws_id,
        canon_lower,
        canon_state_dir,
        aliases,
    )
}

/// Discovers the unique `state_dir` associated with `canon_lower` under `base_dir`
/// (searching `<base_dir>/workspaces` and `<base_dir>/registry.json`).
pub fn discover_state_dir_in(base_dir: &Path, canon_lower: &Path) -> Result<PathBuf> {
    let workspaces_root = base_dir.join("workspaces");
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

    for rec in load_registry_entries_in(base_dir) {
        let rec_lower = Path::new(&rec.lower_dir);
        if rec_lower == canon_lower || fs::canonicalize(rec_lower).is_ok_and(|p| p == canon_lower) {
            consider(PathBuf::from(rec.state_dir));
        }
    }

    let mut matches: Vec<PathBuf> = deduped.into_values().collect();
    matches.sort();
    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("one match")),
        0 => Err(EpochError::NotFound(format!(
            "no workspace found for '{}'; run `epochfs init --lower {}` or pass --state-dir",
            canon_lower.display(),
            canon_lower.display()
        ))),
        _ => {
            let dirs: Vec<String> = matches.iter().map(|p| p.display().to_string()).collect();
            Err(EpochError::Conflict(format!(
                "multiple workspaces found for '{}': {}; specify --state-dir",
                canon_lower.display(),
                dirs.join(", ")
            )))
        }
    }
}

/// Discovers the unique `state_dir` associated with `canon_lower` under [`state_base_dir`].
pub fn discover_state_dir(canon_lower: &Path) -> Result<PathBuf> {
    discover_state_dir_in(&state_base_dir()?, canon_lower)
}

/// Resolves a workspace `state_dir` by `ws_id` or alias under `base_dir`.
///
/// Priority:
/// 1. Direct `<base_dir>/workspaces/<query>` when its `workspace.json` has `ws_id == query`,
/// 2. Exact `ws_id == query` across `<base_dir>/workspaces/*` and `<base_dir>/registry.json`,
/// 3. Registry `aliases` containing `query` (only when `require_exact_ws_id == false`).
pub fn resolve_state_dir_by_ws_id_in(
    base_dir: &Path,
    query: &str,
    require_exact_ws_id: bool,
) -> Result<PathBuf> {
    validate_ws_id(query)?;
    let workspaces_root = base_dir.join("workspaces");
    let direct = workspaces_root.join(query);
    if read_workspace_ws_id(&direct).as_deref() == Some(query) {
        return Ok(direct);
    }

    let mut ws_id_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
    let mut consider_ws_id = |candidate: PathBuf| {
        if read_workspace_ws_id(&candidate).as_deref() == Some(query) {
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

    let registry_entries = load_registry_entries_in(base_dir);
    for rec in &registry_entries {
        if rec.ws_id == query {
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
                Err(EpochError::Conflict(format!(
                    "multiple state directories found for workspace '{query}': {}; specify --state-dir",
                    dirs.join(", ")
                )))
            }
        };
    }

    if !require_exact_ws_id {
        let mut alias_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
        for rec in &registry_entries {
            if rec.aliases.iter().any(|a| a == query) {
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
                    Err(EpochError::Conflict(format!(
                        "multiple state directories found for workspace '{query}': {}; specify --state-dir",
                        dirs.join(", ")
                    )))
                }
            };
        }
    }

    Err(EpochError::NotFound(format!(
        "workspace '{query}' not found at '{}'; run `epochfs init --name {query} --lower <PATH>` or pass --state-dir",
        direct.display()
    )))
}

/// Resolves a workspace `state_dir` by `ws_id` or alias under [`state_base_dir`].
pub fn resolve_state_dir_by_ws_id(query: &str, require_exact_ws_id: bool) -> Result<PathBuf> {
    resolve_state_dir_by_ws_id_in(&state_base_dir()?, query, require_exact_ws_id)
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn external_state_dir_registration_alias_derivation_and_deduplicated_lookup() {
        let dir = TempDir::new().unwrap();
        let base_dir = dir.path().join("state/epochfs");
        let lower_ext = dir.path().join("lower_ext");
        let lower_def = dir.path().join("lower_def");
        fs::create_dir_all(&lower_ext).unwrap();
        fs::create_dir_all(&lower_def).unwrap();
        let canon_lower_ext = fs::canonicalize(&lower_ext).unwrap();
        let canon_lower_def = fs::canonicalize(&lower_def).unwrap();

        // 1. External `--state-dir .../custom/my_demo` without `--name` derives alias `"my_demo"`.
        let ext_state = dir.path().join("custom/my_demo");
        let (ext_ws_id, existed) = resolve_init_ws_id(&ext_state, &canon_lower_ext, None).unwrap();
        assert!(!existed);
        assert_eq!(ext_ws_id.len(), 16);
        write_workspace_json(&ext_state, &ext_ws_id, &canon_lower_ext).unwrap();

        let aliases = derive_state_dir_aliases(&ext_state, true, None);
        assert_eq!(aliases, vec!["my_demo".to_string()]);
        assert!(derive_state_dir_aliases(&ext_state, false, None).is_empty());
        assert!(derive_state_dir_aliases(&ext_state, true, Some("explicit")).is_empty());
        assert!(derive_state_dir_aliases(Path::new("/tmp/bad,name"), true, None).is_empty());

        let canon_ext_state = fs::canonicalize(&ext_state).unwrap();
        register_workspace_in(
            &base_dir,
            &ext_ws_id,
            &canon_lower_ext,
            &canon_ext_state,
            &aliases,
        )
        .unwrap();
        // Subsequent mount refresh with empty aliases preserves existing `"my_demo"` alias.
        register_workspace_in(
            &base_dir,
            &ext_ws_id,
            &canon_lower_ext,
            &canon_ext_state,
            &[],
        )
        .unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_in(&base_dir, &canon_lower_ext).unwrap()).unwrap(),
            canon_ext_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, "my_demo", false).unwrap())
                .unwrap(),
            canon_ext_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, &ext_ws_id, true).unwrap())
                .unwrap(),
            canon_ext_state
        );
        // Exact `ws_id` mode (`--mount`) rejects alias-only match.
        assert!(resolve_state_dir_by_ws_id_in(&base_dir, "my_demo", true).is_err());

        // 2. Default state_dir under `<base_dir>/workspaces/<ws_id>` also registered in `registry.json`
        // deduplicates cleanly without causing a multiple-workspaces error.
        let def_ws_id = default_ws_id(&canon_lower_def);
        let def_state = default_state_dir_in(&base_dir, &def_ws_id).unwrap();
        write_workspace_json(&def_state, &def_ws_id, &canon_lower_def).unwrap();
        register_workspace_in(&base_dir, &def_ws_id, &canon_lower_def, &def_state, &[]).unwrap();
        let canon_def_state = fs::canonicalize(&def_state).unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_in(&base_dir, &canon_lower_def).unwrap()).unwrap(),
            canon_def_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, &def_ws_id, false).unwrap())
                .unwrap(),
            canon_def_state
        );
    }

    #[test]
    fn reinit_rejects_conflicting_explicit_name_and_allows_matching_or_omitted_name() {
        let dir = TempDir::new().unwrap();
        let lower = dir.path().join("lower");
        let state_dir = dir.path().join("state");
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        let (ws_id, existed) =
            resolve_init_ws_id(&state_dir, &canon_lower, Some("alpha-ws")).unwrap();
        assert!(!existed);
        assert_eq!(ws_id, "alpha-ws");
        write_workspace_json(&state_dir, &ws_id, &canon_lower).unwrap();

        // Re-init with `None` or matching `Some("alpha-ws")` succeeds idempotently.
        assert_eq!(
            resolve_init_ws_id(&state_dir, &canon_lower, None).unwrap(),
            ("alpha-ws".to_string(), true)
        );
        assert_eq!(
            resolve_init_ws_id(&state_dir, &canon_lower, Some("alpha-ws")).unwrap(),
            ("alpha-ws".to_string(), true)
        );

        // Re-init with conflicting `--name beta-ws` returns a clear `Conflict` error (Minor #8)!
        let err = resolve_init_ws_id(&state_dir, &canon_lower, Some("beta-ws")).unwrap_err();
        assert!(matches!(err, EpochError::Conflict(_)), "got: {err:?}");
        assert!(err.to_string().contains("alpha-ws"));
        assert!(err.to_string().contains("beta-ws"));

        // Invalid `--name` with commas/spaces is rejected immediately.
        assert!(resolve_init_ws_id(&state_dir, &canon_lower, Some("bad,name")).is_err());
        assert!(verify_reinit_ws_name("alpha-ws", Some("bad name")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn workspace_and_registry_json_enforce_permissions_and_refuse_symlinks() {
        let dir = TempDir::new().unwrap();
        let base_dir = dir.path().join("epochfs");
        let state_dir = dir.path().join("ws_state");
        let lower = dir.path().join("lower");
        fs::create_dir_all(&lower).unwrap();
        let canon_lower = fs::canonicalize(&lower).unwrap();

        write_workspace_json(&state_dir, "ws-sec", &canon_lower).unwrap();
        register_workspace_in(&base_dir, "ws-sec", &canon_lower, &state_dir, &[]).unwrap();

        assert_eq!(
            fs::symlink_metadata(&state_dir)
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
        assert_eq!(
            fs::symlink_metadata(state_dir.join("workspace.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o600
        );
        assert_eq!(
            fs::symlink_metadata(&base_dir)
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
        assert_eq!(
            fs::symlink_metadata(base_dir.join("registry.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o600
        );

        // Symlinked `workspace.json` or `.tmp` is refused without touching target.
        let victim = dir.path().join("victim.json");
        fs::write(&victim, b"{\"keep\":true}").unwrap();
        let sym_tmp = state_dir.join(".sym.tmp");
        symlink(&victim, &sym_tmp).unwrap();
        assert!(write_workspace_json_to_tmp(&state_dir, &sym_tmp, "ws-sec", &canon_lower).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"{\"keep\":true}");

        fs::remove_file(state_dir.join("workspace.json")).unwrap();
        symlink(&victim, state_dir.join("workspace.json")).unwrap();
        assert!(load_workspace_json(&state_dir).is_err());
        assert!(write_workspace_json(&state_dir, "ws-sec", &canon_lower).is_err());
        assert_eq!(fs::read(&victim).unwrap(), b"{\"keep\":true}");
    }

    #[test]
    fn concurrent_8_thread_register_workspace_in_preserves_all_entries_without_clobbering() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let dir = TempDir::new().unwrap();
        let base_dir = dir.path().join("state/epochfs");
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::with_capacity(8);
        for i in 0..8usize {
            let base = base_dir.clone();
            let bar = Arc::clone(&barrier);
            let root = dir.path().to_path_buf();
            handles.push(thread::spawn(move || {
                let lower = root.join(format!("lower_{i}"));
                let state = root.join(format!("custom_state_{i}"));
                fs::create_dir_all(&lower).unwrap();
                let canon_lower = fs::canonicalize(&lower).unwrap();
                let ws_id = format!("ws-concurrent-{i}");
                write_workspace_json(&state, &ws_id, &canon_lower).unwrap();
                let canon_state = fs::canonicalize(&state).unwrap();
                let aliases = vec![format!("alias-{i}")];

                bar.wait();
                register_workspace_in(&base, &ws_id, &canon_lower, &canon_state, &aliases).unwrap();
                // Second refresh with empty aliases must also preserve the existing alias under contention.
                register_workspace_in(&base, &ws_id, &canon_lower, &canon_state, &[]).unwrap();
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let entries = load_registry_entries_in(&base_dir);
        assert_eq!(entries.len(), 8, "expected all 8 entries, got: {entries:?}");
        for i in 0..8usize {
            let expected_ws = format!("ws-concurrent-{i}");
            let expected_alias = format!("alias-{i}");
            let rec = entries
                .iter()
                .find(|e| e.ws_id == expected_ws)
                .unwrap_or_else(|| panic!("missing registry entry for {expected_ws}"));
            assert_eq!(rec.aliases, vec![expected_alias]);
        }

        #[cfg(unix)]
        {
            let lock_mode = fs::symlink_metadata(base_dir.join("registry.lock"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777;
            assert_eq!(lock_mode, 0o600);
        }
    }

    #[test]
    fn exact_ws_id_in_registry_wins_over_workspaces_folder_with_different_or_missing_ws_id() {
        let dir = TempDir::new().unwrap();
        let base_dir = dir.path().join("state/epochfs");
        let lower_shadow = dir.path().join("lower_shadow");
        let lower_real = dir.path().join("lower_real");
        fs::create_dir_all(&lower_shadow).unwrap();
        fs::create_dir_all(&lower_real).unwrap();
        let canon_shadow = fs::canonicalize(&lower_shadow).unwrap();
        let canon_real = fs::canonicalize(&lower_real).unwrap();

        // `<base_dir>/workspaces/target-ws` exists on disk, but its `workspace.json` has `ws_id = "legacy-other"`.
        let shadow_direct = base_dir.join("workspaces/target-ws");
        write_workspace_json(&shadow_direct, "legacy-other", &canon_shadow).unwrap();
        let canon_shadow_state = fs::canonicalize(&shadow_direct).unwrap();
        register_workspace_in(
            &base_dir,
            "legacy-other",
            &canon_shadow,
            &canon_shadow_state,
            &["target-ws".to_string()],
        )
        .unwrap();

        // While no workspace has `ws_id == "target-ws"`, alias lookup (`require_exact_ws_id = false`)
        // resolves to `shadow_direct`, while exact lookup (`require_exact_ws_id = true`) rejects it.
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, "target-ws", false).unwrap())
                .unwrap(),
            canon_shadow_state
        );
        assert!(resolve_state_dir_by_ws_id_in(&base_dir, "target-ws", true).is_err());

        // Now register an external workspace with exact `ws_id = "target-ws"` in `registry.json`:
        // exact `ws_id` MUST win over `workspaces/target-ws`!
        let real_state = dir.path().join("external/real_target_state");
        write_workspace_json(&real_state, "target-ws", &canon_real).unwrap();
        let canon_real_state = fs::canonicalize(&real_state).unwrap();
        register_workspace_in(&base_dir, "target-ws", &canon_real, &canon_real_state, &[]).unwrap();

        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, "target-ws", false).unwrap())
                .unwrap(),
            canon_real_state
        );
        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, "target-ws", true).unwrap())
                .unwrap(),
            canon_real_state
        );

        // Uninitialized empty directory `workspaces/uninit-ws` also must not shadow exact `ws_id` in `registry.json`.
        fs::create_dir_all(base_dir.join("workspaces/uninit-ws")).unwrap();
        let ext_uninit = dir.path().join("external/uninit_real");
        write_workspace_json(&ext_uninit, "uninit-ws", &canon_real).unwrap();
        let canon_ext_uninit = fs::canonicalize(&ext_uninit).unwrap();
        register_workspace_in(&base_dir, "uninit-ws", &canon_real, &canon_ext_uninit, &[]).unwrap();

        assert_eq!(
            fs::canonicalize(resolve_state_dir_by_ws_id_in(&base_dir, "uninit-ws", false).unwrap())
                .unwrap(),
            canon_ext_uninit
        );
    }

    #[test]
    fn canonicalize_maybe_missing_and_paths_overlap_handle_missing_leafs_and_symlinks() {
        let dir = TempDir::new().unwrap();
        let real_base = dir.path().join("real_base");
        fs::create_dir_all(&real_base).unwrap();
        let canon_base = fs::canonicalize(&real_base).unwrap();

        assert!(canonicalize_maybe_missing(Path::new("")).is_err());

        // Multi-segment non-existent suffix + `.` and `..` normalization.
        let nested_missing = real_base.join("missing_a/./discard_me/../missing_b/leaf");
        assert_eq!(
            canonicalize_maybe_missing(&nested_missing).unwrap(),
            canon_base.join("missing_a/missing_b/leaf")
        );

        // `paths_overlap` checks ancestor/equal boundaries without false prefix matches.
        assert!(paths_overlap(&canon_base, &canon_base));
        assert!(paths_overlap(&canon_base, &canon_base.join("sub/dir")));
        assert!(paths_overlap(&canon_base.join("sub/dir"), &canon_base));
        assert!(!paths_overlap(
            Path::new("/tmp/epochfs_ws"),
            Path::new("/tmp/epochfs_ws_sibling")
        ));
        assert!(!paths_overlap(
            Path::new("/tmp/alpha"),
            Path::new("/tmp/beta")
        ));

        #[cfg(unix)]
        {
            let sym_link = dir.path().join("sym_to_real");
            symlink(&real_base, &sym_link).unwrap();
            let via_sym = canonicalize_maybe_missing(&sym_link.join("future_state/db")).unwrap();
            assert_eq!(via_sym, canon_base.join("future_state/db"));
            assert!(paths_overlap(&via_sym, &canon_base));
        }
    }
}
