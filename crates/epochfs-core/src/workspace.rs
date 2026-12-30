//! Platform-independent workspace metadata (`workspace.json`), state path conventions, and
//! `<state_base_dir>/registry.json` discovery shared across `epochfs-cli` and `epochfs-mcp`.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

#[doc(hidden)]
pub use serde;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::fsutil;
use crate::model::{ContentHash, EpochError, Result};
use crate::runtime::validate_ws_id;

const MAX_METADATA_FILE_BYTES: u64 = 4 * 1024 * 1024;
static TMP_COUNTER: AtomicU64 = AtomicU64::new(1);

const fn default_workspace_format() -> u32 {
    1
}

/// Typed contents of `<state_dir>/workspace.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceMeta {
    #[serde(default = "default_workspace_format")]
    pub format: u32,
    pub ws_id: String,
    pub lower_dir: PathBuf,
    #[serde(default)]
    pub created_ns: i64,
}

/// Entry stored in `<state_base_dir>/registry.json` for reverse workspace discovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryEntry {
    pub ws_id: String,
    pub lower_dir: String,
    pub state_dir: String,
    #[serde(default)]
    pub aliases: Vec<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RawRegistry {
    Wrapped {
        #[serde(default)]
        workspaces: Vec<Value>,
    },
    Bare(Vec<Value>),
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

    ContentHash::of(bytes).to_hex()[..16].to_string()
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
            let meta = load_workspace_meta(state_dir)?;
            let existing_id = verify_workspace_lower(&meta, canon_lower)?;
            if let Some(req_name) = requested_name
                && req_name != existing_id
            {
                return Err(EpochError::Conflict(format!(
                    "workspace already initialized with ws_id '{existing_id}'; cannot re-initialize with conflicting --name '{req_name}'"
                )));
            }
            Ok((existing_id, true))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let ws_id = match requested_name {
                Some(n) => n.to_string(),
                None => default_ws_id(canon_lower),
            };
            Ok((ws_id, false))
        }
        Err(e) => Err(EpochError::Io(e)),
    }
}

/// Loads and validates typed [`WorkspaceMeta`] from `<state_dir>/workspace.json`, refusing symlinks
/// and non-regular files.
pub fn load_workspace_meta(state_dir: &Path) -> Result<WorkspaceMeta> {
    let meta_path = state_dir.join("workspace.json");
    let stat = match fs::symlink_metadata(&meta_path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(EpochError::NotFound(format!(
                "workspace metadata not found at '{}'; run `epochfs init` first",
                meta_path.display()
            )));
        }
        Err(e) => return Err(EpochError::Io(e)),
    };
    if stat.file_type().is_symlink() || !stat.is_file() {
        return Err(EpochError::Storage(format!(
            "refusing non-regular file or symlink at '{}'",
            meta_path.display()
        )));
    }
    if stat.len() > MAX_METADATA_FILE_BYTES {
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
    let meta: WorkspaceMeta = serde_json::from_str(&raw).map_err(|e| {
        EpochError::Storage(format!(
            "invalid workspace.json at '{}': {e}",
            meta_path.display()
        ))
    })?;
    if meta.lower_dir.as_os_str().is_empty() {
        return Err(EpochError::Storage(
            "workspace.json missing lower_dir".to_string(),
        ));
    }
    validate_ws_id(&meta.ws_id)?;
    Ok(meta)
}

/// Loads `<state_dir>/workspace.json` as a raw JSON [`Value`].
pub fn load_workspace_json(state_dir: &Path) -> Result<Value> {
    Ok(serde_json::to_value(load_workspace_meta(state_dir)?)?)
}

/// Verifies that `meta.lower_dir` matches `canon_lower` and returns the validated `ws_id`.
pub fn verify_workspace_lower(meta: &WorkspaceMeta, canon_lower: &Path) -> Result<String> {
    if meta.lower_dir != canon_lower {
        return Err(EpochError::Conflict(format!(
            "workspace lower_dir mismatch: expected '{}', found '{}' (re-run `epochfs init` with matching --state-dir)",
            canon_lower.display(),
            meta.lower_dir.display()
        )));
    }
    Ok(meta.ws_id.clone())
}

fn next_tmp_path(dir: &Path, dest_name: &str) -> PathBuf {
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    dir.join(format!(".{dest_name}.tmp.{}.{seq}", std::process::id()))
}

/// Atomically writes `<state_dir>/workspace.json` (`0700` dir, `0600` file, symlink-safe `.tmp` + `fsync` + `rename`).
pub fn write_workspace_json(state_dir: &Path, ws_id: &str, canon_lower: &Path) -> Result<()> {
    validate_ws_id(ws_id)?;
    fsutil::ensure_private_dir(state_dir, 0o700)?;
    let tmp = next_tmp_path(state_dir, "workspace.json");
    write_workspace_json_to_tmp(state_dir, &tmp, ws_id, canon_lower)
}

fn write_workspace_json_to_tmp(
    state_dir: &Path,
    tmp_path: &Path,
    ws_id: &str,
    canon_lower: &Path,
) -> Result<()> {
    let created_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let payload = WorkspaceMeta {
        format: 1,
        ws_id: ws_id.to_string(),
        lower_dir: canon_lower.to_path_buf(),
        created_ns,
    };
    write_atomic_json_to_tmp(state_dir, "workspace.json", tmp_path, &payload)
}

fn write_atomic_json_to_tmp<T: Serialize>(
    parent_dir: &Path,
    dest_name: &str,
    tmp_path: &Path,
    payload: &T,
) -> Result<()> {
    let dst_path = parent_dir.join(dest_name);
    let ensure_replaceable = || -> Result<()> {
        if let Ok(meta) = fs::symlink_metadata(&dst_path)
            && (meta.file_type().is_symlink() || meta.is_dir())
        {
            return Err(EpochError::Storage(format!(
                "refusing to overwrite symlink or directory at '{}'",
                dst_path.display()
            )));
        }
        Ok(())
    };
    ensure_replaceable()?;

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

        ensure_replaceable()?;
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

/// Validates that `lower` exists and is a directory, returning its canonicalized path.
pub fn validate_lower_dir_basic(lower: &Path) -> Result<PathBuf> {
    let canon = fs::canonicalize(lower).map_err(|e| {
        EpochError::InvalidArgument(format!("invalid lower dir '{}': {e}", lower.display()))
    })?;
    if !canon.is_dir() {
        return Err(EpochError::InvalidArgument(format!(
            "not a directory: {}",
            canon.display()
        )));
    }
    Ok(canon)
}

/// Canonicalizes `state_dir` (even if missing) and rejects overlap with `lower` or `mnt`.
pub fn validate_state_dir_placement(
    state_dir: &Path,
    lower: &Path,
    mnt: Option<&Path>,
) -> Result<PathBuf> {
    validate_state_dir_placement_for_branch(state_dir, lower, mnt, "main")
}

/// Branch-aware variant of [`validate_state_dir_placement`].
///
/// For `"main"`, rejects any overlap between `state_dir` and `lower` or `mnt`.
/// For a forked branch (`branch != "main"`), permits `lower` to be the branch's own
/// materialized fork directory `<state_dir>/forks/<branch>` while still rejecting any
/// other overlap with `lower` or any overlap with `mnt`.
pub fn validate_state_dir_placement_for_branch(
    state_dir: &Path,
    lower: &Path,
    mnt: Option<&Path>,
    branch: &str,
) -> Result<PathBuf> {
    validate_ws_id(branch)?;
    let canon_state = canonicalize_maybe_missing(state_dir)?;
    let canon_lower = fs::canonicalize(lower).map_err(|e| {
        EpochError::InvalidArgument(format!("invalid lower dir '{}': {e}", lower.display()))
    })?;
    let allow_fork_lower =
        branch != "main" && canon_lower == canon_state.join("forks").join(branch);
    if !allow_fork_lower && paths_overlap(&canon_state, &canon_lower) {
        return Err(EpochError::InvalidArgument(format!(
            "state dir '{}' must not equal, be inside, or contain lower dir '{}'",
            canon_state.display(),
            canon_lower.display()
        )));
    }
    if let Some(m) = mnt {
        let canon_mnt = fs::canonicalize(m).map_err(|e| {
            EpochError::InvalidArgument(format!("invalid mountpoint '{}': {e}", m.display()))
        })?;
        if paths_overlap(&canon_state, &canon_mnt) {
            return Err(EpochError::InvalidArgument(format!(
                "state dir '{}' must not equal, be inside, or contain mountpoint '{}'",
                canon_state.display(),
                canon_mnt.display()
            )));
        }
    }
    Ok(canon_state)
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
    let Ok(meta) = load_workspace_meta(candidate) else {
        return false;
    };
    meta.lower_dir == canon_lower
        || fs::canonicalize(&meta.lower_dir).is_ok_and(|p| p == canon_lower)
}

fn read_workspace_ws_id(state_dir: &Path) -> Option<String> {
    load_workspace_meta(state_dir).ok().map(|m| m.ws_id)
}

fn into_unique_state_dir(
    candidates: BTreeMap<PathBuf, PathBuf>,
    conflict_subject: &str,
) -> Result<Option<PathBuf>> {
    if candidates.is_empty() {
        return Ok(None);
    }
    let mut matches: Vec<PathBuf> = candidates.into_values().collect();
    matches.sort();
    if matches.len() == 1 {
        return Ok(matches.into_iter().next());
    }
    let dirs: Vec<String> = matches.iter().map(|p| p.display().to_string()).collect();
    Err(EpochError::Conflict(format!(
        "multiple state directories found for {conflict_subject}: {}; specify --state-dir",
        dirs.join(", ")
    )))
}

fn parse_registry_entries(raw: &str) -> Vec<RegistryEntry> {
    let items = match serde_json::from_str::<RawRegistry>(raw) {
        Ok(RawRegistry::Wrapped { workspaces }) | Ok(RawRegistry::Bare(workspaces)) => workspaces,
        Err(_) => return Vec::new(),
    };
    items
        .into_iter()
        .filter_map(|item| {
            let obj = item.as_object()?;
            let ws_id = obj.get("ws_id")?.as_str()?.to_string();
            let lower_dir = obj.get("lower_dir")?.as_str()?.to_string();
            let state_dir = obj.get("state_dir")?.as_str()?.to_string();
            if validate_ws_id(&ws_id).is_err() || lower_dir.is_empty() || state_dir.is_empty() {
                return None;
            }
            let aliases = obj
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
            Some(RegistryEntry {
                ws_id,
                lower_dir,
                state_dir,
                aliases,
            })
        })
        .collect()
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
    parse_registry_entries(&raw)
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
    #[cfg(not(unix))]
    {
        file.lock().map_err(EpochError::Io)?;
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
                    if !merged_aliases.contains(&alias) {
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
        if !merged_aliases.contains(alias) {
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
    let tmp = next_tmp_path(base_dir, "registry.json");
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

    into_unique_state_dir(deduped, &format!("'{}'", canon_lower.display()))?.ok_or_else(|| {
        EpochError::NotFound(format!(
            "no workspace found for '{}'; run `epochfs init --lower {}` or pass --state-dir",
            canon_lower.display(),
            canon_lower.display()
        ))
    })
}

/// Discovers the unique `state_dir` associated with `canon_lower` under [`state_base_dir`].
pub fn discover_state_dir(canon_lower: &Path) -> Result<PathBuf> {
    discover_state_dir_in(&state_base_dir()?, canon_lower)
}

/// Discovers the unique `state_dir` whose registered `lower_dir` is the deepest ancestor of `cwd`
/// under `base_dir` (`<base_dir>/registry.json` and `<base_dir>/workspaces/*`).
pub fn discover_state_dir_for_ancestor_in(base_dir: &Path, cwd: &Path) -> Result<PathBuf> {
    let canon_cwd = canonicalize_maybe_missing(cwd)?;
    let mut best_depth = 0usize;
    let mut best_lower: Option<PathBuf> = None;
    let mut best_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();

    let mut consider = |candidate: PathBuf| {
        let Ok(meta) = load_workspace_meta(&candidate) else {
            return;
        };
        let canon_lower = canonicalize_existing_or_self(&meta.lower_dir);
        if !canon_cwd.starts_with(&canon_lower) {
            return;
        }
        let depth = canon_lower.components().count();
        let canon_state = canonicalize_existing_or_self(&candidate);
        if depth > best_depth {
            best_depth = depth;
            best_lower = Some(canon_lower);
            best_matches.clear();
            best_matches.insert(canon_state, candidate);
        } else if depth == best_depth {
            best_matches.entry(canon_state).or_insert(candidate);
        }
    };

    for rec in load_registry_entries_in(base_dir) {
        consider(PathBuf::from(rec.state_dir));
    }

    let workspaces_root = base_dir.join("workspaces");
    if workspaces_root.is_dir() {
        for entry in fs::read_dir(&workspaces_root)? {
            consider(entry?.path());
        }
    }

    let subject = best_lower
        .as_deref()
        .unwrap_or(canon_cwd.as_path())
        .display()
        .to_string();
    into_unique_state_dir(best_matches, &format!("'{subject}'"))?.ok_or_else(|| {
        EpochError::NotFound(format!(
            "no registered workspace ancestor found for '{}'; run `epochfs init --lower <PATH>` or pass --workspace/--mount/--lower/--state-dir",
            canon_cwd.display()
        ))
    })
}

/// Discovers the unique `state_dir` whose registered `lower_dir` is the deepest ancestor of `cwd`
/// under [`state_base_dir`].
pub fn discover_state_dir_for_ancestor(cwd: &Path) -> Result<PathBuf> {
    discover_state_dir_for_ancestor_in(&state_base_dir()?, cwd)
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
            let candidate = entry?.path();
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

    let subject = format!("workspace '{query}'");
    if let Some(found) = into_unique_state_dir(ws_id_matches, &subject)? {
        return Ok(found);
    }

    if !require_exact_ws_id {
        let mut alias_matches: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
        for rec in &registry_entries {
            if rec.aliases.iter().any(|a| a == query) {
                let candidate = PathBuf::from(&rec.state_dir);
                if read_workspace_ws_id(&candidate).as_deref() == Some(rec.ws_id.as_str()) {
                    let canon_key = canonicalize_existing_or_self(&candidate);
                    alias_matches.entry(canon_key).or_insert(candidate);
                }
            }
        }
        if let Some(found) = into_unique_state_dir(alias_matches, &subject)? {
            return Ok(found);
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

        let typed_meta = load_workspace_meta(&ext_state).unwrap();
        assert_eq!(typed_meta.format, 1);
        assert_eq!(typed_meta.ws_id, ext_ws_id);
        assert_eq!(typed_meta.lower_dir, canon_lower_ext);
        assert!(typed_meta.created_ns > 0);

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
    fn discover_state_dir_for_ancestor_in_picks_deepest_registered_lower() {
        let dir = TempDir::new().unwrap();
        let base_dir = dir.path().join("state/epochfs");
        let outer_lower = dir.path().join("repo");
        let inner_lower = outer_lower.join("packages/sub");
        let deep_cwd = inner_lower.join("src/module");
        let outer_cwd = outer_lower.join("docs");
        let outside_cwd = dir.path().join("repo_sibling");
        fs::create_dir_all(&deep_cwd).unwrap();
        fs::create_dir_all(&outer_cwd).unwrap();
        fs::create_dir_all(&outside_cwd).unwrap();

        let canon_outer = fs::canonicalize(&outer_lower).unwrap();
        let canon_inner = fs::canonicalize(&inner_lower).unwrap();

        let outer_state = dir.path().join("states/outer");
        let inner_state = dir.path().join("states/inner");
        write_workspace_json(&outer_state, "ws-outer", &canon_outer).unwrap();
        write_workspace_json(&inner_state, "ws-inner", &canon_inner).unwrap();
        let canon_outer_state = fs::canonicalize(&outer_state).unwrap();
        let canon_inner_state = fs::canonicalize(&inner_state).unwrap();

        register_workspace_in(&base_dir, "ws-outer", &canon_outer, &canon_outer_state, &[])
            .unwrap();
        register_workspace_in(&base_dir, "ws-inner", &canon_inner, &canon_inner_state, &[])
            .unwrap();

        assert_eq!(
            fs::canonicalize(discover_state_dir_for_ancestor_in(&base_dir, &deep_cwd).unwrap())
                .unwrap(),
            canon_inner_state
        );
        assert_eq!(
            fs::canonicalize(discover_state_dir_for_ancestor_in(&base_dir, &outer_cwd).unwrap())
                .unwrap(),
            canon_outer_state
        );
        assert!(matches!(
            discover_state_dir_for_ancestor_in(&base_dir, &outside_cwd),
            Err(EpochError::NotFound(_))
        ));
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
        assert!(load_workspace_meta(&state_dir).is_err());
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
