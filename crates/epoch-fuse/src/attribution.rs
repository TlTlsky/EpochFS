use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};

use epoch_core::types::{now_ms, PrincipalContext};
use serde::{Deserialize, Serialize};

const MAX_PROC_CACHE_ENTRIES: usize = 4096;
const MAX_ANCESTRY_DEPTH: usize = 8;

/// Parsed process identity snapshot from `/proc/<pid>/stat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcStatInfo {
    pub pid: u32,
    pub comm: String,
    pub ppid: u32,
    pub starttime_ticks: u64,
}

/// Parses `/proc/<pid>/stat`, safely handling spaces or parentheses inside `(comm)`.
pub fn parse_proc_stat_str(pid: u32, stat_line: &str) -> Option<ProcStatInfo> {
    let lparen = stat_line.find('(')?;
    let rparen = stat_line.rfind(')')?;
    if rparen <= lparen {
        return None;
    }

    let comm = stat_line[lparen + 1..rparen].to_owned();
    let tail = stat_line.get(rparen + 1..)?.trim_start();
    let fields: Vec<&str> = tail.split_ascii_whitespace().collect();
    // In `/proc/<pid>/stat`, after `(comm)`:
    // fields[0] = state (field 3), fields[1] = ppid (field 4), ..., fields[19] = starttime (field 22).
    if fields.len() <= 19 {
        return None;
    }

    let ppid = fields[1].parse::<u32>().ok()?;
    let starttime_ticks = fields[19].parse::<u64>().ok()?;

    Some(ProcStatInfo {
        pid,
        comm,
        ppid,
        starttime_ticks,
    })
}

/// Reads and parses `/proc/<pid>/stat` on a best-effort basis.
pub fn read_proc_stat(pid: u32) -> Option<ProcStatInfo> {
    if pid == 0 {
        return None;
    }
    let path = format!("/proc/{pid}/stat");
    let content = std::fs::read_to_string(path).ok()?;
    parse_proc_stat_str(pid, &content)
}

#[derive(Debug, Clone, Default)]
struct EnvBeacon {
    session_id: Option<String>,
    principal_id: Option<String>,
}

/// Best-effort read of `EPOCH_SESSION_ID` and `EPOCH_PRINCIPAL_ID` from `/proc/<pid>/environ`.
fn read_proc_env_beacon(pid: u32) -> Option<EnvBeacon> {
    if pid == 0 {
        return None;
    }
    let raw = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
    let mut beacon = EnvBeacon::default();
    for entry in raw.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        if let Some(val) = entry.strip_prefix(b"EPOCH_SESSION_ID=") {
            let s = String::from_utf8_lossy(val).into_owned();
            if !s.is_empty() {
                beacon.session_id = Some(s);
            }
        } else if let Some(val) = entry.strip_prefix(b"EPOCH_PRINCIPAL_ID=") {
            let s = String::from_utf8_lossy(val).into_owned();
            if !s.is_empty() {
                beacon.principal_id = Some(s);
            }
        }
    }
    if beacon.session_id.is_some() || beacon.principal_id.is_some() {
        Some(beacon)
    } else {
        None
    }
}

/// Cached attribution result for a live `(pid, starttime_ticks)` process instance.
#[derive(Debug, Clone)]
pub struct ResolvedAttribution {
    pub principal: PrincipalContext,
    pub gid: u32,
    pub starttime_ticks: u64,
    pub ancestry: Vec<String>,
}

#[derive(Debug, Clone)]
struct CachedProcessEntry {
    starttime_ticks: u64,
    exe_target: Option<std::path::PathBuf>,
    principal: PrincipalContext,
    ancestry: Vec<String>,
}

fn read_proc_exe(pid: u32) -> Option<std::path::PathBuf> {
    std::fs::read_link(format!("/proc/{pid}/exe")).ok()
}

/// Thread-safe best-effort process attribution resolver with `(pid, starttime_ticks, comm, exe)` caching.
#[derive(Debug, Default)]
pub struct ProcessAttributionCache {
    cache: RwLock<HashMap<u32, CachedProcessEntry>>,
}

impl ProcessAttributionCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolves attribution context for `(pid, uid, gid)` using cached `/proc` state,
    /// invalidating on `execve` when `comm`, `ppid`, or `/proc/<pid>/exe` changes on the same PID.
    pub fn resolve(&self, pid: u32, uid: u32, gid: u32) -> ResolvedAttribution {
        if pid == 0 {
            return ResolvedAttribution {
                principal: PrincipalContext::unknown(0, 0, uid, "kernel"),
                gid,
                starttime_ticks: 0,
                ancestry: Vec::new(),
            };
        }

        let stat = read_proc_stat(pid);
        let exe_target = read_proc_exe(pid);
        if let Some(ref info) = stat {
            if let Ok(guard) = self.cache.read() {
                if let Some(cached) = guard.get(&pid) {
                    if cached.starttime_ticks == info.starttime_ticks
                        && cached.principal.uid == uid
                        && cached.principal.ppid == info.ppid
                        && cached.principal.tool_exec == info.comm
                        && cached.exe_target == exe_target
                    {
                        return ResolvedAttribution {
                            principal: cached.principal.clone(),
                            gid,
                            starttime_ticks: info.starttime_ticks,
                            ancestry: cached.ancestry.clone(),
                        };
                    }
                }
            }
        }

        let (ppid, comm, starttime_ticks) = match stat {
            Some(ref info) => (info.ppid, info.comm.clone(), info.starttime_ticks),
            None => (0, "unknown".to_owned(), 0),
        };

        // Collect bounded ancestry chain and search for EPOCH_SESSION_ID / EPOCH_PRINCIPAL_ID.
        let mut ancestry = Vec::new();
        let mut beacon = read_proc_env_beacon(pid);
        if !comm.is_empty() && comm != "unknown" {
            ancestry.push(comm.clone());
        }

        let mut cursor_ppid = ppid;
        for _ in 0..MAX_ANCESTRY_DEPTH {
            if cursor_ppid <= 1 {
                break;
            }
            if beacon.is_none() {
                beacon = read_proc_env_beacon(cursor_ppid);
            }
            if let Some(parent_stat) = read_proc_stat(cursor_ppid) {
                ancestry.push(parent_stat.comm);
                if parent_stat.ppid == cursor_ppid {
                    break;
                }
                cursor_ppid = parent_stat.ppid;
            } else {
                break;
            }
        }

        let principal = match beacon {
            Some(b) if b.session_id.is_some() || b.principal_id.is_some() => {
                let session_id = b.session_id.unwrap_or_else(|| format!("env:{pid}"));
                let principal_id = b
                    .principal_id
                    .unwrap_or_else(|| format!("session:{session_id}"));
                PrincipalContext {
                    principal_id,
                    session_id,
                    pid,
                    ppid,
                    uid,
                    tool_exec: comm,
                }
            }
            _ => PrincipalContext::unknown(pid, ppid, uid, comm),
        };

        if starttime_ticks != 0 {
            if let Ok(mut guard) = self.cache.write() {
                if guard.len() >= MAX_PROC_CACHE_ENTRIES {
                    guard.clear();
                }
                guard.insert(
                    pid,
                    CachedProcessEntry {
                        starttime_ticks,
                        exe_target,
                        principal: principal.clone(),
                        ancestry: ancestry.clone(),
                    },
                );
            }
        }

        ResolvedAttribution {
            principal,
            gid,
            starttime_ticks,
            ancestry,
        }
    }
}

/// JSONL record emitted to `.epoch/m1_vfs_audit.jsonl` when `.epoch/` exists in `backing_root`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VfsAuditRecord {
    pub seq: u64,
    pub op: String,
    pub ino: u64,
    pub fh: Option<u64>,
    pub rel_path: String,
    pub dst_rel_path: Option<String>,
    #[serde(default)]
    pub path_ambiguous: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidate_paths: Vec<String>,
    pub pid: u32,
    pub ppid: u32,
    pub uid: u32,
    pub gid: u32,
    pub comm: String,
    pub principal_id: String,
    pub session_id: String,
    pub ancestry: Vec<String>,
    pub byte_offset: Option<u64>,
    pub byte_len: Option<u64>,
    pub timestamp_ms: u64,
}

/// Optional JSONL audit writer for `.epoch/m1_vfs_audit.jsonl`.
#[derive(Debug)]
pub struct VfsAuditLogger {
    seq: AtomicU64,
    file: Option<Mutex<File>>,
}

impl VfsAuditLogger {
    /// Opens `<store_dir>/m1_vfs_audit.jsonl` in append mode if `store_dir` exists as a directory.
    pub fn open_in_store_dir(store_dir: &Path) -> Self {
        if !store_dir.is_dir() {
            return Self {
                seq: AtomicU64::new(1),
                file: None,
            };
        }
        let log_path = store_dir.join("m1_vfs_audit.jsonl");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .map(Mutex::new)
            .ok();
        if file.is_some() {
            tracing::debug!(path = %log_path.display(), "enabled M1 VFS JSONL attribution audit log");
        }
        Self {
            seq: AtomicU64::new(1),
            file,
        }
    }

    /// Opens `.epoch/m1_vfs_audit.jsonl` in append mode only if `<backing_root>/.epoch` already exists.
    pub fn open_if_epoch_dir_exists(backing_root: &Path) -> Self {
        Self::open_in_store_dir(&backing_root.join(".epoch"))
    }

    pub fn is_enabled(&self) -> bool {
        self.file.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn log_event(
        &self,
        op: &str,
        ino: u64,
        fh: Option<u64>,
        rel_path: &str,
        dst_rel_path: Option<&str>,
        attr: &ResolvedAttribution,
        byte_offset: Option<u64>,
        byte_len: Option<u64>,
    ) {
        self.log_event_with_aliases(
            op,
            ino,
            fh,
            rel_path,
            dst_rel_path,
            false,
            Vec::new(),
            attr,
            byte_offset,
            byte_len,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn log_event_with_aliases(
        &self,
        op: &str,
        ino: u64,
        fh: Option<u64>,
        rel_path: &str,
        dst_rel_path: Option<&str>,
        path_ambiguous: bool,
        candidate_paths: Vec<String>,
        attr: &ResolvedAttribution,
        byte_offset: Option<u64>,
        byte_len: Option<u64>,
    ) {
        let Some(ref mutex) = self.file else {
            return;
        };
        let record = VfsAuditRecord {
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            op: op.to_owned(),
            ino,
            fh,
            rel_path: rel_path.to_owned(),
            dst_rel_path: dst_rel_path.map(str::to_owned),
            path_ambiguous,
            candidate_paths,
            pid: attr.principal.pid,
            ppid: attr.principal.ppid,
            uid: attr.principal.uid,
            gid: attr.gid,
            comm: attr.principal.tool_exec.clone(),
            principal_id: attr.principal.principal_id.clone(),
            session_id: attr.principal.session_id.clone(),
            ancestry: attr.ancestry.clone(),
            byte_offset,
            byte_len,
            timestamp_ms: now_ms(),
        };
        if let Ok(mut line) = serde_json::to_vec(&record) {
            line.push(b'\n');
            if let Ok(mut f) = mutex.lock() {
                let _ = f.write_all(&line);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn parses_proc_stat_with_spaces_and_parentheses_in_comm() {
        let sample = "4242 (Web Content (1)) S 1001 4242 1001 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 4 0 987654 100 10";
        let info = parse_proc_stat_str(4242, sample).expect("parse stat");
        assert_eq!(info.pid, 4242);
        assert_eq!(info.comm, "Web Content (1)");
        assert_eq!(info.ppid, 1001);
        assert_eq!(info.starttime_ticks, 987654);
    }

    #[test]
    fn resolves_current_process_and_writes_jsonl_audit_when_epoch_dir_exists() {
        let dir = tempdir().unwrap();
        let disabled = VfsAuditLogger::open_if_epoch_dir_exists(dir.path());
        assert!(!disabled.is_enabled());

        std::fs::create_dir_all(dir.path().join(".epoch")).unwrap();
        let enabled = VfsAuditLogger::open_if_epoch_dir_exists(dir.path());
        assert!(enabled.is_enabled());

        let cache = ProcessAttributionCache::new();
        let pid = std::process::id();
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        let resolved = cache.resolve(pid, uid, gid);
        assert_eq!(resolved.principal.pid, pid);
        assert!(resolved.starttime_ticks > 0);
        assert!(!resolved.ancestry.is_empty());

        enabled.log_event(
            "open",
            2,
            Some(1),
            "src/lib.rs",
            None,
            &resolved,
            None,
            None,
        );
        let content =
            std::fs::read_to_string(dir.path().join(".epoch/m1_vfs_audit.jsonl")).unwrap();
        let rec: VfsAuditRecord = serde_json::from_str(content.trim()).unwrap();
        assert_eq!(rec.op, "open");
        assert_eq!(rec.pid, pid);
        assert_eq!(rec.rel_path, "src/lib.rs");
    }
}
