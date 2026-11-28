//! Day 3–4 (§7.1): `/proc` caller attribution probe (extended on Day 4 with mount-view/cgroup/subreaper).

use std::fs;
use std::path::Path;

use epochfs_core::model::{ActorId, EvidenceSource, SessionId, ToolContext, TrustLevel};

/// Parsed fields from `/proc/<pid>/stat`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcStatInfo {
    pub comm: String,
    pub ppid: u32,
}

/// Parses `(comm, ppid)` from the contents of `/proc/<pid>/stat`.
///
/// Uses the **last** `')'` in the line so `comm` values containing spaces or parentheses
/// (e.g. `"opt (test) 1"`) are extracted accurately.
#[must_use]
pub fn parse_proc_stat(raw: &str) -> Option<ProcStatInfo> {
    let open = raw.find('(')?;
    let close = raw.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = raw[open + 1..close].to_string();
    let rest = raw[close + 1..].trim_start();
    let mut fields = rest.split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<u32>().ok()?;
    Some(ProcStatInfo { comm, ppid })
}

fn exe_basename_from_path(exe_path: &Path) -> Option<String> {
    let name = exe_path.file_name()?.to_string_lossy();
    let cleaned = name.strip_suffix(" (deleted)").unwrap_or(&name);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned.to_string())
    }
}

/// Probes `/proc/<pid>/stat` and `/proc/<pid>/exe` to attribute a caller process.
///
/// Day 3 baseline returns `("user:local", "local", ToolContext, TrustLevel::L1, EvidenceSource::UntrackedUid)`.
#[must_use]
pub fn probe_caller(
    pid: u32,
    _uid: u32,
) -> (ActorId, SessionId, ToolContext, TrustLevel, EvidenceSource) {
    let mut ppid = 0u32;
    let mut comm: Option<String> = None;
    let mut exe_basename: Option<String> = None;

    if pid != 0 {
        if let Ok(raw) = fs::read_to_string(format!("/proc/{pid}/stat"))
            && let Some(parsed) = parse_proc_stat(&raw)
        {
            ppid = parsed.ppid;
            if !parsed.comm.is_empty() {
                comm = Some(parsed.comm);
            }
        }
        if let Ok(exe_path) = fs::read_link(format!("/proc/{pid}/exe")) {
            exe_basename = exe_basename_from_path(&exe_path);
        }
    }

    let resolved_name = exe_basename
        .or(comm)
        .unwrap_or_else(|| "unknown".to_string());

    let tool = ToolContext {
        tool_name: resolved_name.clone(),
        pid,
        ppid,
        exe_basename: resolved_name,
    };

    (
        ActorId::new("user:local"),
        SessionId::new("local"),
        tool,
        TrustLevel::L1,
        EvidenceSource::UntrackedUid,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_stat_handles_spaces_and_parens_in_comm() {
        let line = "4242 (opt (test) 1) R 1234 4242 1234 0 -1 4194304 10 0 0 0 1 0 0 0 20 0 1 0 100 1000 50";
        let info = parse_proc_stat(line).expect("should parse tricky comm");
        assert_eq!(info.comm, "opt (test) 1");
        assert_eq!(info.ppid, 1234);
    }

    #[test]
    fn parse_proc_stat_rejects_malformed_lines() {
        assert!(parse_proc_stat("").is_none());
        assert!(parse_proc_stat("42 no_parens R 1").is_none());
        assert!(parse_proc_stat("42 )backwards( R 1").is_none());
        assert!(parse_proc_stat("42 (app) R not_a_pid").is_none());
    }

    #[test]
    fn probe_caller_handles_zero_and_current_process() {
        let (actor, session, tool, trust, evidence) = probe_caller(0, 1000);
        assert_eq!(actor.as_str(), "user:local");
        assert_eq!(session.as_str(), "local");
        assert_eq!(tool.pid, 0);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);

        let pid = std::process::id();
        let (_, _, cur_tool, cur_trust, cur_evidence) = probe_caller(pid, 1000);
        assert_eq!(cur_tool.pid, pid);
        assert_ne!(cur_tool.ppid, 0);
        assert_ne!(cur_tool.exe_basename, "unknown");
        assert_eq!(cur_tool.tool_name, cur_tool.exe_basename);
        assert_eq!(cur_trust, TrustLevel::L1);
        assert_eq!(cur_evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn probe_caller_handles_missing_pid_gracefully() {
        let (_, _, tool, trust, evidence) = probe_caller(u32::MAX, 1000);
        assert_eq!(tool.pid, u32::MAX);
        assert_eq!(tool.ppid, 0);
        assert_eq!(tool.tool_name, "unknown");
        assert_eq!(tool.exe_basename, "unknown");
        assert_eq!(trust, TrustLevel::L1);
        assert_eq!(evidence, EvidenceSource::UntrackedUid);
    }

    #[test]
    fn exe_basename_strips_deleted_suffix() {
        assert_eq!(
            exe_basename_from_path(Path::new("/usr/bin/static_patcher (deleted)")).as_deref(),
            Some("static_patcher")
        );
        assert_eq!(
            exe_basename_from_path(Path::new("/tmp/mytool")).as_deref(),
            Some("mytool")
        );
    }
}
