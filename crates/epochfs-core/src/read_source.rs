//! Classifies how a process reads files: direct view, search, Git, or build and test.
//!
//! The answer comes from the reading process and its ancestors, so it is evidence and not proof.
//! Command lines are inspected in memory only; nothing but the resulting [`ReadSources`] bit is kept.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::attribution::{
    AGENT_SIGNATURES, MAX_LINEAGE_DEPTH, ProcessBasicInfo, ProcessInspector,
    classify_agent_process, cmdline_invokes_pytest, exe_basename_from_path,
};
use crate::model::{ReadSources, ToolContext};

const MEMO_TTL: Duration = Duration::from_secs(5);
const MEMO_CAPACITY: usize = 4096;

const GIT: &[&str] = &["git", "tig", "lazygit", "gitk", "jj"];
const SEARCH: &[&str] = &[
    "grep", "egrep", "fgrep", "zgrep", "ugrep", "ug", "rg", "ag", "ack", "find", "fd", "fdfind",
    "bfs",
];
const DIRECT: &[&str] = &[
    "cat",
    "tac",
    "head",
    "tail",
    "less",
    "more",
    "bat",
    "batcat",
    "nl",
    "sed",
    "awk",
    "gawk",
    "mawk",
    "cut",
    "sort",
    "uniq",
    "wc",
    "od",
    "xxd",
    "hexdump",
    "strings",
    "jq",
    "yq",
    "diff",
    "cmp",
    "cp",
    "tee",
    "ls",
    "tree",
    "stat",
    "file",
    "vi",
    "vim",
    "nvim",
    "nano",
    "emacs",
    "emacsclient",
    "hx",
    "micro",
    "patch",
];
const BUILD: &[&str] = &[
    "make",
    "gmake",
    "ninja",
    "cmake",
    "ctest",
    "meson",
    "bazel",
    "buck2",
    "gcc",
    "g++",
    "cc",
    "c++",
    "cc1",
    "cc1plus",
    "clang",
    "clang++",
    "clangd",
    "clang-tidy",
    "clang-format",
    "as",
    "ld",
    "ld.lld",
    "lld",
    "mold",
    "collect2",
    "cargo",
    "rustc",
    "rustdoc",
    "rustfmt",
    "clippy-driver",
    "rust-analyzer",
    "go",
    "gofmt",
    "gopls",
    "javac",
    "gradle",
    "mvn",
    "kotlinc",
    "scalac",
    "sbt",
    "swiftc",
    "zig",
    "dotnet",
    "msbuild",
    "tsc",
    "esbuild",
    "swc",
    "webpack",
    "vite",
    "rollup",
    "jest",
    "vitest",
    "mocha",
    "eslint",
    "prettier",
    "biome",
    "npm",
    "npx",
    "pnpm",
    "yarn",
    "pytest",
    "py.test",
    "mypy",
    "dmypy",
    "pyright",
    "ruff",
    "flake8",
    "pylint",
    "black",
    "isort",
    "tox",
    "nox",
    "unittest",
    "compileall",
];

/// What a single process is, before its ancestors are considered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    Git,
    Search,
    Build,
    Epochfs,
    Agent,
    Direct,
    /// Shells, interpreters running arbitrary scripts, and programs this module does not know.
    Neutral,
}

fn leaf(raw: &str) -> &str {
    raw.rsplit(['/', '\\']).next().unwrap_or(raw)
}

fn role_of_name(raw: &str) -> Role {
    let mut name = leaf(raw);
    for ext in [".exe", ".cmd", ".bat", ".py", ".js", ".mjs", ".cjs"] {
        name = name.strip_suffix(ext).unwrap_or(name);
    }
    // `gcc-13`, `clang-18`, `pytest-3`
    if let Some((stem, ver)) = name.rsplit_once('-')
        && !ver.is_empty()
        && ver.bytes().all(|b| b.is_ascii_digit() || b == b'.')
    {
        name = stem;
    }
    if name == "epochfs" {
        Role::Epochfs
    } else if GIT.contains(&name) || name.starts_with("git-") {
        Role::Git
    } else if SEARCH.contains(&name) {
        Role::Search
    } else if BUILD.contains(&name) || name.starts_with("cargo-") {
        Role::Build
    } else if DIRECT.contains(&name) {
        Role::Direct
    } else {
        Role::Neutral
    }
}

/// Whether attribution already recognized `tool` as a coding agent.
fn is_agent_tool(tool: &ToolContext) -> bool {
    AGENT_SIGNATURES.iter().any(|s| s.tool == tool.tool_name)
        || classify_agent_process(None, &tool.exe_basename, None, &[]).is_some()
}

/// Classifies by tool name alone; empty when the name does not settle it.
///
/// Used when the process has already exited or the platform cannot inspect it.
#[must_use]
pub fn sources_from_tool_name(tool: &ToolContext) -> ReadSources {
    if is_agent_tool(tool) {
        return ReadSources::DIRECT;
    }
    match role_of_name(&tool.tool_name) {
        Role::Git => ReadSources::GIT,
        Role::Search => ReadSources::SEARCH,
        Role::Build => ReadSources::BUILD,
        Role::Epochfs => ReadSources::EPOCHFS,
        Role::Direct => ReadSources::DIRECT,
        Role::Agent | Role::Neutral => ReadSources::UNKNOWN,
    }
}

fn exe_name(info: &ProcessBasicInfo) -> String {
    info.exe_path
        .as_deref()
        .and_then(exe_basename_from_path)
        .or_else(|| info.comm.clone())
        .unwrap_or_default()
}

fn role_of_process<I: ProcessInspector>(
    inspector: &I,
    pid: u32,
    name: &str,
    info: &ProcessBasicInfo,
    known_agent: bool,
) -> Role {
    let by_name = role_of_name(name);
    if by_name != Role::Neutral {
        return by_name;
    }
    // Interpreters, multi-call binaries, and agents that run a bundled search tool under their own
    // executable (`argv[0]` is then `rg` or `ugrep`) need the command line.
    let args = inspector.read_cmdline(pid);
    if let Some(arg0) = args.first() {
        let role = role_of_name(arg0);
        if role != Role::Neutral {
            return role;
        }
    }
    if args.get(1).is_some_and(|a| a == "--ripgrep") {
        return Role::Search;
    }
    if known_agent
        || classify_agent_process(info.exe_path.as_deref(), name, info.comm.as_deref(), &args)
            .is_some()
    {
        return Role::Agent;
    }
    if cmdline_invokes_pytest(&args) {
        return Role::Build;
    }
    if !(name.starts_with("python") || name.starts_with("pypy") || is_js_runtime(name)) {
        return Role::Neutral;
    }
    // `python -m mypy`, `node node_modules/.bin/jest`, `python /usr/bin/ruff`
    let mut rest = args.iter().skip(1);
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "-m" => return rest.next().map_or(Role::Neutral, |m| role_of_name(m)),
            "-c" | "-e" | "-" => return Role::Neutral,
            flag if flag.starts_with('-') => {}
            script => return role_of_name(script),
        }
    }
    Role::Neutral
}

fn is_js_runtime(name: &str) -> bool {
    matches!(name, "node" | "nodejs" | "bun" | "deno")
}

#[derive(Debug, Clone)]
struct Memo {
    starttime: u64,
    exe: String,
    role: Role,
    /// `GIT` or `BUILD` when this process or an ancestor is one, for what its children read.
    /// `None` until the ancestors have been walked.
    passes_on: Option<ReadSources>,
    at: Instant,
}

/// Per-process classification results, valid for one `(pid, starttime, executable)` and 5 seconds.
#[derive(Debug, Default)]
pub(crate) struct ReadSourceClassifier {
    memo: Mutex<HashMap<u32, Memo>>,
}

impl ReadSourceClassifier {
    /// Classifies reads by `tool.pid`. `live_starttime` is the start time already read for this
    /// request, which lets a repeated call answer without touching the process table.
    pub(crate) fn classify<I: ProcessInspector>(
        &self,
        inspector: &I,
        tool: &ToolContext,
        live_starttime: Option<u64>,
    ) -> ReadSources {
        if tool.pid == 0 {
            return sources_from_tool_name(tool);
        }
        if let Some(starttime) = live_starttime
            && let Some(memo) = self.get(tool.pid, starttime, &tool.exe_basename)
            && let Some(found) = verdict(memo.role, memo.passes_on)
        {
            return found;
        }
        let info = match live_starttime {
            // `tool` comes from the same look at the process as the start time.
            Some(starttime) => ProcessBasicInfo {
                comm: None,
                ppid: tool.ppid,
                starttime,
                exe_path: None,
            },
            None => match inspector.inspect_process(tool.pid) {
                Some(info) if exe_name(&info) == tool.exe_basename => info,
                // The process has exited or exec'ed since, or the pid was reused.
                _ => return sources_from_tool_name(tool),
            },
        };
        let name = tool.exe_basename.clone();
        let memo = self.describe(inspector, tool.pid, &name, &info, is_agent_tool(tool));
        if let Some(found) = verdict(memo.role, memo.passes_on) {
            return found;
        }
        let inherited = self.inherited(inspector, tool.pid, name, info, memo.role);
        verdict(memo.role, Some(inherited)).unwrap_or_default()
    }

    fn get(&self, pid: u32, starttime: u64, exe: &str) -> Option<Memo> {
        let memo = self.memo.lock().unwrap_or_else(|e| e.into_inner());
        memo.get(&pid)
            .filter(|m| m.starttime == starttime && m.exe == exe && m.at.elapsed() <= MEMO_TTL)
            .cloned()
    }

    fn put(&self, pid: u32, entry: Memo) {
        let mut memo = self.memo.lock().unwrap_or_else(|e| e.into_inner());
        if memo.len() >= MEMO_CAPACITY {
            memo.clear();
        }
        memo.insert(pid, entry);
    }

    fn describe<I: ProcessInspector>(
        &self,
        inspector: &I,
        pid: u32,
        name: &str,
        info: &ProcessBasicInfo,
        known_agent: bool,
    ) -> Memo {
        if let Some(memo) = self.get(pid, info.starttime, name) {
            return memo;
        }
        let role = role_of_process(inspector, pid, name, info, known_agent);
        let memo = Memo {
            starttime: info.starttime,
            exe: name.to_owned(),
            role,
            passes_on: match role {
                Role::Git => Some(ReadSources::GIT),
                Role::Build => Some(ReadSources::BUILD),
                // The agent, or `epochfs run`, starts the work: what is above it is irrelevant.
                Role::Agent | Role::Epochfs => Some(ReadSources::UNKNOWN),
                Role::Search | Role::Direct | Role::Neutral => None,
            },
            at: Instant::now(),
        };
        self.put(pid, memo.clone());
        memo
    }

    /// Finds the nearest Git or build process above `pid`, remembering the answer on the way.
    fn inherited<I: ProcessInspector>(
        &self,
        inspector: &I,
        pid: u32,
        name: String,
        info: ProcessBasicInfo,
        role: Role,
    ) -> ReadSources {
        let mut walked = vec![(pid, info.starttime, name, role)];
        let mut visited = HashSet::from([pid]);
        let mut cur = info.ppid;
        let mut found = ReadSources::UNKNOWN;
        while cur > 1 && walked.len() < MAX_LINEAGE_DEPTH && visited.insert(cur) {
            let Some(info) = inspector.inspect_process(cur) else {
                break;
            };
            let name = exe_name(&info);
            let memo = self.describe(inspector, cur, &name, &info, false);
            if let Some(sources) = memo.passes_on {
                found = sources;
                break;
            }
            walked.push((cur, info.starttime, name, memo.role));
            cur = info.ppid;
        }
        let at = Instant::now();
        for (pid, starttime, exe, role) in walked {
            self.put(
                pid,
                Memo {
                    starttime,
                    exe,
                    role,
                    passes_on: Some(found),
                    at,
                },
            );
        }
        found
    }
}

/// Combines a process's own role with what it inherits; `None` when the ancestors are still needed.
fn verdict(role: Role, inherited: Option<ReadSources>) -> Option<ReadSources> {
    let or = |own: ReadSources| inherited.map(|i| if i.is_unknown() { own } else { i });
    match role {
        Role::Git => Some(ReadSources::GIT),
        Role::Search => Some(ReadSources::SEARCH),
        Role::Build => Some(ReadSources::BUILD),
        Role::Epochfs => Some(ReadSources::EPOCHFS),
        Role::Agent => Some(ReadSources::DIRECT),
        Role::Direct => or(ReadSources::DIRECT),
        Role::Neutral => or(ReadSources::OTHER),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Default)]
    struct Procs {
        /// pid -> (ppid, executable, argv)
        table: HashMap<u32, (u32, &'static str, Vec<&'static str>)>,
        inspected: AtomicUsize,
    }

    impl ProcessInspector for Procs {
        fn inspect_process(&self, pid: u32) -> Option<ProcessBasicInfo> {
            self.inspected.fetch_add(1, Ordering::Relaxed);
            let (ppid, exe, _) = self.table.get(&pid)?;
            Some(ProcessBasicInfo {
                comm: None,
                ppid: *ppid,
                starttime: u64::from(pid) * 10,
                exe_path: Some(PathBuf::from(exe)),
            })
        }
        fn read_cmdline(&self, pid: u32) -> Vec<String> {
            self.table
                .get(&pid)
                .map(|p| p.2.iter().map(|s| (*s).to_string()).collect())
                .unwrap_or_default()
        }
        fn read_cgroup_v2_scope(&self, _: u32) -> Option<String> {
            None
        }
        fn read_session_token(&self, _: u32) -> Option<String> {
            None
        }
    }

    fn tool(pid: u32, exe: &str) -> ToolContext {
        ToolContext {
            tool_name: exe.to_string(),
            pid,
            ppid: 0,
            exe_basename: exe.to_string(),
        }
    }

    #[test]
    fn classifies_own_command_line_and_ancestors() {
        let procs = Procs {
            table: HashMap::from([
                // An agent started from a build tool: the build tool is not why it reads.
                (5, (1, "/usr/bin/make", vec!["make"])),
                (10, (5, "/opt/claude", vec!["claude"])),
                (11, (10, "/bin/bash", vec!["bash", "-c", "x"])),
                (12, (11, "/usr/bin/git", vec!["git", "status"])),
                (13, (11, "/usr/bin/sed", vec!["sed", "-n", "1p"])),
                (
                    14,
                    (11, "/usr/bin/python3.12", vec!["python3", "-m", "pytest"]),
                ),
                (15, (14, "/bin/sh", vec!["sh", "-c", "cat x"])),
                (16, (15, "/usr/bin/cat", vec!["cat", "x"])),
                (17, (11, "/opt/claude", vec!["ugrep", "x"])),
                (18, (11, "/opt/claude", vec!["claude", "--ripgrep", "x"])),
                (19, (11, "/usr/bin/python3.12", vec!["python3", "edit.py"])),
                (
                    20,
                    (11, "/usr/bin/node", vec!["node", "node_modules/.bin/jest"]),
                ),
                (21, (12, "/usr/bin/less", vec!["less"])),
                (22, (11, "/usr/bin/coreutils", vec!["head", "x"])),
                (
                    23,
                    (11, "/usr/bin/python3.12", vec!["python3", "-c", "pytest"]),
                ),
                (24, (11, "/usr/bin/gcc-13", vec!["gcc-13"])),
                (25, (24, "/w/target/debug/deps/app-0123", vec!["app"])),
            ]),
            ..Default::default()
        };
        let classifier = ReadSourceClassifier::default();
        for (pid, exe, want) in [
            (10, "claude", ReadSources::DIRECT),
            (12, "git", ReadSources::GIT),
            (13, "sed", ReadSources::DIRECT),
            (14, "python3.12", ReadSources::BUILD),
            (16, "cat", ReadSources::BUILD),
            (17, "claude", ReadSources::SEARCH),
            (18, "claude", ReadSources::SEARCH),
            (19, "python3.12", ReadSources::OTHER),
            (20, "node", ReadSources::BUILD),
            (21, "less", ReadSources::GIT),
            (22, "coreutils", ReadSources::DIRECT),
            (23, "python3.12", ReadSources::OTHER),
            (25, "app-0123", ReadSources::BUILD),
        ] {
            let tool = tool(pid, exe);
            assert_eq!(classifier.classify(&procs, &tool, None), want, "{exe}");
            // The remembered answer needs no further look at the process table.
            let before = procs.inspected.load(Ordering::Relaxed);
            let again = classifier.classify(&procs, &tool, Some(u64::from(pid) * 10));
            assert_eq!(again, want, "{exe} again");
            assert_eq!(procs.inspected.load(Ordering::Relaxed), before, "{exe}");
        }
    }

    #[test]
    fn reused_pid_exec_and_exit_do_not_use_a_stale_answer() {
        let mut procs = Procs::default();
        procs.table.insert(7, (1, "/usr/bin/git", vec!["git"]));
        let classifier = ReadSourceClassifier::default();
        let git = tool(7, "git");
        assert_eq!(classifier.classify(&procs, &git, None), ReadSources::GIT);

        // Same pid, other executable: the caller's name decides, not the new process.
        procs.table.insert(7, (1, "/bin/cat", vec!["cat"]));
        let cat = tool(7, "cat");
        assert_eq!(
            classifier.classify(&procs, &cat, Some(70)),
            ReadSources::DIRECT
        );
        assert_eq!(classifier.classify(&procs, &git, None), ReadSources::GIT);

        procs.table.clear();
        assert_eq!(
            classifier.classify(&procs, &tool(8, "rg"), None),
            ReadSources::SEARCH
        );
        assert_eq!(
            classifier.classify(&procs, &tool(8, "python3"), None),
            ReadSources::UNKNOWN
        );
    }
}
