//! core integration tests: `.git` protected passthrough invariants
//! (`O_EXCL`, `0444` loose objects, atomic renames, zero CAS writes, zero conflict sidecars) and
//! `GitTransition` milestone anchoring across `commit`, `switch`, `rebase`, `reset`, and `merge`.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::intercept::{
    InterceptConfig, SharedInterceptRuntime, ViewSessionCore, errno, open_flags,
};
use epochfs_core::model::{
    ActorId, BranchId, EvidenceSource, OpKind, Result as CoreResult, SessionId, ToolContext,
    TrustLevel, WorkspaceEvent,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::version::HistoryFilterExt;
use epochfs_core::wal_meta::{Journal, MetaDb};
use tempfile::TempDir;

struct TestProbe;

impl AttributionProbe for TestProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        let (actor, session, tool_name) = match view_id {
            "agent-view" => ("agent:antigravity", "agy-s2", "antigravity"),
            other => ("user:local", other, "git"),
        };
        Ok(AttributedIdentity {
            actor_id: ActorId::new(actor),
            session_id: SessionId::new(session),
            tool: ToolContext {
                tool_name: tool_name.to_string(),
                pid,
                ppid: 1,
                exe_basename: tool_name.to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

fn setup_runtime(
    init_lower: impl FnOnce(&Path),
) -> (TempDir, PathBuf, PathBuf, Arc<SharedInterceptRuntime>) {
    let dir = TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();
    init_lower(&lower_dir);

    let (journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: BranchId::new("main"),
            coalesce_window: Duration::from_millis(10),
        },
        Arc::new(TestProbe),
    )
    .unwrap();
    (dir, state_dir, lower_dir, shared)
}

fn count_files_recursive(root: &Path) -> usize {
    if !root.exists() {
        return 0;
    }
    let mut total = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let ft = entry.file_type().unwrap();
            if ft.is_dir() {
                stack.push(entry.path());
            } else if ft.is_file() {
                total += 1;
            }
        }
    }
    total
}

fn has_conflict_sidecar(root: &Path) -> bool {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.contains(".epochfs-conflict.") {
                return true;
            }
            if entry.file_type().unwrap().is_dir() {
                stack.push(entry.path());
            }
        }
    }
    false
}

fn lookup_or_mkdir_path(view: &mut ViewSessionCore, pid: u32, rel_dir: &Path) -> u64 {
    let mut cur = ROOT_INODE_ID;
    for comp in rel_dir.components() {
        let name = comp.as_os_str();
        cur = match view.lookup_op(cur, name) {
            Ok(attr) => attr.ino,
            Err(e) if e == errno::ENOENT => {
                view.mkdir_op(pid, 1000, cur, name, 0o755, 0).unwrap().ino
            }
            Err(e) => panic!("lookup_op({name:?}) failed: {e}"),
        };
    }
    cur
}

fn vfs_write_file_mode(
    view: &mut ViewSessionCore,
    pid: u32,
    rel: &Path,
    bytes: &[u8],
    mode: u32,
    flags: i32,
) -> u64 {
    let parent_ino = rel
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
    let name = rel.file_name().unwrap();
    let (attr, fh, _) = view
        .create_file(pid, 1000, parent_ino, name, mode, 0, flags)
        .unwrap();
    if !bytes.is_empty() {
        view.write_handle(pid, fh, 0, bytes).unwrap();
    }
    view.release_handle(pid, 1000, fh).unwrap();
    attr.ino
}

fn vfs_atomic_write_via_lock(
    view: &mut ViewSessionCore,
    pid: u32,
    target_rel: &Path,
    bytes: &[u8],
) {
    let mut lock_os = target_rel.as_os_str().to_os_string();
    lock_os.push(".lock");
    let lock_rel = PathBuf::from(lock_os);
    vfs_write_file_mode(
        view,
        pid,
        &lock_rel,
        bytes,
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
    );
    let old_parent = lock_rel
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
    let new_parent = target_rel
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
    view.rename_op(
        pid,
        1000,
        old_parent,
        lock_rel.file_name().unwrap(),
        new_parent,
        target_rel.file_name().unwrap(),
        0,
    )
    .unwrap();
}

fn vfs_unlink(view: &mut ViewSessionCore, pid: u32, rel: &Path) {
    let parent = rel
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
    view.remove_entry_op(pid, 1000, parent, rel.file_name().unwrap(), false)
        .unwrap();
}

fn vfs_rmdir_recursive(view: &mut ViewSessionCore, pid: u32, abs_root: &Path, rel_dir: &Path) {
    let abs_dir = abs_root.join(rel_dir);
    if !abs_dir.exists() {
        return;
    }
    for entry in fs::read_dir(&abs_dir).unwrap() {
        let entry = entry.unwrap();
        let child_rel = rel_dir.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            vfs_rmdir_recursive(view, pid, abs_root, &child_rel);
        } else {
            vfs_unlink(view, pid, &child_rel);
        }
    }
    let parent = rel_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
    view.remove_entry_op(pid, 1000, parent, rel_dir.file_name().unwrap(), true)
        .unwrap();
}

#[derive(Clone)]
struct TreeEntrySnapshot {
    is_dir: bool,
    bytes: Vec<u8>,
    mode: u32,
}

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, TreeEntrySnapshot> {
    let mut out = BTreeMap::new();
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        let abs = if rel.as_os_str().is_empty() {
            root.to_path_buf()
        } else {
            root.join(&rel)
        };
        for entry in fs::read_dir(&abs).unwrap() {
            let entry = entry.unwrap();
            let child_rel = rel.join(entry.file_name());
            let meta = fs::symlink_metadata(entry.path()).unwrap();
            #[cfg(unix)]
            let mode = {
                use std::os::unix::fs::MetadataExt;
                meta.mode() & 0o7777
            };
            #[cfg(not(unix))]
            let mode = if meta.is_dir() {
                0o755
            } else if meta.permissions().readonly() {
                0o444
            } else {
                0o644
            };
            if meta.is_dir() {
                out.insert(
                    child_rel.clone(),
                    TreeEntrySnapshot {
                        is_dir: true,
                        bytes: Vec::new(),
                        mode,
                    },
                );
                stack.push(child_rel);
            } else if meta.is_file() {
                out.insert(
                    child_rel,
                    TreeEntrySnapshot {
                        is_dir: false,
                        bytes: fs::read(entry.path()).unwrap(),
                        mode,
                    },
                );
            }
        }
    }
    out
}

fn rel_slash(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

/// Applies the exact delta from `prev_snap` to `next_snap` onto `lower_dir` exclusively through
/// `ViewSessionCore` VFS operations, using `.lock` -> target atomic renames for `.git` refs/HEAD.
fn apply_snapshot_delta_via_vfs(
    view: &mut ViewSessionCore,
    pid: u32,
    lower_dir: &Path,
    prev_snap: &BTreeMap<PathBuf, TreeEntrySnapshot>,
    next_snap: &BTreeMap<PathBuf, TreeEntrySnapshot>,
) {
    let packed_key = Path::new(".git").join("packed-refs");
    // 1. Write .git/packed-refs before removing loose refs (matching real `git pack-refs`),
    // and remove other deleted files first.
    if let Some(packed_entry) = next_snap.get(&packed_key) {
        let should_write_packed = prev_snap
            .get(&packed_key)
            .is_none_or(|old| old.is_dir || old.bytes != packed_entry.bytes);
        if should_write_packed {
            vfs_atomic_write_via_lock(
                view,
                pid,
                &packed_key,
                &packed_entry.bytes,
            );
        }
    }

    let mut removed_files: Vec<&PathBuf> = prev_snap
        .iter()
        .filter(|(p, e)| !e.is_dir && !next_snap.contains_key(*p))
        .map(|(p, _)| p)
        .collect();
    removed_files.sort();
    for p in removed_files {
        vfs_unlink(view, pid, p);
    }

    // 2. Remove deleted directories (deepest first), deferring .git/rebase-merge and
    // .git/rebase-apply until after ref/HEAD updates just like real `git rebase`.
    let mut removed_dirs: Vec<&PathBuf> = prev_snap
        .iter()
        .filter(|(p, e)| e.is_dir && !next_snap.contains_key(*p))
        .map(|(p, _)| p)
        .collect();
    removed_dirs.sort_by_key(|a| std::cmp::Reverse(a.components().count()));
    let mut deferred_rebase_dirs = Vec::new();
    for d in removed_dirs {
        let s = rel_slash(d);
        if s == ".git/rebase-merge" || s == ".git/rebase-apply" {
            deferred_rebase_dirs.push(d);
            continue;
        }
        let parent = d
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
        view.remove_entry_op(pid, 1000, parent, d.file_name().unwrap(), true)
            .unwrap();
    }

    // 3. Create new directories (shallowest first).
    let mut added_dirs: Vec<&PathBuf> = next_snap
        .iter()
        .filter(|(p, e)| e.is_dir && !prev_snap.contains_key(*p))
        .map(|(p, _)| p)
        .collect();
    added_dirs.sort_by_key(|a| a.components().count());
    for d in added_dirs {
        lookup_or_mkdir_path(view, pid, d);
    }

    // 4. Write/update regular files (logs/objects/index first, refs/HEAD last just like real git;
    // .git/packed-refs was already written before loose-ref deletions).
    let mut files_to_write: Vec<(&PathBuf, &TreeEntrySnapshot)> = next_snap
        .iter()
        .filter(|(p, e)| {
            !e.is_dir
                && p.as_path() != packed_key.as_path()
                && prev_snap
                    .get(*p)
                    .is_none_or(|old| old.is_dir || old.bytes != e.bytes)
        })
        .collect();
    files_to_write.sort_by_key(|(p, _)| {
        let s = rel_slash(p);
        if s == ".git/HEAD" {
            2u8
        } else if s.starts_with(".git/refs/heads/") {
            1u8
        } else {
            0u8
        }
    });

    for (p, entry) in files_to_write {
        let s = rel_slash(p);
        if s == ".git/HEAD"
            || s == ".git/packed-refs"
            || s == ".git/ORIG_HEAD"
            || s.starts_with(".git/refs/heads/")
        {
            vfs_atomic_write_via_lock(view, pid, p, &entry.bytes);
        } else {
            vfs_write_file_mode(
                view,
                pid,
                p,
                &entry.bytes,
                entry.mode,
                open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
            );
        }
    }

    // 5. Remove deferred rebase state directories last, matching real `git rebase`.
    for d in deferred_rebase_dirs {
        let parent = d
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map_or(ROOT_INODE_ID, |p| lookup_or_mkdir_path(view, pid, p));
        view.remove_entry_op(pid, 1000, parent, d.file_name().unwrap(), true)
            .unwrap();
    }

    // Sanity check: lower_dir matches next_snap.
    assert_eq!(snapshot_tree(lower_dir).len(), next_snap.len());
}

fn run_git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(["-c", "core.autocrlf=false"])
        .args(args)
        .current_dir(repo)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.com")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.com")
        .output()
        .expect("git command should execute");
    assert!(
        out.status.success(),
        "git {:?} failed (rc={:?}): stdout={}, stderr={}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn query_all_events(state_dir: &Path, shared: &SharedInterceptRuntime) -> Vec<WorkspaceEvent> {
    shared.flush_coalescer().unwrap();
    let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
    let mut events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".to_string()),
            ..Default::default()
        })
        .unwrap();
    events.sort_by_key(|e| e.seq);
    events
}

#[test]
fn git_protected_passthrough_invariants() {
    let (_dir, state_dir, lower_dir, shared) = setup_runtime(|lower| {
        fs::create_dir_all(lower.join(".git/objects")).unwrap();
        fs::create_dir_all(lower.join(".git/refs/heads")).unwrap();
        fs::write(lower.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    });

    let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "user-view");
    let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agent-view");

    // 1. O_EXCL lock semantics on .git/index.lock
    let git_dir_ino = view_a
        .lookup_op(ROOT_INODE_ID, OsStr::new(".git"))
        .unwrap()
        .ino;
    let (lock_attr, lock_fh, _) = view_a
        .create_file(
            101,
            1000,
            git_dir_ino,
            OsStr::new("index.lock"),
            0o644,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap();
    assert!(lock_attr.ino > ROOT_INODE_ID);
    let err = view_b
        .create_file(
            202,
            1000,
            git_dir_ino,
            OsStr::new("index.lock"),
            0o644,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap_err();
    assert_eq!(err, errno::EEXIST, "O_EXCL must fail when lock exists");
    view_a
        .write_handle(101, lock_fh, 0, b"lock-payload")
        .unwrap();
    view_a.release_handle(101, 1000, lock_fh).unwrap();

    // Concurrent open/write of another non-relevant .git file never generates conflict sidecars.
    vfs_write_file_mode(
        &mut view_b,
        202,
        Path::new(".git/COMMIT_EDITMSG"),
        b"msg\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );
    view_a
        .rename_op(
            101,
            1000,
            git_dir_ino,
            OsStr::new("index.lock"),
            git_dir_ino,
            OsStr::new("index"),
            0,
        )
        .unwrap();

    // 2. Loose object creation preserves 0444 mode and atomic rename
    let obj_dir_ino = lookup_or_mkdir_path(&mut view_a, 101, Path::new(".git/objects/ab"));
    let (_, tmp_fh, _) = view_a
        .create_file(
            101,
            1000,
            obj_dir_ino,
            OsStr::new("tmp_obj_123"),
            0o444,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
        )
        .unwrap();
    view_a
        .write_handle(101, tmp_fh, 0, b"compressed-obj")
        .unwrap();
    view_a.release_handle(101, 1000, tmp_fh).unwrap();
    view_a
        .rename_op(
            101,
            1000,
            obj_dir_ino,
            OsStr::new("tmp_obj_123"),
            obj_dir_ino,
            OsStr::new("cdef0123"),
            0,
        )
        .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let obj_mode = fs::symlink_metadata(lower_dir.join(".git/objects/ab/cdef0123"))
            .unwrap()
            .mode()
            & 0o777;
        assert_eq!(obj_mode, 0o444, "loose git object must remain 0444");
    }
    assert_eq!(
        fs::read(lower_dir.join(".git/objects/ab/cdef0123")).unwrap(),
        b"compressed-obj"
    );

    // 3. Zero CAS writes and zero sidecars for all .git/** ops, and zero spurious GitTransition.
    assert_eq!(count_files_recursive(shared.cas().cas_dir()), 0);
    assert!(!has_conflict_sidecar(&lower_dir));

    let events = query_all_events(&state_dir, &shared);
    assert!(
        events.is_empty(),
        "non-relevant .git ops must emit no events, got: {events:?}"
    );

    // 4. Tracked file still writes to CAS normally.
    vfs_write_file_mode(
        &mut view_a,
        101,
        Path::new("tracked.txt"),
        b"hello\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_EXCL,
    );
    assert!(count_files_recursive(shared.cas().cas_dir()) > 0);
    assert!(!has_conflict_sidecar(&lower_dir));
}

#[test]
fn direct_io_rename_rebase_deferral_and_multiview_dedup() {
    let sha1 = "1111111111111111111111111111111111111111";
    let sha2 = "2222222222222222222222222222222222222222";
    let sha3 = "3333333333333333333333333333333333333333";

    let (_dir, state_dir, lower_dir, shared) = setup_runtime(|lower| {
        fs::create_dir_all(lower.join(".git/refs/heads")).unwrap();
        fs::create_dir_all(lower.join(".git/logs")).unwrap();
        fs::write(lower.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(lower.join(".git/refs/heads/main"), format!("{sha1}\n")).unwrap();
    });

    let mut view_a = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "user-view");
    let mut view_b = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agent-view");

    // 1. Direct open + write + flush + release on .git/refs/heads/main (no double emit on release)
    let heads_ino = lookup_or_mkdir_path(&mut view_a, 100, Path::new(".git/refs/heads"));
    let main_ino = view_a.lookup_op(heads_ino, OsStr::new("main")).unwrap().ino;
    fs::write(
        lower_dir.join(".git/logs/HEAD"),
        format!("{sha1} {sha2} User <u@e.com> 1700000000 +0000\tcommit: c2\n"),
    )
    .unwrap();
    let (fh, _) = view_a
        .open_existing(
            101,
            1000,
            main_ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    view_a
        .write_handle(101, fh, 0, format!("{sha2}\n").as_bytes())
        .unwrap();
    view_a.flush_handle(101, 1000, fh).unwrap();
    view_a.release_handle(101, 1000, fh).unwrap();

    // 2. Rename .git/HEAD.lock -> .git/HEAD via view_b attributes GitTransition to agent-view.
    vfs_write_file_mode(
        &mut view_b,
        202,
        Path::new(".git/refs/heads/feat"),
        format!("{sha2}\n").as_bytes(),
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );
    fs::write(
        lower_dir.join(".git/logs/HEAD"),
        format!("{sha2} {sha2} Agent <a@e.com> 1700000001 +0000\tswitch: moving to feat\n"),
    )
    .unwrap();
    vfs_atomic_write_via_lock(
        &mut view_b,
        202,
        Path::new(".git/HEAD"),
        b"ref: refs/heads/feat\n",
    );

    // 3. Rebase deferral via VFS: mkdir .git/rebase-merge, intermediate updates, rmdir .git/rebase-merge
    lookup_or_mkdir_path(&mut view_a, 101, Path::new(".git/rebase-merge"));
    vfs_atomic_write_via_lock(
        &mut view_a,
        101,
        Path::new(".git/HEAD"),
        format!("{sha1}\n").as_bytes(),
    );
    vfs_atomic_write_via_lock(
        &mut view_a,
        101,
        Path::new(".git/refs/heads/feat"),
        format!("{sha3}\n").as_bytes(),
    );
    vfs_atomic_write_via_lock(
        &mut view_a,
        101,
        Path::new(".git/HEAD"),
        b"ref: refs/heads/feat\n",
    );
    assert_eq!(
        query_all_events(&state_dir, &shared)
            .iter()
            .filter(|e| e.op == OpKind::GitTransition)
            .count(),
        2,
        "intermediate rebase mutations must not emit GitTransition"
    );
    vfs_rmdir_recursive(&mut view_a, 101, &lower_dir, Path::new(".git/rebase-merge"));

    // 4. Concurrent observe_git_change calls across two threads/views only emit once.
    fs::write(lower_dir.join(".git/refs/heads/feat"), format!("{sha1}\n")).unwrap();
    fs::write(
        lower_dir.join(".git/logs/HEAD"),
        format!("{sha3} {sha1} User <u@e.com> 1700000002 +0000\treset: moving to HEAD~1\n"),
    )
    .unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let s1 = Arc::clone(&shared);
    let b1 = Arc::clone(&barrier);
    let t1 = thread::spawn(move || {
        b1.wait();
        let ident = s1.resolve_caller("user-view", 101, 1000);
        s1.observe_git_change(ident, false).unwrap();
    });
    let s2 = Arc::clone(&shared);
    let b2 = Arc::clone(&barrier);
    let t2 = thread::spawn(move || {
        b2.wait();
        let ident = s2.resolve_caller("agent-view", 202, 1000);
        s2.observe_git_change(ident, false).unwrap();
    });
    t1.join().unwrap();
    t2.join().unwrap();

    let transitions: Vec<WorkspaceEvent> = query_all_events(&state_dir, &shared)
        .into_iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(transitions.len(), 4);

    assert_eq!(transitions[0].rel_path.as_str(), ".git/HEAD");
    assert_eq!(transitions[0].meta.git_head_before.as_deref(), Some(sha1));
    assert_eq!(transitions[0].meta.git_head_after.as_deref(), Some(sha2));
    assert_eq!(
        transitions[0].meta.audit_reason.as_deref(),
        Some("git_op=Commit;branch_before=main;branch_after=main")
    );
    assert_eq!(transitions[0].actor_id.as_str(), "user:local");

    assert_eq!(transitions[1].meta.git_head_before.as_deref(), Some(sha2));
    assert_eq!(transitions[1].meta.git_head_after.as_deref(), Some(sha2));
    assert_eq!(
        transitions[1].meta.audit_reason.as_deref(),
        Some("git_op=Switch;branch_before=main;branch_after=feat")
    );
    assert_eq!(transitions[1].actor_id.as_str(), "agent:antigravity");
    assert_eq!(transitions[1].session_id.as_str(), "agy-s2");

    assert_eq!(transitions[2].meta.git_head_before.as_deref(), Some(sha2));
    assert_eq!(transitions[2].meta.git_head_after.as_deref(), Some(sha3));
    assert_eq!(
        transitions[2].meta.audit_reason.as_deref(),
        Some("git_op=Rebase;branch_before=feat;branch_after=feat")
    );

    assert_eq!(transitions[3].meta.git_head_before.as_deref(), Some(sha3));
    assert_eq!(transitions[3].meta.git_head_after.as_deref(), Some(sha1));
    assert_eq!(
        transitions[3].meta.audit_reason.as_deref(),
        Some("git_op=Reset;branch_before=feat;branch_after=feat")
    );

    // 5. Read-only open + release on .git/HEAD emits nothing; fsync on dirty handle emits once.
    let git_ino = view_a
        .lookup_op(ROOT_INODE_ID, OsStr::new(".git"))
        .unwrap()
        .ino;
    let head_ino = view_a.lookup_op(git_ino, OsStr::new("HEAD")).unwrap().ino;
    let (ro_fh, _) = view_a
        .open_existing(101, 1000, head_ino, open_flags::O_RDONLY)
        .unwrap();
    view_a.release_handle(101, 1000, ro_fh).unwrap();
    assert_eq!(
        query_all_events(&state_dir, &shared)
            .into_iter()
            .filter(|e| e.op == OpKind::GitTransition)
            .count(),
        4
    );

    // Clear reflog before testing raw O_TRUNC + fsync detach fallback -> Switch.
    fs::remove_file(lower_dir.join(".git/logs/HEAD")).unwrap();
    let (rw_fh, _) = view_a
        .open_existing(
            101,
            1000,
            head_ino,
            open_flags::O_RDWR | open_flags::O_TRUNC,
        )
        .unwrap();
    view_a
        .write_handle(101, rw_fh, 0, format!("{sha1}\n").as_bytes())
        .unwrap();
    view_a.fsync_handle(101, 1000, rw_fh, false).unwrap();
    view_a.release_handle(101, 1000, rw_fh).unwrap();
    let after_fsync: Vec<WorkspaceEvent> = query_all_events(&state_dir, &shared)
        .into_iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(after_fsync.len(), 5);
    assert_eq!(
        after_fsync[4].meta.audit_reason.as_deref(),
        Some("git_op=Switch;branch_before=feat;branch_after=detached")
    );
}

#[test]
fn real_git_workflow_init_commit_switch_rebase_reset_and_fsck() {
    let shadow_dir = TempDir::new().unwrap();
    let shadow = shadow_dir.path();
    let (_dir, state_dir, lower_dir, shared) = setup_runtime(|_| {});
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "user-view");
    let mut prev_snap = snapshot_tree(shadow);

    let sync_step = |view: &mut ViewSessionCore,
                     prev: &mut BTreeMap<PathBuf, TreeEntrySnapshot>| {
        let next = snapshot_tree(shadow);
        apply_snapshot_delta_via_vfs(view, 501, &lower_dir, prev, &next);
        *prev = next;
    };

    // 1. git init -b main (no spurious GitTransition)
    run_git(shadow, &["init", "-b", "main"]);
    sync_step(&mut view, &mut prev_snap);
    assert!(
        query_all_events(&state_dir, &shared)
            .iter()
            .all(|e| e.op != OpKind::GitTransition),
        "git init alone must not emit GitTransition"
    );

    // 2. commit (initial) on main
    fs::write(shadow.join("app.txt"), "v1\n").unwrap();
    run_git(shadow, &["add", "app.txt"]);
    run_git(shadow, &["commit", "-m", "c1"]);
    let sha_c1 = run_git(shadow, &["rev-parse", "HEAD"]);
    sync_step(&mut view, &mut prev_snap);

    // 3. switch -c feat
    run_git(shadow, &["switch", "-c", "feat"]);
    sync_step(&mut view, &mut prev_snap);

    // 4. commit on feat
    fs::write(shadow.join("feat.txt"), "feat1\n").unwrap();
    run_git(shadow, &["add", "feat.txt"]);
    run_git(shadow, &["commit", "-m", "f1"]);
    let sha_f1 = run_git(shadow, &["rev-parse", "HEAD"]);
    sync_step(&mut view, &mut prev_snap);

    // 5. switch main
    run_git(shadow, &["switch", "main"]);
    sync_step(&mut view, &mut prev_snap);

    // 6. commit on main
    fs::write(shadow.join("app.txt"), "v2\n").unwrap();
    run_git(shadow, &["add", "app.txt"]);
    run_git(shadow, &["commit", "-m", "c2"]);
    let sha_c2 = run_git(shadow, &["rev-parse", "HEAD"]);
    sync_step(&mut view, &mut prev_snap);

    // 7. switch feat
    run_git(shadow, &["switch", "feat"]);
    sync_step(&mut view, &mut prev_snap);

    // 8. rebase main (first simulate intermediate rebase-merge in progress, then final completion)
    lookup_or_mkdir_path(&mut view, 501, Path::new(".git/rebase-merge"));
    vfs_atomic_write_via_lock(
        &mut view,
        501,
        Path::new(".git/HEAD"),
        format!("{sha_c2}\n").as_bytes(),
    );
    // Keep prev_snap aware of .git/rebase-merge and detached HEAD so sync_step removes rebase-merge cleanly.
    prev_snap = snapshot_tree(&lower_dir);
    run_git(shadow, &["rebase", "main"]);
    let sha_f1_rebased = run_git(shadow, &["rev-parse", "HEAD"]);
    assert_ne!(sha_f1_rebased, sha_f1);
    sync_step(&mut view, &mut prev_snap);

    // 9. switch main
    run_git(shadow, &["switch", "main"]);
    sync_step(&mut view, &mut prev_snap);

    // 10. reset --hard HEAD~1
    run_git(shadow, &["reset", "--hard", "HEAD~1"]);
    sync_step(&mut view, &mut prev_snap);

    // 11. Verify git fsck --full on lower_dir passes cleanly with zero errors/broken/missing
    let fsck = Command::new("git")
        .args(["fsck", "--full"])
        .current_dir(&lower_dir)
        .output()
        .unwrap();
    let fsck_out = format!(
        "{}{}",
        String::from_utf8_lossy(&fsck.stdout),
        String::from_utf8_lossy(&fsck.stderr)
    );
    assert!(fsck.status.success(), "git fsck --full failed: {fsck_out}");
    let fsck_lower = fsck_out.to_ascii_lowercase();
    assert!(!fsck_lower.contains("error"), "fsck error: {fsck_out}");
    assert!(!fsck_lower.contains("missing"), "fsck missing: {fsck_out}");
    assert!(!fsck_lower.contains("broken"), "fsck broken: {fsck_out}");

    assert!(!has_conflict_sidecar(&lower_dir));

    let all_events = query_all_events(&state_dir, &shared);
    assert!(
        all_events.iter().all(|e| e.op != OpKind::BypassWrite),
        ".git ops must never emit BypassWrite"
    );
    let transitions: Vec<&WorkspaceEvent> = all_events
        .iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(
        transitions.len(),
        9,
        "expected 9 GitTransition events, got: {transitions:#?}"
    );

    let expected = [
        (
            None,
            Some(sha_c1.as_str()),
            "git_op=Commit;branch_before=none;branch_after=main",
        ),
        (
            Some(sha_c1.as_str()),
            Some(sha_c1.as_str()),
            "git_op=Switch;branch_before=main;branch_after=feat",
        ),
        (
            Some(sha_c1.as_str()),
            Some(sha_f1.as_str()),
            "git_op=Commit;branch_before=feat;branch_after=feat",
        ),
        (
            Some(sha_f1.as_str()),
            Some(sha_c1.as_str()),
            "git_op=Switch;branch_before=feat;branch_after=main",
        ),
        (
            Some(sha_c1.as_str()),
            Some(sha_c2.as_str()),
            "git_op=Commit;branch_before=main;branch_after=main",
        ),
        (
            Some(sha_c2.as_str()),
            Some(sha_f1.as_str()),
            "git_op=Switch;branch_before=main;branch_after=feat",
        ),
        (
            Some(sha_f1.as_str()),
            Some(sha_f1_rebased.as_str()),
            "git_op=Rebase;branch_before=feat;branch_after=feat",
        ),
        (
            Some(sha_f1_rebased.as_str()),
            Some(sha_c2.as_str()),
            "git_op=Switch;branch_before=feat;branch_after=main",
        ),
        (
            Some(sha_c2.as_str()),
            Some(sha_c1.as_str()),
            "git_op=Reset;branch_before=main;branch_after=main",
        ),
    ];

    for (ev, (exp_before, exp_after, exp_reason)) in transitions.iter().zip(expected.iter()) {
        assert_eq!(ev.rel_path.as_str(), ".git/HEAD");
        assert_eq!(ev.meta.git_head_before.as_deref(), *exp_before);
        assert_eq!(ev.meta.git_head_after.as_deref(), *exp_after);
        assert_eq!(ev.meta.audit_reason.as_deref(), Some(*exp_reason));
    }

    // Also test pack-refs --all and merge hint.
    run_git(shadow, &["pack-refs", "--all"]);
    sync_step(&mut view, &mut prev_snap);
    let count_after_pack = query_all_events(&state_dir, &shared)
        .iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .count();
    assert_eq!(
        count_after_pack, 9,
        "git pack-refs must not emit spurious GitTransition"
    );

    run_git(shadow, &["merge", "feat"]);
    let sha_merged = run_git(shadow, &["rev-parse", "HEAD"]);
    sync_step(&mut view, &mut prev_snap);
    let transitions_after_merge: Vec<WorkspaceEvent> = query_all_events(&state_dir, &shared)
        .into_iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(transitions_after_merge.len(), 10);
    let merge_ev = transitions_after_merge.last().unwrap();
    assert_eq!(
        merge_ev.meta.git_head_before.as_deref(),
        Some(sha_c1.as_str())
    );
    assert_eq!(
        merge_ev.meta.git_head_after.as_deref(),
        Some(sha_merged.as_str())
    );
    assert_eq!(
        merge_ev.meta.audit_reason.as_deref(),
        Some("git_op=Merge;branch_before=main;branch_after=main")
    );
}

#[test]
fn git_worktree_file_pointer_transitions_restore_protection_and_claim_invalidation() {
    use epochfs_core::coalesce::{PathRoute, PathRouter};
    use epochfs_core::git_bridge::resolve_git_dirs;
    use epochfs_core::model::{EpochError, RelPath};
    use epochfs_core::readset::{
        ClaimFilter, ClaimKind, ClaimStatus, RegisterClaim, register_claim, verify_claims,
    };
    use epochfs_core::version::{RestoreOptions, seed_workspace_baseline};
    use epochfs_core::wal_meta::recovery::{
        FsckMode, RecoveryOptions, check_offline_read_only_with_options,
    };

    let root = TempDir::new().unwrap();
    let main_repo = root.path().join("main_repo");
    let wt_dir = root.path().join("worktrees/wt_feature");
    fs::create_dir_all(&main_repo).unwrap();
    fs::create_dir_all(wt_dir.parent().unwrap()).unwrap();

    // 1. Create a real Git repository + branch + linked `git worktree`.
    run_git(&main_repo, &["init", "-b", "main"]);
    fs::write(main_repo.join("config.toml"), "limit = 100\n").unwrap();
    run_git(&main_repo, &["add", "config.toml"]);
    run_git(&main_repo, &["commit", "-m", "init-100"]);
    let sha_main_1 = run_git(&main_repo, &["rev-parse", "HEAD"]);

    run_git(&main_repo, &["branch", "wt-alt"]);
    run_git(&main_repo, &["switch", "wt-alt"]);
    fs::write(main_repo.join("config.toml"), "limit = 200\n").unwrap();
    run_git(&main_repo, &["add", "config.toml"]);
    run_git(&main_repo, &["commit", "-m", "alt-200"]);
    let sha_alt = run_git(&main_repo, &["rev-parse", "HEAD"]);
    run_git(&main_repo, &["switch", "main"]);

    // Pack refs in main repo so `wt-feat` / `wt-alt` resolution exercises `<common_dir>/packed-refs`.
    run_git(&main_repo, &["pack-refs", "--all"]);
    run_git(
        &main_repo,
        &[
            "worktree",
            "add",
            "-b",
            "wt-feat",
            wt_dir.to_str().unwrap(),
            "main",
        ],
    );

    let dot_git_path = wt_dir.join(".git");
    assert!(
        fs::symlink_metadata(&dot_git_path).unwrap().is_file(),
        "git worktree must create a file-type .git pointer"
    );
    let abs_gitdir_bytes = fs::read(&dot_git_path).unwrap();

    // Verify `resolve_git_dirs` with absolute `gitdir:` AND with relative `gitdir:`.
    let dirs_abs = resolve_git_dirs(&wt_dir).expect("resolve absolute gitdir");
    assert_ne!(dirs_abs.git_dir, dirs_abs.common_dir);
    assert_eq!(
        dirs_abs.common_dir,
        fs::canonicalize(main_repo.join(".git")).unwrap()
    );
    let rel_gitdir = "gitdir: ../../main_repo/.git/worktrees/wt_feature\n";
    fs::write(&dot_git_path, rel_gitdir).unwrap();
    let dirs_rel = resolve_git_dirs(&wt_dir).expect("resolve relative gitdir");
    assert_eq!(dirs_rel, dirs_abs);

    // 2. Verify `PathRouter::route` and `seed_workspace_baseline` treat file-type `.git` as `GitProtected`.
    let router = PathRouter::load(&wt_dir).unwrap();
    assert_eq!(
        router.route(&RelPath::new(".git").unwrap()),
        PathRoute::GitProtected
    );

    let state_dir = root.path().join("epochfs_state");
    let main_branch = BranchId::new("main");
    let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let seeded_entries = seed_workspace_baseline(&wt_dir, &cas, &router, &main_branch).unwrap();
    assert!(
        seeded_entries.iter().all(|e| e.rel_path.as_str() != ".git"),
        "file-type .git must never be recorded in controlled tree_entries"
    );
    journal
        .ensure_baseline_seeded(&wt_dir, &cas, &router, &main_branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        wt_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: main_branch.clone(),
            coalesce_window: Duration::from_millis(10),
        },
        Arc::new(TestProbe),
    )
    .unwrap();

    let mut view_agent = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agent-view");
    let mut view_git = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "user-view");

    // Create baseline checkpoint `cp-wt-base` while `config.toml` has `limit = 100`.
    shared
        .create_checkpoint_live(
            "cp-wt-base",
            Some("worktree baseline".into()),
            Some((ActorId::new("user:local"), SessionId::new("user-view"))),
        )
        .unwrap();

    // Agent reads `config.toml` via VFS and registers a Fresh claim `clm-1`.
    let cfg_ino = view_agent
        .lookup_op(ROOT_INODE_ID, OsStr::new("config.toml"))
        .unwrap()
        .ino;
    let (r_fh, _) = view_agent
        .open_existing(202, 1000, cfg_ino, open_flags::O_RDONLY)
        .unwrap();
    let read_bytes = view_agent.read_handle(r_fh, 0, 1024).unwrap();
    assert_eq!(read_bytes, b"limit = 100\n");
    view_agent.release_handle(202, 1000, r_fh).unwrap();

    // Reading file-type `.git` with relative `gitdir:` through VFS transparently presents the
    // canonicalized absolute `gitdir: <abs_git_dir>\n` (with Windows `\\?\` verbatim prefix
    // stripped and matching `lookup_op`/`getattr_op` `st_size`) without modifying `lower_dir/.git`
    // on disk, creating sidecars, or recording ReadSets.
    let expected_virtual_gitdir_raw = dirs_rel.git_dir.display().to_string();
    let expected_virtual_gitdir_path = expected_virtual_gitdir_raw
        .strip_prefix(r"\\?\")
        .unwrap_or(&expected_virtual_gitdir_raw);
    let expected_virtual_gitdir = format!("gitdir: {expected_virtual_gitdir_path}\n");
    let dot_git_attr = view_git
        .lookup_op(ROOT_INODE_ID, OsStr::new(".git"))
        .unwrap();
    let dot_git_ino = dot_git_attr.ino;
    assert_eq!(dot_git_attr.size, expected_virtual_gitdir.len() as u64);
    assert_eq!(
        view_git.getattr_op(101, dot_git_ino, None).unwrap().size,
        expected_virtual_gitdir.len() as u64
    );
    let (g_fh, g_reply_flags) = view_git
        .open_existing(101, 1000, dot_git_ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(g_reply_flags, open_flags::VFS_FOPEN_DIRECT_IO);
    assert_eq!(
        view_git
            .getattr_op(101, dot_git_ino, Some(g_fh))
            .unwrap()
            .size,
        expected_virtual_gitdir.len() as u64
    );
    let g_bytes = view_git.read_handle(g_fh, 0, 1024).unwrap();
    assert_eq!(g_bytes, expected_virtual_gitdir.as_bytes());
    assert_eq!(
        fs::read(&dot_git_path).unwrap(),
        rel_gitdir.as_bytes(),
        "lower_dir/.git on disk must never be modified by VFS virtualization"
    );
    view_git.release_handle(101, 1000, g_fh).unwrap();

    shared.flush_pending_readsets_sync().unwrap();
    let mut claim_db = MetaDb::open(state_dir.join("meta.db")).unwrap();
    let claim = register_claim(
        &mut claim_db,
        RegisterClaim {
            session_id: SessionId::new("agy-s2"),
            branch_id: main_branch.clone(),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::TestResult,
            summary: "tests pass with limit=100 in worktree".into(),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(claim.status, ClaimStatus::Fresh);
    assert_eq!(claim.dependencies.len(), 1);
    assert_eq!(claim.dependencies[0].rel_path.as_str(), "config.toml");

    // 3. Switch worktree branch `wt-feat -> wt-alt` (packed-refs SHA) and replay working-tree
    //    file checkout through VFS (simulating `git switch` running inside the FUSE mount):
    //    - `GitTransition` (`Switch`) is captured via worktree `gitdir:` + `commondir/packed-refs`;
    //    - `clm-1` transitions to `Stale` across the branch switch!
    run_git(&wt_dir, &["switch", "wt-alt"]);
    fs::write(wt_dir.join("config.toml"), b"limit = 100\n").unwrap();
    vfs_write_file_mode(
        &mut view_git,
        101,
        Path::new("config.toml"),
        b"limit = 200\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );
    let git_ident = shared.resolve_caller("user-view", 101, 1000);
    shared.observe_git_change(git_ident.clone(), false).unwrap();

    shared.flush_coalescer().unwrap();
    let verified = verify_claims(
        &mut claim_db,
        &ClaimFilter {
            branch_id: Some(main_branch.clone()),
            ids: vec![claim.claim_id],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(verified.len(), 1);
    assert_eq!(
        verified[0].status,
        ClaimStatus::Stale,
        "branch switch updating config.toml must invalidate claim"
    );
    assert_eq!(verified[0].stale_reasons[0].path.as_str(), "config.toml");

    // 4. Rebase deferral in worktree `<git_dir>/rebase-merge`:
    fs::create_dir_all(dirs_rel.git_dir.join("rebase-merge")).unwrap();
    fs::write(dirs_rel.git_dir.join("HEAD"), format!("{sha_main_1}\n")).unwrap();
    shared.observe_git_change(git_ident.clone(), false).unwrap();
    let count_during_rebase = query_all_events(&state_dir, &shared)
        .iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .count();
    assert_eq!(
        count_during_rebase, 1,
        "worktree rebase-merge must defer intermediate HEAD transitions"
    );

    // Commit a new revision on `wt-alt` (creating `extra.txt` through VFS) and complete rebase.
    fs::remove_dir_all(dirs_rel.git_dir.join("rebase-merge")).unwrap();
    fs::write(dirs_rel.git_dir.join("HEAD"), "ref: refs/heads/wt-alt\n").unwrap();
    vfs_write_file_mode(
        &mut view_git,
        101,
        Path::new("extra.txt"),
        b"rebased\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );
    run_git(&wt_dir, &["add", "extra.txt"]);
    run_git(&wt_dir, &["commit", "-m", "rebased-commit"]);
    let sha_rebased = run_git(&wt_dir, &["rev-parse", "HEAD"]);
    shared.observe_git_change(git_ident, true).unwrap();

    let transitions: Vec<WorkspaceEvent> = query_all_events(&state_dir, &shared)
        .into_iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(transitions.len(), 2, "transitions: {transitions:#?}");
    assert_eq!(
        transitions[0].meta.git_head_before.as_deref(),
        Some(sha_main_1.as_str())
    );
    assert_eq!(
        transitions[0].meta.git_head_after.as_deref(),
        Some(sha_alt.as_str())
    );
    assert_eq!(
        transitions[0].meta.audit_reason.as_deref(),
        Some("git_op=Switch;branch_before=wt-feat;branch_after=wt-alt")
    );
    assert_eq!(
        transitions[1].meta.git_head_before.as_deref(),
        Some(sha_alt.as_str())
    );
    assert_eq!(
        transitions[1].meta.git_head_after.as_deref(),
        Some(sha_rebased.as_str())
    );
    assert_eq!(
        transitions[1].meta.audit_reason.as_deref(),
        Some("git_op=Rebase;branch_before=wt-alt;branch_after=wt-alt")
    );

    // 5. Worktree `<git_dir>/index.lock` blocks `restore`, and once unlocked `restore` reverts
    //    `config.toml` while preserving the file-type `.git` pointer untouched and zero sidecars!
    let wt_lock = dirs_rel.git_dir.join("index.lock");
    fs::write(&wt_lock, b"").unwrap();
    let lock_err = shared
        .restore_live(RestoreOptions {
            rev: "cp-wt-base".into(),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        matches!(lock_err, EpochError::Conflict(_)),
        "expected git lock conflict in worktree git_dir, got {lock_err:?}"
    );
    fs::remove_file(&wt_lock).unwrap();

    // Restore absolute gitdir text into `.git` file and verify `restore` preserves exact bytes.
    fs::write(&dot_git_path, &abs_gitdir_bytes).unwrap();
    let restore_rep = shared
        .restore_live(RestoreOptions {
            rev: "cp-wt-base".into(),
            ..Default::default()
        })
        .unwrap();
    assert!(restore_rep.skipped_git);
    assert_eq!(
        fs::read(wt_dir.join("config.toml")).unwrap(),
        b"limit = 100\n"
    );
    assert!(!wt_dir.join("extra.txt").exists());
    assert!(fs::symlink_metadata(&dot_git_path).unwrap().is_file());
    assert_eq!(fs::read(&dot_git_path).unwrap(), abs_gitdir_bytes);
    assert!(!has_conflict_sidecar(&wt_dir));

    // Offline read-only `fsck` also succeeds cleanly with file-type `.git` present.
    shared.shutdown();
    drop(shared);
    let fsck_rep = check_offline_read_only_with_options(
        &state_dir,
        &wt_dir,
        &main_branch,
        &RecoveryOptions {
            mode: FsckMode::OfflineCheck,
            verify_content: true,
            incremental: false,
        },
    )
    .unwrap();
    assert!(fsck_rep.ok, "worktree fsck errors: {:?}", fsck_rep.errors);
    assert_eq!(fs::read(&dot_git_path).unwrap(), abs_gitdir_bytes);
}

#[test]
fn git_worktree_auto_detects_commit_checkout_b_and_rebase_without_manual_observe() {
    use epochfs_core::coalesce::PathRouter;

    let root = TempDir::new().unwrap();
    let main_repo = root.path().join("main_repo");
    let wt_dir = root.path().join("worktrees/wt_auto");
    fs::create_dir_all(&main_repo).unwrap();
    fs::create_dir_all(wt_dir.parent().unwrap()).unwrap();

    run_git(&main_repo, &["init", "-b", "main"]);
    fs::write(main_repo.join("base.txt"), "base-v1\n").unwrap();
    run_git(&main_repo, &["add", "base.txt"]);
    run_git(&main_repo, &["commit", "-m", "c-base"]);
    let sha_base = run_git(&main_repo, &["rev-parse", "HEAD"]);

    run_git(
        &main_repo,
        &[
            "worktree",
            "add",
            "-b",
            "wt-start",
            wt_dir.to_str().unwrap(),
            "main",
        ],
    );

    // Replace `.git` with a relative `gitdir:` pointer and verify disk bytes stay untouched throughout.
    let dot_git_path = wt_dir.join(".git");
    let rel_gitdir = b"gitdir: ../../main_repo/.git/worktrees/wt_auto\n";
    fs::write(&dot_git_path, rel_gitdir).unwrap();

    let state_dir = root.path().join("state");
    let main_branch = BranchId::new("main");
    let (mut journal, _) = Journal::open_for_branch(&state_dir, &main_branch).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&wt_dir).unwrap();
    journal
        .ensure_baseline_seeded(&wt_dir, &cas, &router, &main_branch)
        .unwrap();

    let shared = SharedInterceptRuntime::new(
        wt_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: main_branch,
            coalesce_window: Duration::from_millis(20),
        },
        Arc::new(TestProbe),
    )
    .unwrap();

    let mut view_agent = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agent-view");
    let mut view_user = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "user-view");

    // Helper simulating host `git`'s read-only probe of `mnt/.git` at command startup.
    let touch_dot_git_ro = |view: &mut ViewSessionCore, pid: u32| {
        let attr = view.lookup_op(ROOT_INODE_ID, OsStr::new(".git")).unwrap();
        let (fh, _) = view
            .open_existing(pid, 1000, attr.ino, open_flags::O_RDONLY)
            .unwrap();
        let bytes = view.read_handle(fh, 0, 1024).unwrap();
        assert_eq!(bytes.len() as u64, attr.size);
        view.release_handle(pid, 1000, fh).unwrap();
    };

    // 1. Agent runs `git checkout -b wt-topic` (reads `mnt/.git` O_RDONLY, then mutates external
    //    `<git_dir>/HEAD` + `<common_dir>/refs/heads/wt-topic`), followed by a `.git` RO check
    //    (e.g. `git status`) -> auto-records `GitTransition(Switch)` WITHOUT manual `observe_git_change`!
    touch_dot_git_ro(&mut view_agent, 202);
    run_git(&wt_dir, &["checkout", "-b", "wt-topic"]);
    touch_dot_git_ro(&mut view_agent, 202);

    // 2. Agent edits `topic.txt` via VFS (`seal`) and runs `git commit` -> auto-detected on control-plane
    //    `flush_pending_readsets_sync` (Web UI `/api/overview` path) WITHOUT manual `observe_git_change`!
    vfs_write_file_mode(
        &mut view_agent,
        202,
        Path::new("topic.txt"),
        b"topic-v1\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );
    touch_dot_git_ro(&mut view_agent, 202);
    run_git(&wt_dir, &["add", "topic.txt"]);
    run_git(&wt_dir, &["commit", "-m", "topic-c1"]);
    let sha_topic_1 = run_git(&wt_dir, &["rev-parse", "HEAD"]);
    shared.flush_pending_readsets_sync().unwrap();

    // 3. User advances `main` in `main_repo`, then runs `git rebase main` in `wt_dir`, followed by
    //    writing `after_rebase.txt` via `view_user` (`seal` hook) -> auto-records `GitTransition(Rebase)`
    //    attributed to `user-view` (`user:local`)!
    fs::write(main_repo.join("main_only.txt"), "main-v2\n").unwrap();
    run_git(&main_repo, &["add", "main_only.txt"]);
    run_git(&main_repo, &["commit", "-m", "main-c2"]);

    touch_dot_git_ro(&mut view_user, 101);
    run_git(&wt_dir, &["rebase", "main"]);
    let sha_topic_rebased = run_git(&wt_dir, &["rev-parse", "HEAD"]);
    assert_ne!(sha_topic_rebased, sha_topic_1);

    vfs_write_file_mode(
        &mut view_user,
        101,
        Path::new("after_rebase.txt"),
        b"post-rebase-edit\n",
        0o644,
        open_flags::O_RDWR | open_flags::O_CREAT | open_flags::O_TRUNC,
    );

    let all_events = query_all_events(&state_dir, &shared);
    let transitions: Vec<&WorkspaceEvent> = all_events
        .iter()
        .filter(|e| e.op == OpKind::GitTransition)
        .collect();
    assert_eq!(
        transitions.len(),
        3,
        "expected 3 automatic GitTransitions without manual observe_git_change, got: {transitions:#?}"
    );

    // Transition 0: `checkout -b wt-topic` attributed to `agent-view` (`agent:antigravity` / `agy-s2`)
    assert_eq!(
        transitions[0].meta.git_head_before.as_deref(),
        Some(sha_base.as_str())
    );
    assert_eq!(
        transitions[0].meta.git_head_after.as_deref(),
        Some(sha_base.as_str())
    );
    assert_eq!(
        transitions[0].meta.audit_reason.as_deref(),
        Some("git_op=Switch;branch_before=wt-start;branch_after=wt-topic")
    );
    assert_eq!(transitions[0].actor_id.as_str(), "agent:antigravity");
    assert_eq!(transitions[0].session_id.as_str(), "agy-s2");

    // Transition 1: `commit -m topic-c1` attributed to `agent-view`
    assert_eq!(
        transitions[1].meta.git_head_before.as_deref(),
        Some(sha_base.as_str())
    );
    assert_eq!(
        transitions[1].meta.git_head_after.as_deref(),
        Some(sha_topic_1.as_str())
    );
    assert_eq!(
        transitions[1].meta.audit_reason.as_deref(),
        Some("git_op=Commit;branch_before=wt-topic;branch_after=wt-topic")
    );
    assert_eq!(transitions[1].actor_id.as_str(), "agent:antigravity");
    assert_eq!(transitions[1].session_id.as_str(), "agy-s2");

    // Transition 2: `rebase main` attributed to `user-view` (`user:local`), ordered BEFORE `after_rebase.txt` write!
    assert_eq!(
        transitions[2].meta.git_head_before.as_deref(),
        Some(sha_topic_1.as_str())
    );
    assert_eq!(
        transitions[2].meta.git_head_after.as_deref(),
        Some(sha_topic_rebased.as_str())
    );
    assert_eq!(
        transitions[2].meta.audit_reason.as_deref(),
        Some("git_op=Rebase;branch_before=wt-topic;branch_after=wt-topic")
    );
    assert_eq!(transitions[2].actor_id.as_str(), "user:local");
    assert_eq!(transitions[2].session_id.as_str(), "user-view");

    let post_rebase_write = all_events
        .iter()
        .find(|e| e.rel_path.as_str() == "after_rebase.txt")
        .expect("after_rebase.txt write event");
    assert!(
        transitions[2].seq < post_rebase_write.seq,
        "Rebase GitTransition (seq={}) must precede subsequent VFS file edit (seq={})",
        transitions[2].seq,
        post_rebase_write.seq
    );

    assert_eq!(
        fs::read(&dot_git_path).unwrap(),
        rel_gitdir,
        "lower_dir/.git relative pointer file must remain untouched on disk"
    );
    assert!(!has_conflict_sidecar(&wt_dir));
    shared.shutdown();
}
