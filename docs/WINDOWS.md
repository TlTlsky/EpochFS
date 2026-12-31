# EpochFS Windows 11 Adapter (`epochfs-win`)

`epochfs-win` is the Windows 11 thin platform adapter for EpochFS. It mirrors `epochfs-linux` by delegating all versioning, content-addressed storage (CAS), WAL/SQLite journaling, write coalescing, concurrency conflict detection, ReadSet tracking, and Git transition tracking to `epochfs-core`, while confining Windows-specific semantics (WinFsp callbacks, NTFS path rules, `FILE_SHARE_*` / delete-pending state, Job Object process containment, and Win32 process inspection) to `crates/epochfs-win`.

---

## 1. FUSE (`epochfs-linux`) -> WinFsp (`epochfs-win`) Callback Mapping

`WinFsDispatcher` (`crates/epochfs-win/src/dispatcher.rs`) exposes callbacks shaped like WinFsp's `FileSystemInterface`, translating Windows path-based operations, `CreateDisposition` / `CreateOptions`, `FILE_SHARE_*` share modes, and delete-pending semantics onto `epochfs_core::intercept::ViewSessionCore`:

| Linux FUSE (`EpochFuseFs`) | WinFsp Callback (`WinFsDispatcher`) | `epochfs-core` (`ViewSessionCore`) & Windows Semantics |
| :--- | :--- | :--- |
| `lookup` + `open` | `open(file_name, create_options, granted_access, share_access)` | Normalizes Windows path (`\` -> `/`, case-insensitive canonicalization), rejects `STATUS_DELETE_PENDING`, checks `FILE_SHARE_*` (`STATUS_SHARING_VIOLATION`), resolves path components via `lookup_op` / `read_dir_entries`, calls `open_existing` or `opendir_op`. |
| `create` / `mkdir` / `open(O_TRUNC)` | `create(file_name, create_disposition, create_options, granted_access, file_attributes, share_access)` | Implements `Create`, `Open`, `OpenIf`, `Overwrite`, `OverwriteIf`, `Supersede` and `FILE_DIRECTORY_FILE` / `FILE_NON_DIRECTORY_FILE` / `FILE_DELETE_ON_CLOSE` via `mkdir_op`, `create_file`, and `open_existing`. |
| `read` | `read(fh, offset, length)` | Calls `read_handle`; returns `STATUS_END_OF_FILE` when reading 0 bytes at or past EOF. |
| `write` | `write(fh, offset, data, write_to_eof, constrained_io)` | Supports `write_to_eof` (`offset == u64::MAX`), `constrained_io` (cannot extend EOF beyond current file size), and normal offset writes via `write_handle`. |
| `flush` / `fsync` | `flush(fh)` | Calls `fsync_handle` to seal and sync dirty staged/bypassed writes to CAS, `lower_dir`, and WAL coalescer. |
| `getattr` | `get_file_info(fh)` | Calls `getattr_op(pid, ino, Some(fh))` and converts `VfsAttr` -> `WinFileInfo` (attributes, allocation size, FILETIME). |
| `setattr` (times/mode) | `set_basic_info(fh, attrs, crtime, atime, mtime, ctime)` | Maps `FILE_ATTRIBUTE_READONLY` (persisted on NTFS backing files) and Windows FILETIMEs (`0` = omit, `u64::MAX` = now) into `SetattrSpec` -> `setattr_op`. |
| `setattr` (size) | `set_file_size(fh, new_size, set_allocation_size)` | Calls `setattr_op` with `size: Some(new_size)` for EOF changes (or truncates allocation if smaller than EOF). |
| `opendir` + `readdir` | `read_directory(fh, marker)` | Calls `read_dir_entries` / `lookup_op` and supports WinFsp resume `marker` pagination. |
| `rename` | `rename(old_name, new_name, replace_if_exists)` | Enforces `ReplaceIfExists` (`STATUS_OBJECT_NAME_COLLISION`), validates subtree `delete_pending` (`is_tree_delete_pending`), rejects cross-view/dirty subtree handles and missing `FILE_SHARE_DELETE` (`can_rename_tree_for_view` -> `STATUS_SHARING_VIOLATION`) while permitting same-view `FILE_SHARE_ALL` directory handles, rejects replacing target subtrees with open handles (`has_any_open_in_tree`), supports case-only renames, rolls back `rename_op` if same-view child handle reopen fails, migrates subtree locks (`rename_tree`), and delegates to `rename_op`. |
| `unlink` / `rmdir` (pre-check) | `can_delete(fh)` | Rejects read-only files (`FILE_ATTRIBUTE_READONLY` -> `STATUS_CANNOT_DELETE`), non-empty directories (`STATUS_DIRECTORY_NOT_EMPTY`), and `FILE_SHARE_DELETE` conflicts across active handles. |
| `unlink` / `rmdir` (disposition) | `set_delete(fh, delete_file)` | Enforces read-only check (`STATUS_CANNOT_DELETE`) and marks/clears `delete_pending` in `WinLockTable` so subsequent opens fail with `STATUS_DELETE_PENDING` until the last handle closes. |
| `flush` (close) | `cleanup(fh, flags)` | Handles `FSP_CLEANUP_DELETE` via `set_delete` and flushes dirty writes while keeping handles and share locks alive until `close`. |
| `release` / `releasedir` | `close(fh)` | Calls `release_handle` / `releasedir_op`, releases `WinLockTable` slot and `nlookup` pin, and unlinks via `remove_entry_op_as` if last handle had delete-pending. The delete is attributed to the opener of the handle that requested it, not to whoever closes last. |

`VfsErrno` codes from `epochfs-core` are mapped deterministically to `NTSTATUS` via `errno_to_ntstatus` (`ENOENT` -> `STATUS_OBJECT_NAME_NOT_FOUND`, `EEXIST` -> `STATUS_OBJECT_NAME_COLLISION`, `EACCES`/`EPERM` -> `STATUS_ACCESS_DENIED`, `ENOTEMPTY` -> `STATUS_DIRECTORY_NOT_EMPTY`, `EISDIR` -> `STATUS_FILE_IS_A_DIRECTORY`, `ENOTDIR` -> `STATUS_NOT_A_DIRECTORY`, `EINVAL` -> `STATUS_INVALID_PARAMETER`, `ENOSYS`/`EOPNOTSUPP` -> `STATUS_NOT_SUPPORTED`).

---

## 2. Windows Path Semantics (`path.rs`)

- **UTF-16 Round-Trip & Separator Normalization**: Validates UTF-16 encoding/decoding (`utf16_roundtrip`, `decode_utf16`) and normalizes WinFsp root-relative backslashes (`\src\main.rs` -> `src/main.rs`) into `epochfs_core::model::RelPath`.
- **Forbidden Path Forms Rejected (`STATUS_OBJECT_NAME_INVALID`)**:
  - Drive prefixes (`C:\...`, `c:foo`)
  - UNC paths (`\\server\share`, `//server/share`)
  - Parent directory traversal (`..`)
  - Windows reserved DOS device names (`CON`, `PRN`, `AUX`, `NUL`, `COM1`..`COM9`, `LPT1`..`LPT9`, case-insensitive, with or without extension)
  - Trailing `.` or space on any segment
  - Alternate Data Streams (`:stream`) and invalid Windows filename characters (`< > " | ? *` and `< 0x20`)
- **Configurable Case-Insensitivity**: `WinPathOptions { case_insensitive: bool }` (default `true` for NTFS) yields case-folded keys with `CaseCollisionTracker` collision detection (`STATUS_OBJECT_NAME_COLLISION`).

---

## 3. Attribution & Controlled Session Launcher Mapping

| Concept | Linux (`epochfs-linux`) | Windows (`epochfs-win`) | Trust / Evidence |
| :--- | :--- | :--- | :--- |
| **Per-view mount isolation** | Separate FUSE mount per view (`view-a`, `view-b`) | Separate `WinFsDispatcher` / drive view (`X:\`, `Y:\`) | `TrustLevel::L3`, `EvidenceSource::MountView` |
| **Controlled container** | `systemd` transient `cgroup v2` `.scope` (`epochfs run`) | Windows Job Object (`CreateJobObjectW` + `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) | `TrustLevel::L3`, `EvidenceSource::CgroupScope` (kernel job membership via `IsProcessInJob`) |
| **Race-free spawn** | `fork` + `PR_SET_PDEATHSIG` + cgroup attach | `CREATE_SUSPENDED` + `AssignProcessToJobObject` + `CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD)` + `ResumeThread` | Child cannot spawn unattributed descendants before Job attachment |
| **Lineage fallback** | `/proc/<pid>/stat` PPID chain + `subreaper` | `CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS)` `th32ParentProcessID` chain | `TrustLevel::L2`, `EvidenceSource::ProcLineage` |
| **Process image -> tool** | `/proc/<pid>/exe` + `cmdline` | `OpenProcess` + `QueryFullProcessImageNameW` (`git.exe` -> `git`, `cmd.exe` -> `cmd`) | `ToolContext` |
| **Session env vars** | `EPOCHFS_ACTOR`, `EPOCHFS_SESSION`, `EPOCHFS_SESSION_TOKEN` | `EPOCHFS_ACTOR`, `EPOCHFS_SESSION` | Environment binding |

OS inspection is abstracted behind `epochfs_win::attribution::ProcessInspector`:
- `#[cfg(windows)] Win32ProcessInspector`: live Win32 APIs (`OpenProcess`, `QueryFullProcessImageNameW`, `CreateToolhelp32Snapshot`, `IsProcessInJob`).
- `FakeProcessInspector`: deterministic in-memory process/job table for Linux unit tests.

---

## 4. Verified vs. Not-Verified Matrix

| Capability | Status | Details & Evidence |
| :--- | :--- | :--- |
| **Cross-compilation (`x86_64-pc-windows-gnu`, 0 warnings)** | **Verified** | `RUSTFLAGS="-D warnings" cargo zigbuild -p epochfs-core -p epochfs-win -p epochfs-cli -p epochfs-mcp --target x86_64-pc-windows-gnu --locked` compiles `rusqlite` (bundled SQLite C), `blake3`, `epochfs-core`, `epochfs-win.exe`, `epochfs.exe`, and `epochfs-mcp.exe` using `rustc 1.100.0` + `zig 0.17.1` + `cargo-zigbuild 0.24.1` with **0 compiler warnings** across all libraries, binaries, and tests. |
| **Linux workspace build, clippy & regression suite** | **Verified** | `cargo clippy --workspace --all-targets -- -D warnings` (0 warnings) and `./scripts/test_all.sh --quick` (`450/450` Rust tests across 33 binaries, `45/45` Python unit tests, E1.1 compatibility + Git coexistence, E5.1 CONC-1..5, E5.2 FI-1..5) pass with zero regressions. |
| **Windows OS file locks (`commit.lock`, branch locks, `registry.lock`)** | **Verified** | All three OS locks use Rust stdlib `File::lock()` / `File::try_lock()` / `File::try_lock_shared()` (Win32 `LockFileEx`, zero `unsafe`): `<state_dir>/wal/commit.lock` (multi-thread `windows_ntfs_concurrent_journal_commit_lock` + real cross-process `windows_ntfs_cross_process_commit_lock_exclusion`), per-branch `<state_dir>/lock` & `<state_dir>/locks/<branch>.lock` (`branch_state_lock_blocks_concurrent_open_and_probes_locked`, `live_read_only_history_and_stats_while_journal_holds_lock`), and `<state_base_dir>/registry.lock` (`concurrent_8_thread_register_workspace_in_preserves_all_entries_without_clobbering`). |
| **Windows NTFS core correctness (CAS, CoW isolation, `fsync`/`fsyncdir`, `VfsErrno`)** | **Verified** | `epochfs-core` passes **210/210** real Windows 11 NTFS tests (89 lib + 121 across all 10 integration suites): NTFS hardlink-based atomic CAS 8-thread dedup, transparent CAS physical copy isolation on `fork_branch` preventing cross-branch NTFS write pollution, Windows read-only handle `fsync` compatibility (`sync_file_compat`) and `fsyncdir_op` flush barriers, Win32 -> POSIX `VfsErrno` normalization in `io_errno`, and 100ns `FILETIME` timestamp round-trips. |
| **Wave 1 / 2 / 3 capabilities on real Windows NTFS** | **Verified** | Verified in `crates/epochfs-win/tests/windows_ntfs.rs` (`windows_ntfs_wave123_coalesce_readset_v2_fork_incremental_fsck_and_lock_metrics` and `windows_ntfs_git_worktree_pointer_resolution_and_verbatim_stripping`) and `epochfs-core` suites: non-zero `coalesce_window` deferred write folding & flush, `ReadSet v2` 3-column attribution (`actor_id`, `last_tool_name`, `trust_level`) + `flush_pending_readsets_sync`, `fork` cross-branch NTFS write isolation, incremental `fsck --incremental` with `fsck_watermark.json`, `JournalLockMetrics`, and `git worktree` relative `gitdir:`/`commondir` pointer resolution with `\\?\` verbatim prefix stripping. |
| **Windows CLI (`epochfs.exe`) non-FUSE control plane & `epochfs-mcp.exe`** | **Verified** | `epochfs-cli` (**58/58** Windows NTFS tests: 54 unit + 3 `mcp_stdio_entry` + `windows_cli` E2E) and `epochfs-mcp` (**1/1** cross-platform stdio JSON-RPC unit test) verify `epochfs.exe init`, `stats`, `history`, `fsck --incremental`, offline `ui` (embedded Chinese Web Workbench with Windows `BCryptGenRandom` CSRF CSPRNG), `run` (delegated to `WinJobLauncher` with inherited stdio), `--lang zh` Win32/Chinese diagnostics, and explicit Linux-only guardrails on FUSE commands (`mount`/`unmount`/`view`/`--mount`). |
| **In-process `WinFsDispatcher` on real NTFS** | **Verified** | Executed on Windows 11 NTFS (`10.0.22631.6199`) via WSL2 interop (`scripts/win_runner.sh`): multi-view (`view-a`, `view-b`) writes, case-insensitive lookup (`\SRC\HELLO.TXT`), `FILE_SHARE_*` sharing violation (`STATUS_SHARING_VIOLATION`), directory rename same-view subtree migration & cross-view/dirty subtree rejection + reopen rollback, read-only deletion refusal (`STATUS_CANNOT_DELETE`), delete-pending (`STATUS_DELETE_PENDING` + unlink on last close), safe `demo --root` `.epochfs-win-demo` marker guard, and checkpoint & restore round-trip (`eval/raw_results/windows_ntfs/demo.json`, `ok: true`). |
| **Windows Job Object launch & attribution** | **Verified** | `WinJobLauncher` spawns `cmd.exe /c` suspended, assigns to Job Object (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`), resumes main thread, passes `EPOCHFS_ACTOR`/`EPOCHFS_SESSION`, verifies 3-level grandchild Job inheritance (`cmd.exe -> cmd.exe -> ping.exe`), and `WinAttributionProbe` resolves `TrustLevel::L3` + `tool: "cmd"` via `IsProcessInJob` + `QueryFullProcessImageNameW` (`27/27` `epochfs-win` tests passing in `eval/raw_results/windows_ntfs/windows_test_output.txt`: `15` lib + `2` `main.rs` + `10` `windows_ntfs.rs`; **296/296** total Windows NTFS tests passing across `epochfs-win` + `epochfs-core` + `epochfs-cli` + `epochfs-mcp`). **Honest I/O dispatch disclosure**: because the WinFsp kernel drive is not installed, `demo` drives `\job_child.txt` through `WinFsDispatcher` in-process using `WinCallerContext::new(child_pid)` (`caller_pid_injected: true`, `io_dispatch_mode: "in_process_dispatcher_with_live_job_pid"` in `demo.json`). |
| **WinFsp absence guard (`WinFspSessionHost`)** | **Verified** | Probes `C:\Program Files (x86)\WinFsp\bin\winfsp-x64.dll` (and sibling paths); returns `io::ErrorKind::Unsupported` pointing to `docs/WINDOWS.md` when absent. |
| **Kernel-mounted WinFsp drive letter (`Z:\`)** | **Not Verified** | WinFsp MSI kernel driver requires Windows Administrator privileges and is **not installed** in this environment; live Explorer/Win32 kernel drive mounting over `winfsp-x64.dll` FFI is therefore unverified and intentionally omitted. |

---

## 5. Build & Run Commands

### User-Level Cross Toolchain Prerequisites
```bash
rustup target add x86_64-pc-windows-gnu
uv tool install ziglang
ln -sf ~/.local/share/uv/tools/ziglang/lib/python3.13/site-packages/ziglang/zig ~/.local/bin/zig
cargo install cargo-zigbuild
```

### Linux Checks
```bash
cargo clippy --workspace --all-targets -- -D warnings
./scripts/test_all.sh --quick
```

### Windows Cross-Build, Full NTFS Tests, and Demo (via WSL2 Interop)
```bash
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"

# 0-warning cross-compilation for all Windows crates
RUSTFLAGS="-D warnings" cargo zigbuild -p epochfs-core -p epochfs-win -p epochfs-cli -p epochfs-mcp \
  --target x86_64-pc-windows-gnu --locked

# Check toolchain, run epochfs-win NTFS tests, and refresh selftest + demo artifacts
./scripts/build_win.sh --check --test --demo

# Run full Windows NTFS test suite for epochfs-core, epochfs-cli, and epochfs-mcp
CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUNNER="$PWD/scripts/win_runner.sh" \
  cargo-zigbuild test -p epochfs-core -p epochfs-cli -p epochfs-mcp \
  --target x86_64-pc-windows-gnu --locked -- --test-threads=1
```

Generated artifacts live in `eval/raw_results/windows_ntfs/`:
- `demo.json`
- `env_manifest.json`
- `windows_test_output.txt`

---

## 6. Code Reuse Ratio (`epochfs-core` vs. `epochfs-win`)

Measured across production Rust source lines (lines before `#[cfg(test)]`, excluding `tests/`):

| Component | Production LOC | Total LOC (incl. inline tests) | Role |
| :--- | ---: | ---: | :--- |
| `crates/epochfs-core/src/**` | 33,211 | 39,681 | Shared platform-independent engine (CAS, WAL, SQLite, coalescer, ReadSet v2, incremental fsck, concurrency, Git bridge, workspace registry, `ViewSessionCore`) |
| `crates/epochfs-win/src/{lib,path,dispatcher,attribution,launcher,host}.rs` | 3,268 | 4,627 | Windows thin VFS/Job/Win32 adapter library |
| `crates/epochfs-win/src/main.rs` | 781 | 874 | `selftest` & `demo` CLI runner |

- **Core reuse ratio (shared core vs. Windows adapter library)**: `33,211 / (33,211 + 3,268) = 91.04%` (`8.96%` Windows-specific adapter).
- **Core reuse ratio (including `epochfs-win` demo/selftest CLI binary)**: `33,211 / (33,211 + 3,268 + 781) = 89.13%`.
