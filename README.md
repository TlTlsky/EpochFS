# EpochFS

A user-space, zero-intrusion, Git-coexisting versioned workspace and verifiable attribution filesystem for coding agents.

## Environment Requirements

- **Linux / WSL2 native `ext4` only**: Controlled workspaces and `$XDG_STATE_HOME/epochfs` must reside on native Linux `ext4`. Do **not** place them on `/mnt/<drive>` (`9p` / `drvfs`), which breaks POSIX lock semantics, timestamp fidelity, and performance.
- **Toolchain**: Add Cargo to `PATH` before building or running:
  ```bash
  export PATH="$HOME/.cargo/bin:$PATH"
  ```
- **Preflight & Build**: Run `bash scripts/build.sh --check-only` to verify `ext4`, `/dev/fuse`, `fusermount3`, and toolchain prerequisites, or `bash scripts/build.sh` for a full release build (`libfuse3-dev` / `pkg-config` are not required because `fuser` uses its pure-Rust protocol stack).

## Quick Usage (Day 3–4 Multi-View Attribution, Launcher, History & Stats)

```bash
export PATH="$HOME/.cargo/bin:$PATH"
epochfs init --lower ~/ws_lower --name demo
epochfs mount --lower ~/ws_lower --mountpoint ~/ws --coalesce-ms 200 --branch main --conflict-mode sidecar &

# Create L3 per-session isolated mount views (solves shared-PID daemon agents like Antigravity language_server)
epochfs view create --workspace demo --actor agent:antigravity --session agy-s1 --dir ~/ws_agy_a
epochfs view create --workspace demo --actor agent:antigravity --session agy-s2 --dir ~/ws_agy_b
epochfs view list --workspace demo --json

# Launch standalone CLI agent/tool processes with cgroup scope (L3) or subreaper lineage (L2)
epochfs run --actor agent:codex --session task-1 -- cargo test --manifest-path ~/ws/Cargo.toml
epochfs run --no-cgroup --actor agent:claude --session task-2 -- python3 -c "open('/home/titi/ws/note.txt','w').write('ok\n')"

# Inspect workspace status, attribution boundaries, history, and stats (--lower / --state-dir / --workspace / --mount)
epochfs status --mount ~/ws --json
epochfs history --mount ~/ws --limit 20 --op Restore --since-seq 1
epochfs stats --workspace demo --json

# Checkpoints, diffs, restore/rollback, and multi-branch time travel (Day 5)
epochfs checkpoint create --mount ~/ws cp-init --note "baseline"
epochfs checkpoint list --workspace demo
epochfs checkpoint inspect --mount ~/ws cp-init --json
epochfs diff --mount ~/ws @cp:cp-init
epochfs restore --mount ~/ws cp-init          # or --force to detach open writable handles; supports --paths a,b
epochfs rollback --mount ~/ws cp-init
epochfs fork --mount ~/ws cp-init --name branch-a
epochfs branches --workspace demo --json
epochfs mount --workspace demo --branch branch-a --mountpoint ~/ws_branch_a &
epochfs diff --workspace demo main@head branch-a@head

# Concurrency policies and write-write conflict inspection/resolution (Day 6)
# Use `--conflict-mode sidecar` (default: preserves displaced versions in `.epochfs-conflict.*`)
# or `--conflict-mode reject` (returns `EAGAIN` when another session already modified the file).
epochfs conflicts list --mount ~/ws --status open --json
epochfs conflicts inspect --mount ~/ws @seq:42 --json
epochfs conflicts resolve --mount ~/ws @seq:42 --keep prev --json   # curr|prev|base (plus ours/theirs/latest/head/sidecar/displaced)

# Crash recovery, consistency checking, and RecoverySync history (Day 7)
epochfs fsck --workspace demo --json                    # offline repair when unmounted, online verify when mounted
epochfs fsck --lower ~/ws_lower --check-only --verify-content
epochfs history --workspace demo --op recoverysync

# Remove an individual secondary view or unmount primary (automatically cascades remaining secondary views)
epochfs view remove --workspace demo --dir ~/ws_agy_a
epochfs unmount --mountpoint ~/ws_branch_a
epochfs unmount --mountpoint ~/ws
```

`bash scripts/build.sh` also compiles the static C11 test fixture `target/bin/static_patcher` (`fixtures/static_patcher.c`) to verify FUSE interception of statically linked binaries:

```bash
./target/bin/static_patcher ~/ws/patched.txt "payload" --chunks 4 --fsync
epochfs history --lower ~/ws_lower --path patched.txt
```

Run the end-to-end mount + write-interception + multi-view attribution + Git + Day 5 time-travel/multi-branch + Day 6 concurrency/conflicts smoke test:

```bash
bash scripts/smoke_mount.sh
```

## Crash Recovery, `epochfs fsck`, and Fault Injection (Day 7)

### `epochfs fsck`

```bash
epochfs fsck [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] [--json] [--check-only] [--verify-content]
```

- **Offline repair** (default when branch lock is free): replays committed WAL frames to `meta.db`, appends `Abort` frames for incomplete `Prepare`-only transactions, cleans/quarantines leftover temp files, verifies CAS reachability (`--verify-content` re-hashes CAS blobs), and converges uncommitted tracked changes in the branch work directory to the latest committed tree while recording an `OpKind::RecoverySync` event.
- **Offline check** (`--check-only`): computes the full `FsckReport` without mutating WAL, CAS, or the work directory.
- **Online verify** (when the branch is mounted): runs read-only verification (`online_verify`) and prints a note that repair requires unmounting.
- **Exit codes**: `0` when `ok == true` (zero errors), `1` when errors (e.g., dangling CAS refs, invalid WAL txs, hash mismatches) are found.

### Four-Phase Durability Contract (§5.6.1)

| Phase | Guarantee | Non-Guarantee |
| :--- | :--- | :--- |
| **1. Unflushed writes** (`write`/`release`/`rename`/`unlink` before `fsync`) | Same-handle reads see staged bytes immediately; after `release`/`flush`/`rename`/`unlink`, `lower_dir` is updated for subsequent opens and the write intent enters the coalescer queue. | Unflushed `staging` or coalesced-in-memory writes are not guaranteed to survive immediate `kill -9` or power loss; crash recovery reverts them to the last WAL `Commit`. |
| **2. Explicit durability** (`fsync`/`fdatasync` or `checkpoint create`) | Content is synced in CAS (`tmp -> fsync -> hard_link/rename`), `lower_dir` is updated, and events/checkpoints are appended to `wal.log` with `fsync` + SQLite WAL commit; 100% resilient to `kill -9` thereafter. | Cannot bypass lying host disk/virtual-disk write caches if the underlying hardware discards `fsync`. |
| **3. Crash instant** (`kill -9`, `EPOCHFS_FAILPOINT`) | Committed WAL chains and CAS objects are never corrupted; partial `cas/tmp/*.part`, `staging/*.stage`, promote temps, and `Prepare`-only WAL txs leave unambiguous boundaries. | In-flight uncommitted txs and staged writes are not promoted as committed history. |
| **4. Restart / recovery** (`epochfs mount` or `epochfs fsck`) | `wal.log` committed state is the sole source of truth: incomplete txs are aborted, temps are cleaned/quarantined, uncommitted tracked `lower_dir` drift is quarantined to `lost+found/` and reverted with `RecoverySync(reverted_uncommitted)`, leaving `dangling_refs == 0`. | Externally deleted CAS blobs cannot be reconstructed; `fsck` detects and reports missing hashes and affected checkpoints. |

### `lost+found/` Quarantine Layout

When crash recovery quarantines uncommitted tracked `lower_dir` edits, leftover staging files, or promote temp files, it creates `<state_dir>/lost+found/<recovery_id>/` (`<unix_ns>-<branch>`, directories `0700`, files `0600`):

- `lower/<relpath>`: pre-revert dirty bytes from the branch work directory
- `staging/<file>`: quarantined `*.stage` residue
- `promote/<relpath>`: quarantined `.epochfs-promote.*` / restore temp files
- `manifest.json`: atomic JSON array describing each quarantined item (`kind`, `original_path`, `branch`, `size`, `blake3`, `reason`, optional `tx_id`)

### `EPOCHFS_FAILPOINT` Names and Aliases

Set `EPOCHFS_FAILPOINT=<spec>` (comma-separated `name[@N]`, 1-based hit count `N` defaulting to `1`) on the `epochfs mount` or offline `epochfs` process to simulate `SIGKILL` (`kill -9`) at deterministic points:

| Failpoint Name | Alias | Injection Point |
| :--- | :--- | :--- |
| `cas_tmp_partial` | `FI-1` | Top of `CasStore::finalize_tmp_file` (`.part` written, before `fsync` and link) |
| `before_wal_commit` | `FI-2` | Inside `Journal::write_wal_frames` after `Prepare`/`Payload` frames, before `Commit` |
| `checkpoint_mid_write` | `FI-3` | Same WAL spot as `before_wal_commit`, triggered only when batch contains `OpKind::Checkpoint` |
| `restore_mid_apply` | `FI-4` | Inside `materialize_tree` after roughly half of planned entries are applied (under `RestoreIntent` `Prepare`) |
| `after_wal_commit_before_sqlite` | — | After WAL `Commit` + `fsync`, before SQLite `meta.db` materialization |

## Current FUSE Limits

The Day 2 FUSE pass-through adapter has the following intentional limits:
- Hard links (`link`) return `EPERM` to callers (the kernel FUSE layer translates the adapter's `ENOSYS` for `link` into `EPERM`).
- Special device nodes and FIFOs (`mknod` / `mkfifo`) are unsupported (`ENOSYS`).
- Extended attributes (`xattr`) and POSIX ACLs are not passed through, and directory ACL default masks are not applied.

## Crate Layout

- `crates/epochfs-core`: Platform-independent domain model, platform traits, CAS, WAL/SQLite metadata, write coalescing, versioning, concurrency policies, ReadSet/claims, GC/privacy, and Git bridge.
- `crates/epochfs-linux`: Linux adapter using pure-Rust `fuser` (`/dev/fuse`), `fusermount3`, cgroup v2 / subreaper / `/proc` attribution.
- `crates/epochfs-cli`: `epochfs` CLI binary, per-session multi-view controller (`epochfs view`), and controlled session launcher (`epochfs run`).
- `crates/epochfs-mcp`: Stdio JSON-RPC MCP server binary (`epochfs-mcp`) for coding agent integration.
- `crates/epochfs-win` *(optional Day-11 work, not yet created)*: Planned Windows 11 WinFsp + Job Object adapter implementing the `epochfs-core` platform traits.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
