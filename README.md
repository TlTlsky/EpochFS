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

# ReadSets, derived claims, and cross-agent handoff verification (Day 8)
epochfs readset show --mount ~/ws_agy_a --session agy-s1 --json
epochfs claim add --mount ~/ws_agy_a --session agy-s1 --actor agent:antigravity --kind TestResult --summary "unit tests pass" --json
epochfs claim list --workspace demo --session agy-s1 --status Fresh --json
epochfs claim verify --workspace demo --session agy-s1 --json
# Handoff verification (Day 8)
epochfs handoff export --workspace demo --session agy-s1 --out /tmp/handoff.json --json
epochfs handoff verify --workspace demo /tmp/handoff.json --json

# Git coexistence, security audit, GC/purge, and MCP server (Day 9)
epochfs history --mount ~/ws --op GitTransition --json
epochfs status --workspace demo --security --json
epochfs gc --workspace demo --dry-run --json
epochfs purge --workspace demo --path secrets/leaked.txt --json
epochfs mcp --workspace demo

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
bash scripts/demo_day8.sh
bash scripts/demo_day9.sh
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

## ReadSets, Derived Claims, and Handoff Verification (Day 8)

EpochFS tracks per-session file reads through the FUSE mount (`readsets`) and binds derived claims (`Summary`, `RiskAnalysis`, `TestResult`, `CodeReview`) to the exact BLAKE3 content hashes observed at read time. Subsequent committed writes (from any session, including `Write`, `Truncate`, `Unlink`, `Rename`, `Restore`, or `RecoverySync`) automatically mark affected `Fresh` claims `Stale` and attribute the culprit (`changed_by_actor`, `changed_by_session`, `changed_at_seq`).

### CLI Usage

```bash
# Inspect session ReadSet entries against the current branch tree
epochfs readset show [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] [--session S] [--all-versions] [--json]

# Register a claim bound to the session's latest ReadSet (all paths or --paths subset)
epochfs claim add [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] --session S [--actor A] \
  --kind <Summary|RiskAnalysis|TestResult|CodeReview> --summary TEXT \
  [--paths P...] [--json]

# List stored claims
epochfs claim list [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] [--session S] [--status Fresh|Stale] [--json]

# Live-verify matched claims (all or specified clm-N / N IDs)
epochfs claim verify [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] [--session S] [CLAIM_ID...] [--json]

# Export a self-contained handoff bundle (Fresh claims & matching ReadSet items only)
epochfs handoff export [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] --session S [--checkpoint NAME] [--out FILE] [--json]

# Verify a handoff bundle against the current workspace state
epochfs handoff verify [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] BUNDLE [--strict-tree] [--json]
```

- `--kind` accepts PascalCase (`Summary`, `RiskAnalysis`, `TestResult`, `CodeReview`) as well as case-insensitive kebab/snake aliases (`summary`, `risk-analysis`, `test-result`, `code-review`).
- `--paths` accepts repeated flags (`--paths a.rs --paths b.rs`) or comma-separated lists (`--paths a.rs,b.rs`). Every requested path must already be in the session's `latest_readset` on that branch; unread paths are refused to prevent forging dependencies.
- `handoff export` without `--out` writes the `HandoffBundle` JSON to stdout; with `--out FILE`, it writes the bundle atomically (temp file + rename, mode `0600`) and prints an export summary.

### JSON Output Shapes

- `readset show --json`: JSON array of `ReadSetStatusEntry` (`session_id`, `branch_id`, `rel_path`, `content_hash`, `first_seq`, `last_read_ns`, `current_hash`, `status`: `"Fresh" | "Stale"`).
- `claim add --json`: `ClaimRecord` (`claim_id`, `display_id` `"clm-<id>"`, `branch_id`, `session_id`, `actor_id`, `kind`, `summary`, `dependencies` `[{rel_path, bound_hash, bound_seq}]`, `status`, `created_seq`, `created_ns`, `stale_seq`, `stale_reasons`).
- `claim list --json`: JSON array of `ClaimRecord`.
- `claim verify --json`: `{ "status": "Fresh"|"Stale", "verified_count": N, "stale_count": M, "claims": [ClaimVerifyReport] }`, where each `ClaimVerifyReport` includes `claim_id`, `display_id`, `kind`, `summary`, `session_id`, `branch_id`, `status`, `stored_status`, `covered_dependencies_count`, `stale_reasons` (`path`, `bound_hash`, `current_hash`, `reason`, `changed_by`, `changed_by_actor`, `changed_by_session`, `changed_by_tool`, `changed_at_seq`, `op`), and `coverage_note`.
- `handoff export`:
  - Without `--out`: `HandoffBundle` (`format`: `"epochfs-handoff/v1"`, `workspace_id`, `branch_id`, `session_id`, `exported_seq`, `exported_ns`, `tree_root`, `checkpoint`, `readset`, `claims`, `excluded_stale_claims`, `export_warnings`, `coverage_note`, `bundle_digest`).
  - With `--out FILE --json`: `{ "out", "bundle_digest", "claims", "readset", "excluded_stale_claims", "export_warnings" }`.
- `handoff verify --json`: `HandoffVerifyReport` (`verdict`: `"Accept" | "Reject"`, `status`: `"Fresh" | "Stale"`, `integrity_ok`, `workspace_match`, `branch_id`, `tree_root_match`, `bundle_tree_root`, `current_tree_root`, `checkpoint_present`, `claims`, `readset_changes`, `covered_dependencies_count`, `reject_reasons`, `coverage_note`).

### Exit Codes

| Command | Exit `0` | Exit `3` | Exit `1` |
| :--- | :--- | :--- | :--- |
| `readset show` / `claim list` | Success | — | Operational or argument error |
| `claim add` | Created (`Fresh` or `Stale`-at-birth; prints stderr warning if `Stale` at creation) | — | Empty/unread ReadSet, invalid summary/args, or storage error |
| `claim verify` | All matched claims are `Fresh` | One or more matched claims are `Stale` | Operational error **or zero claims matched** |
| `handoff export` | Exported successfully | — | Missing checkpoint, invalid args, or I/O/storage error |
| `handoff verify` | `verdict == "Accept"` | `verdict == "Reject"` (tampered digest, workspace mismatch, stale claim/readset, or `--strict-tree` root mismatch) | Bundle file read/parse error or storage error |

### Coverage Boundaries & SQLite-Only Durability

- **Coverage boundaries**: ReadSet tracking and claim verification cover only controlled-workspace regular files read through the EpochFS FUSE mount by the attributed session. Reads outside the mount, bypassed paths (`.git/**` and `.epochfsignore` rules), and unregistered reasoning are not covered (`coverage_note` is embedded in verification reports and handoff bundles). Open-for-readwrite (`O_RDWR`) capture on unmodified backing files is best-effort because FUSE does not force `FOPEN_DIRECT_IO` and kernel page-cache hits may satisfy repeat reads without entering user space.
- **SQLite-only durability**: ReadSets (`readsets`) and claims (`claims`, `claim_deps`) are stored exclusively in `meta.db` (SQLite WAL mode) rather than `wal.log` WAL frames; `SCHEMA_VERSION` remains `"1"` with additive migration in `MetaDb::open`. Write-driven stale transitions execute in the same SQLite transaction as `insert_tx` and WAL `apply_committed` replay, and `Stale` is sticky (reverting file bytes back to the original content does not restore `Fresh`). Uncommitted FUSE writes are flushed via `try_flush_branch_daemon` before CLI reads, registration, verification, and export.

## Git Coexistence, Security, GC/Purge, and MCP (Day 9)

### CLI Usage

```bash
# Inspect GitTransition milestone events (Commit, Switch, Reset, Rebase, Merge, Other)
epochfs history [--lower P | --state-dir P | --workspace NAME | --mount P] \
  --op GitTransition [--limit 50] [--json]

# Audit active sensitive-path rules, redaction rules, state_dir/meta.db permissions, and limits
epochfs status [--lower P | --state-dir P | --workspace NAME | --mount P] --security [--json]

# Reference-counted CAS garbage collection (offline; --dry-run also allowed when mounted)
epochfs gc [--lower P | --state-dir P | --workspace NAME | --mount P] \
  [--branch B] [--dry-run] [--grace-secs 300] [--keep-events N] [--json]

# Physically wipe unshared CAS objects, lost+found entries, staging files, and metadata for a deleted path
epochfs purge [--lower P | --state-dir P | --workspace NAME | --mount P] \
  --path REL_PATH [--dry-run] [--json]

# Run synchronous stdio JSON-RPC 2.0 MCP server for Antigravity / MCP clients
epochfs mcp [--lower P | --state-dir P | --workspace NAME | --mount P]
```

### JSON Output Shapes

- `history --op GitTransition --json`: array of `WorkspaceEvent` entries with `op: "GitTransition"`, `rel_path: ".git/HEAD"`, `meta.git_head_before`, `meta.git_head_after`, and `meta.audit_reason` formatted as `"git_op=<Commit|Switch|Reset|Rebase|Merge|Other>;branch_before=<name|detached|none>;branch_after=<name|detached|none>"`.
- `status --security --json`: `{ "sensitive_rules": [...], "redaction_rules": ["openai", "github", "aws", "bearer", "private_key"], "redaction_rule_count": 5, "state_dir": { "path", "mode", "mode_ok" }, "meta_db_mode_ok": bool, "large_file_threshold_bytes": 67108864, "env_capture": "whitelist:EPOCHFS_SESSION_TOKEN" }`.
- `gc --json`: `GcReport` (`dry_run`, `objects_scanned`, `live_objects`, `deleted_objects`, `deleted_bytes`, `skipped_recent`, `tombstoned`).
- `purge --json`: `PurgeReport` (`path`, `dry_run`, `purged_objects`, `shared_objects_kept`, `events_scrubbed`, `lost_found_removed`, `checkpoints_affected`, `purge_event_seq`).
- `epochfs mcp` (`tools/call`): returns `{ "content": [{"type": "text", "text": "..."}], "structuredContent": <object_with_exit_code_or_data_wrapper>, "isError": bool }` across 8 tools (`workspace_status`, `workspace_history`, `workspace_diff`, `workspace_checkpoint`, `workspace_readset`, `claim_register`, `claim_check`, `handoff_verify`). Object outputs (including `workspace_diff`) merge `"exit_code": N` directly into the JSON object, while array outputs (`workspace_history`, `workspace_readset`) are wrapped as `{ "data": [...], "exit_code": N }`.

### Exit Codes

| Command / Call | Exit `0` (`isError: false`) | Exit `3` (`isError: false` in MCP) | Exit `1` / JSON-RPC Error |
| :--- | :--- | :--- | :--- |
| `status --security` | Success | — | Workspace resolution or argument error |
| `gc` / `purge` (non-`--dry-run`) | Completed cleanly | — | Mounted/locked workspace, target path still exists (`purge`), or storage error |
| `epochfs mcp` (`claim_check` / `handoff_verify`) | `Fresh` / `Accept` (`exit_code: 0`) | `Stale` / `Reject` (`exit_code: 3`, `isError: false`) | Operational failure (`isError: true`) or JSON-RPC `-32700`/`-32600`/`-32601`/`-32602` |

### Coverage Boundaries

- **`.git/**` is not time-travelled**: `.git/**` passes directly through to `lower_dir` (preserving `O_EXCL` lockfiles, `0444` loose objects, and atomic renames) with zero CAS writes and zero `.epochfs-conflict.*` sidecars. `epochfs restore` / `rollback` explicitly skip `.git/**`, leaving Git `HEAD` and objects intact (`git fsck --full` clean). `.git` gitdir files (worktrees/submodules) are not tracked for `GitTransition` events.
- **Sensitive path rules**: Default exclusions (`.env`, `.env.*`, `*.pem`, `*.key`, `*credentials*`, `id_rsa*`) plus custom `secret:<glob>` lines in `.epochfsignore` are emitted as `BypassWrite` metadata (`bypass:secret:<rule>`, `content_hash: null`) and never enter CAS or `readsets`. `epochfs restore` leaves sensitive files untouched.
- **Redaction limitations**: Built-in regex-free scanners (`openai`, `github`, `aws`, `bearer`, `private_key`) redact `claim` summaries, checkpoint `note`s, `handoff` exports, and `audit_reason`s to `[REDACTED:<rule>]`, and attribution only whitelists `EPOCHFS_SESSION_TOKEN` from `/proc/<pid>/environ`. Unmatched custom tokens written into tracked source files still enter local `0700` CAS storage until deleted and erased with `epochfs purge --path <file>`.
- **Large files (`>64 MiB`)**: Files exceeding `67108864` bytes (`64 MiB`) degrade to metadata-only event tracking and are not copied into CAS.

### Antigravity `mcp_config.json` Snippet

See [docs/mcp_config.example.json](docs/mcp_config.example.json) for a ready-to-adapt MCP server entry (never modifies your local Antigravity config automatically):

```json
{
  "mcpServers": {
    "epochfs": {
      "command": "/path/to/epochfs",
      "args": [
        "mcp",
        "--workspace",
        "demo"
      ]
    }
  }
}
```

## Live Antigravity E2E & Bypass Tuning (Day 10)

### Mount Mode Flags (for E3 / E4 Comparison)

```bash
# Default EpochFS mount (bypass enabled for build caches, .git/**, secrets, conflict sidecars)
epochfs mount --lower P --mountpoint MNT

# Disable non-critical build/cache bypass rules while still protecting .git/**, secret: rules, and conflict sidecars
epochfs mount --lower P --mountpoint MNT --no-bypass

# Pure FUSE pass-through control mode (no WAL/CAS/SQLite state files; main branch only)
epochfs mount --passthrough --lower P --mountpoint MNT
```

### Benchmark Fixture & E2E Demo

- [`fixtures/agent_bugfix_repo/`](fixtures/agent_bugfix_repo): Standalone polyglot fixture (excluded from root Cargo workspace) with 12 source files (6 Python under `py_audit/`, 6 Rust under `src/`) and 8 unit/integration tests (`tests/test_py_audit.py` 4 pytest tests, `tests/integration_quota.rs` 4 Rust integration tests). Two preset off-by-one bugs (`TC-FAIL-1` in `py_audit/shared_core.py` and `TC-FAIL-2` in `src/quota.rs`) fail 2/8 before fixes and pass 8/8 after.
- [`scripts/demo_e2e.sh`](scripts/demo_e2e.sh): Self-contained end-to-end verification and live orchestration script supporting:
  - `--agent replay`: Deterministic offline replay driven by [`fixtures/agent_bugfix_repo/replay_trace.json`](fixtures/agent_bugfix_repo/replay_trace.json) across `ws_agy_a` (`agy-s1`), `ws_agy_b` (`agy-s2`), `epochfs mcp` stdio JSON-RPC, `static_patcher`, cross-session `Stale` / `Reject` detection, `epochfs run`, `restore`, `fork`/`diff`, `git commit` + `git fsck --full`, clean unmount, and `epochfs fsck --check-only --verify-content`.
  - `--agent live` (`--setup-live` / `--finalize-live` / `--check-setup`): Stages `ws`, `ws_agy_a` (`L3 MountView`, `agy-s1`), and `ws_agy_b` (`L3 MountView`, `agy-s2`), waits for live Antigravity sessions, then runs verification drills and exports evidence with redacted session transcripts.

### Live Evidence & Benchmark Summary (`eval/raw_results/day10_antigravity_live/`)

Evidence exported in [`eval/raw_results/day10_antigravity_live/`](eval/raw_results/day10_antigravity_live) from two live Antigravity sessions (`agy-s1`, `agy-s2`) plus a shared-mount (`ws`) boundary probe:
- **Dual-session attribution & stale detection**: `events.jsonl` captures 58 events (`12` `agy-s1` and `25` `agy-s2` at `L3 MountView`, plus `17` `antigravity-shared` at `L2 ProcLineage` including `shared_notes.md` write seq 39 and `git commit` `GitTransition` seq 60). Cross-session edit to `py_audit/shared_core.py` by `agy-s2` (seq 36) transitions `agy-s1` claim `clm-2` to `Stale` (`changed_by_session: "agy-s2"`) and causes `handoff_verify` on `handoff_agy_s1.json` to return `Reject` (`tree_root_match: false`).
- **Final integrity**: `8/8` tests pass (`pytest` 4/4, `cargo test` 4/4), `36` bypass events, `27` `tree_entries` (`0` `target/` entries), `restore` & `fork` drills verified, `git fsck --full` clean, zero leftover mounts, and offline `fsck` `ok: true` with `dangling_refs: 0`.
- **Bypass tuning benchmark** ([`bypass_tuning_benchmark.json`](eval/raw_results/day10_antigravity_live/bypass_tuning_benchmark.json), 1 warmup + 3 measured rounds of `rm -rf target && cargo build && cargo test` on fixed `agent_bugfix_repo`, native `ext2/ext3` / ext4):

| Configuration | Mean (s) | Median (s) | Stddev (s) | Overhead vs `Baseline-ext4` | `BypassWrite` | `tree_entries` | CAS + SQLite (B) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Baseline-ext4` | 0.517 | 0.512 | 0.022 | — | 0 | — | 0 |
| `Control-Passthrough` | 1.608 | 1.611 | 0.012 | +1091.2 ms (+211.00%) | 0 | — | 0 |
| `EpochFS-Default` | 1.780 | 1.771 | 0.036 | +1263.3 ms (+244.26%) | 9 | 27 | 181,330 |
| `EpochFS-NoBypass` | 3.449 | 3.435 | 0.048 | +2931.8 ms (+566.88%) | 0 | 188 | 24,268,575 |

## Day 11: Automated Evaluation Suite & Windows 11 Adapter

Reproduce the full E2/E3/E4/E6 benchmark pipeline (`scripts/bench_attribution.py`, `scripts/bench_perf_storage.py`, `scripts/bench_scaling.py`, and pure-stdlib `scripts/calc_stats.py`) with one command:

```bash
# Full-scale run (N=5 for E3 micro/macro/OP-1, N=3 for MA-2/E2/E4/E6)
bash scripts/eval_all.sh --run-id <id>

# Fast smoke run
bash scripts/eval_all.sh --run-id smoke_check --quick
```

Full archived run artifacts: [`eval/raw_results/day11_full_20261205/`](eval/raw_results/day11_full_20261205), [`eval/reports/day11_full_20261205/summary.md`](eval/reports/day11_full_20261205/summary.md), and [`eval/reports/day11_full_20261205/summary.json`](eval/reports/day11_full_20261205/summary.json) (WSL2 Ubuntu 22.04.5 LTS, kernel `6.18.33.2-microsoft-standard-WSL2`, native `ext4` / `ext2/ext3`, Intel i5-14500HX 20 cores, 7.61 GiB RAM).

### E2: Multi-Actor Ground-Truth Attribution & ReadSet Probes

| Scenario / Slice | GT (`M`) | Pred (`K`) | Matched | `FNR` | Actor Acc | Session Acc | Tool Acc |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `isolated_views` — Overall | 900 | 900 | 900 | 0.00% | 80.00% | 100.00% | 80.00% |
| `isolated_views` — Mutations (`history`) | 720 | 720 | 720 | 0.00% | 100.00% | 100.00% | 100.00% |
| `isolated_views` — Reads (`readset`) | 180 | 180 | 180 | 0.00% | 0.00% | 100.00% | 0.00% |
| `shared_mount_boundary` — Overall | 150 | 150 | 150 | 0.00% | 79.33% | 100.00% | 79.33% |
| `shared_mount_boundary` — Mutations (`history`) | 119 | 119 | 119 | 0.00% | 100.00% | 100.00% | 100.00% |

- **ReadSet Stale-Detection Probes** (30 total: 15 `experiment`, 15 `control`): `Initial Fresh Rate = 100.00%`, `Stale_Detection_Recall = 100.00%` (`15/15` mutated paths identified), `False_Fresh_Rate = 0.00%`, `Control_Fresh_Specificity = 100.00%`, `False_Stale_Rate = 0.00%`.

### E3: Three-Way Performance Comparison (Mean ± SD [95% *t*-CI], Warmup Excluded)

| Workload | Metric (Unit) | `Baseline-0` | `Control-Passthrough` | `EpochFS-Default` | `EpochFS-NoBypass` |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `MB-1` (128 MiB, `n=5`) | `write_throughput` (MB/s) | 1463.355 ± 303.281 | 827.827 ± 54.526 | 409.241 ± 46.147 | — |
| `MB-1` (128 MiB, `n=5`) | `read_throughput` (MB/s) | 10398.282 ± 286.343 | 1741.281 ± 196.093 | 1008.880 ± 149.020 | — |
| `MB-2` (1000×4 KiB, `n=5`) | `ops_per_sec` (ops/s) | 9469.075 ± 1182.603 | 2213.151 ± 61.083 | 294.945 ± 27.309 | — |
| `MB-3` (2000 files, `n=5`) | `total_ms` (ms) | 14.512 ± 2.831 | 1425.769 ± 69.580 | 5087.627 ± 152.843 | — |
| `MA-1` (2000-file git, `n=5`) | `total_ms` (ms) | 33.426 ± 4.011 | 2896.456 ± 121.832 | 6543.131 ± 115.289 | — |
| `MA-2` (`agent_bugfix_repo`, `n=3`) | `total_s` (s) | 1.205 ± 0.249 | 3.445 ± 0.112 | 4.582 ± 0.361 | 9.065 ± 0.248 |
| `MA-2` (`agent_bugfix_repo`, `n=3`) | `cargo_incremental_s` (s) | 0.359 ± 0.036 | 1.599 ± 0.090 | 2.261 ± 0.396 | 4.837 ± 0.210 |
| `MA-3` (300 rounds, `n=5`) | `total_s` (s) | 0.245 ± 0.026 | 1.347 ± 0.067 | 7.560 ± 0.306 | — |

- **`MA-2` `.epochfsignore` bypass speedup**: `9.065 s` (`EpochFS-NoBypass`) -> `4.582 s` (`EpochFS-Default`) = **1.98x** end-to-end speedup (`2.14x` on `cargo_incremental_s`).
- **`OP-1` Time-Travel CLI Latency (`EpochFS-Default`, `n=5`)**:

| Depth | `checkpoint` (ms) | `history` (ms) | `diff` (ms) | `fork` (ms) | `restore` (ms) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `500` events | 9.455 ± 0.783 | 5.782 ± 1.532 | 7.368 ± 0.997 | 88.897 ± 3.858 | 96.229 ± 7.041 |
| `2000` events | 19.315 ± 1.307 | 6.735 ± 1.790 | 10.534 ± 0.981 | 97.148 ± 13.982 | 90.165 ± 19.617 |

### E4: Storage Efficiency, Coalescing & `epochfs gc` (`n=3`)

| Workload (`Config`) | `DedupSaving` (%) | `DedupFactor` | `CoalescingRatio` | `StorageAmp` | `GC_ReclaimRate` (%) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `MA-3` (`EpochFS-Default`) | 96.584 ± 0.013 | 29.271x | 7.691x | 2.376x | 0.000 |
| `fork-3way` (`EpochFS-Default`) | 86.875 ± 0.000 | 7.619x | 1.978x | 0.907x | 19.048 |
| `MA-2` (`EpochFS-NoBypass`) | 46.444 ± 0.049 | 1.867x | 1.630x | 1.286x | 0.000 |
| `MA-2` (`EpochFS-Default`) | -14252.308 ± 0.000 | 0.007x | 1.167x | 0.016x | 0.474 |

### E6: Scaling Across Files, Concurrent Views, and History Depth (`n=3`)

| Dimension | Tier | Key Metrics (Mean ± SD) |
| :--- | :--- | :--- |
| `files` | `1000` / `5000` / `20000` | `checkpoint_ms`: `7.870 ± 0.996` / `9.078 ± 1.356` / `20.534 ± 2.890`; `daemon_vm_hwm_mb`: `9.124` / `12.638` / `25.678` MB; `fork_ms`: `1631.0` / `7279.4` / `33197.0` ms |
| `views` | `1` / `2` / `4` / `8` | `attribution_accuracy`: `1.000 ± 0.000` across all 4 tiers; `agg_throughput_ops_s`: `186.6` / `202.6` / `215.9` / `215.1` ops/s; `op_p95_ms`: `7.68` / `16.28` / `31.68` / `61.85` ms |
| `history` | `100_10` / `1000_50` / `10000_200` | `history_limit20_ms`: `3.823` / `4.628` / `5.751` ms; `diff_nearest_ms`: `10.030` / `10.708` / `12.045` ms; `restore_ms`: `101.686` / `137.514` / `212.385` ms; `fsck_ms`: `92.312` / `489.363` / `5666.058` ms |

### Windows 11 Platform Extension (`epochfs-win`)

See [`docs/WINDOWS.md`](docs/WINDOWS.md) and [`eval/raw_results/day11_windows/demo.json`](eval/raw_results/day11_windows/demo.json) (built and verified via `./scripts/build_win.sh --check --test --demo`; 90.67% shared-core reuse ratio vs. the `epochfs-win` adapter library):
- **Verified**: `x86_64-pc-windows-gnu` cross-compilation (`zig` + `cargo-zigbuild`); `WinFsDispatcher` on real Windows 11 NTFS via WSL2 interop (case-insensitive canonicalization, `FILE_SHARE_*` conflict enforcement -> `STATUS_SHARING_VIOLATION`, `delete_pending` / `FILE_DELETE_ON_CLOSE` -> `STATUS_DELETE_PENDING` + unlink on last close, checkpoint & restore); `WinJobLauncher` (`CREATE_SUSPENDED` + Job Object assignment + `ResumeThread`) + `WinAttributionProbe` (`L3` + `tool: "cmd"` via `IsProcessInJob`); `12/12` lib unit tests + `4/4` `tests/windows_ntfs.rs` Windows NTFS interop tests passing; `demo.json` `ok: true`.
- **Not Verified**: Live WinFsp kernel-mounted drive letter (`Z:\`) over `winfsp-x64.dll` FFI, because the WinFsp MSI kernel driver requires Windows Administrator privileges and is not installed (`WinFspSessionHost` returns explicit `Unsupported` pointing to `docs/WINDOWS.md`).

### Known Limits

- **No WinFsp kernel drive mount**: WinFsp MSI is not installed without Windows admin privileges; Windows verification covers `WinFsDispatcher`, Job Object containment, and NTFS I/O in-process (`docs/WINDOWS.md`).
- **Page cache not dropped**: Without `sudo`, Linux kernel page cache is not purged between E3/E6 benchmark iterations (`env_manifest.json` / `bench_params.json` disclose this explicitly).
- **E6 `lock_wait_share` uninstrumented**: `epochfs` does not expose internal WAL/SQLite lock-wait timers, so `lock_wait_share` is omitted (`not_instrumented`) rather than estimated.
- **`MA-2 EpochFS-Default` negative `dedup_saving_pct`**: `epochfs init` seeds ~148 KB of `agent_bugfix_repo` baseline files into `cas/` at `seq=0` without write events while `target/` is bypassed; under $V_{\text{naive}} = \sum \text{size}(e.\text{after\_state})$ over write events, only `src/lib.rs` (~1,040 B) enters `v_naive_bytes`, yielding `-14252.308%`.
- **`readset` `actor`/`tool` fields**: `epochfs readset show --json` tracks `(session_id, rel_path, content_hash)` without `actor` or `tool`, so `readset` rows in `attribution_pred.jsonl` keep `actor=null, tool=null` (`<unreported>` in overall confusion matrices, while `session` scores `100.00%`).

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
- `crates/epochfs-win`: Windows 11 thin adapter (`WinFsDispatcher`, `FILE_SHARE_*` & `delete_pending` semantics, Job Object `WinJobLauncher`, Win32 `WinAttributionProbe`, and `WinFspSessionHost` absence guard) implementing `epochfs-core` platform traits (see [`docs/WINDOWS.md`](docs/WINDOWS.md)).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
