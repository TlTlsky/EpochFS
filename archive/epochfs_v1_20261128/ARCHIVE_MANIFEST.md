# EpochFS v1 Archive Manifest (`2026-11-28`)

Snapshot created before resetting workspace root on branch `feat/v2-restart` (branched from `titi` at `ef185190701c64429c222400f7b6f4781dc97b97`). Local branches `main` and `titi` were left untouched.

## 1. Archive Files & Checksums

| File | Exact Size (bytes) | Human Size | SHA-256 |
| :--- | ---: | :--- | :--- |
| `epochfs_v1_all_refs.bundle` | `381739` | `373K` | `21818e5d9c4c4bb6d97faea51c85e8c6a8463ce072fe8da4216fac4e50eeb08d` |
| `epochfs_v1_sources_and_docs.tar.gz` | `457336` | `447K` | `8cdecb6d55ae81075c0cff44204504c7e369e7d693b3aae5a8afa3efd31c838f` |

## 2. Recorded Git Ref SHAs

| Ref | Commit SHA | Notes |
| :--- | :--- | :--- |
| `main` (`refs/heads/main`, `refs/remotes/origin/main`) | `8db7467881e6a71b07b5f8313dc4018453b86c02` | `chore(contract): bind zone_b owner to @lmz-666-lmz and align ci_guard CLI examples (#2)` |
| `titi` (`refs/heads/titi`, `refs/remotes/origin/titi`) | `ef185190701c64429c222400f7b6f4781dc97b97` | `fix(m1): align O_APPEND/MAP_SHARED writes, multi-handle H-01 reads, symlink hops, execve & hardlink attribution` |
| `origin/pr/4` (`refs/remotes/origin/pr/4`) | `dd85b3cce038bab0bcabfea7ecfeeef5d45a5242` | Unmerged Member B PR #4 (`benches/`, `scripts/`, `docs/notes_b/`) |
| `origin/Joker.Li-branch` (`refs/remotes/origin/Joker.Li-branch`) | `7b56fcc3a3b55f8574a787c02fc376325aca57cb` | Remote branch preserved in bundle |

## 3. Archive Contents Map (`epochfs_v1_sources_and_docs.tar.gz`)

Top-level directory inside tarball: `epochfs_v1_snapshot/` (`target/` and `.git/` excluded).

- Governance & workspace root:
  - `AGENTS.md`, `README.md`, `Cargo.toml`, `Cargo.lock`, `.gitignore`
  - `.github/` (workflows, `zone_ownership.json`, `scripts/ci_guard.py`, `install_hooks.sh`)
  - `.workflow/` (v1 workflow run artifacts and review logs)
- Documentation (`docs/`):
  - `docs/00_PROPOSAL_MASTER.md`
  - `docs/01_VFS_AND_ATTRIBUTION.md`
  - `docs/02_STORAGE_VERSIONING_CONCURRENCY.md`
  - `docs/03_READSET_KNOWLEDGE_SECURITY.md`
  - `docs/04_BENCHMARK_AND_DELIVERY_PLAN.md`
  - `docs/05_TEAM_AND_GITHUB_WORKFLOW.md`
  - `docs/notes_a/` (including `m1_hv01.md`)
- Rust workspace (`crates/`):
  - `crates/epoch-core/src/`: `cas.rs`, `concurrency.rs`, `epoch_dag.rs`, `fault_point.rs`, `lib.rs`, `recovery.rs`, `restore_fork.rs`, `schema.sql`, `traits.rs`, `types.rs`, `wal_store.rs`
  - `crates/epoch-fuse/src/`: `attribution.rs`, `fs.rs`, `handle.rs`, `inode.rs`, `lib.rs`
  - `crates/epoch-cli/src/`: `cli_args.rs`, `cmd_checkpoint.rs`, `cmd_fork.rs`, `cmd_gc.rs`, `cmd_mount.rs`, `cmd_restore.rs`, `main.rs`
- Unmerged Member B PR #4 snapshot (`member_b_pr4/`, exported from `origin/pr/4`):
  - `member_b_pr4/benches/`: `attribution_ground_truth.py`, `bare_ext4.py`
  - `member_b_pr4/docs/notes_b/`: `m1_hv02.md`
  - `member_b_pr4/scripts/`: `check_env.sh`, `m1_tools.py`, `probe_attribution.py`, `tests/test_m1.py`, `tests/test_m1_bare.py`, `tests/test_m1_env.py`

## 4. One-Line Restore & Extract Commands

- Verify and clone complete Git repository (all refs) from bundle:
  ```bash
  git bundle verify archive/epochfs_v1_20261128/epochfs_v1_all_refs.bundle && git clone archive/epochfs_v1_20261128/epochfs_v1_all_refs.bundle /tmp/epochfs_v1_restored
  ```
- Extract entire source and docs snapshot to `/tmp`:
  ```bash
  tar -xzf archive/epochfs_v1_20261128/epochfs_v1_sources_and_docs.tar.gz -C /tmp
  ```
- Extract a single directory or file (e.g. Member B PR #4 benchmarks/scripts) into `/tmp`:
  ```bash
  tar -xzf archive/epochfs_v1_20261128/epochfs_v1_sources_and_docs.tar.gz -C /tmp epochfs_v1_snapshot/member_b_pr4
  ```
