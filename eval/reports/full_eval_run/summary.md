# EpochFS Evaluation Summary: `full_eval_run`

## 1. Environment & Parameters
- **Collected At (UTC)**: `2026-12-11T09:09:27Z`
- **OS / Kernel**: `Ubuntu 22.04.5 LTS` / `6.18.33.2-microsoft-standard-WSL2`
- **CPU / RAM**: `Intel(R) Core(TM) i5-14500HX` (20 cores) / `7.61 GiB`
- **Rust / fusermount3**: `rustc 1.100.0 (0ef1bc386 2026-11-09)` / `fusermount3 version: 3.10.5`
- **Git Commit**: `4f0179335a43d5248d9ea7933c65f3d7bd4394f6` (branch `main`, dirty=`False`)
- **epochfs SHA256**: `09abd1b5208659721f23510392bf8eaba80bfaf9a3452d7afd8240608abde51c`
- **Workspace FS Types**: `/home/titi/.cache/epochfs-eval`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/full_eval_run/e2`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/full_eval_run/e3_e4`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/full_eval_run/e6_scaling`=`ext2/ext3`, `/home/titi/competition_operatingsystem`=`ext2/ext3`
- **Disclosed Limit**: No sudo available; Linux kernel page cache is not dropped between iterations.
- `bench_params.json`: `{"e2": {"alignment_rule": "Mount with --coalesce-ms 50; per-(rel_path, session) ops are spaced >= 75ms so each Open-Write-Seal emits exactly 1 history event, create folds Create+Seal into 1 Create event, and reads are recorded in readset (--all-versions) once per unique (session, path, hash).", "boundary_ops_per_run": 50, "coalesce_ms": 50, "op_types": ["create", "write", "delete", "rename", "read"], "ops_per_run": 300, "probes_per_run": 10, "quick": false, "runs": 3, "same_key_spacing_ms": 75, "seed": 20261128, "tools": ["python3", "bash", "git", "static_patcher", "touch", "rm", "mv", "cat"], "views": [{"actor": "user:local", "session": "user-main", "view": "ws"}, {"actor": "agent:antigravity", "session": "agy-s1", "view": "ws_agy_a"}, {"actor": "agent:antigravity", "session": "agy-s2", "view": "ws_agy_b"}]}, "e3_e4": {"coalesce_ms_default": 200, "e4_runs": 3, "fork3_base_files": 40, "fork3_branch_edits": 10, "fork3_file_bytes": 16384, "fork3_main_updates": 20, "gc_grace_secs": 0, "gc_keep_events": 1, "include_passthrough": true, "limits_disclosed": ["Linux page cache is not dropped between iterations (no sudo).", "MA-2 patches the 2 preset fixture bugs (TC-FAIL-1, TC-FAIL-2) in scratch copies so cargo test and pytest exit 0.", "E4 CAS directory is <state_dir>/cas (EpochFS implementation path) and WAL/SQLite includes <state_dir>/wal/wal.log + meta.db*.", "E4 raw_write_syscalls is counted directly in Python for MA-3/fork-3way and taken from FUSE stats (raw_write_ops, excluding bypass_raw_ops) for external cargo/pytest in MA-2 so coalescing_ratio reflects tracked writes only.", "In MA-2 EpochFS-Default, epochfs init seeds ~148 KB of agent_bugfix_repo baseline files into cas/ at seq=0 without write events while target/ is bypassed; under V_naive = sum(after_state.size over write events), only src/lib.rs (~1 KB) is counted in v_naive_bytes, yielding negative dedup_saving_pct."], "ma1_files": 2000, "ma1_modify_files": 20, "ma2_patch_preset_bugs": true, "ma2_runs": 3, "ma3_edits_per_round": 4, "ma3_file_bytes": 16384, "ma3_files": 20, "ma3_reads_per_round": 5, "ma3_rounds": 300, "mb1_chunk_bytes": 1048576, "mb1_size_bytes": 134217728, "mb2_file_bytes": 4096, "mb2_files": 1000, "mb2_updates_per_file": 3, "mb3_file_bytes": 4096, "mb3_files": 2000, "mb3_read_bytes": 512, "op1_base_files": 50, "op1_depths": [500, 2000], "quick": false, "runs": 5, "seed": 20261128, "selected_targets": ["E4", "MA-1", "MA-2", "MA-3", "MB-1", "MB-2", "MB-3", "OP-1"]}, "e6_scaling": {"bypass_rules_default": true, "coalesce_ms": 0, "dimensions": ["files", "views", "history"], "lock_wait_share": {"instrumented": false, "reason": "epochfs daemon does not expose WAL/SQLite lock-wait timers; omitted rather than estimated"}, "p95_method": "linear_interpolation", "population_strategy": "Populate lower_dir directly on native ext4 before `epochfs init` for baseline seeding; commit baseline git repository prior to `epochfs init` in `files` dimension; mount with `--coalesce-ms 0` and overwrite existing files via os.O_WRONLY without O_TRUNC on fixed-length payloads (1 Write event per overwrite; 2 events [Create+Write] per O_CREAT|O_EXCL+write; 1 Unlink per delete; 1 Checkpoint per checkpoint), verified via epochfs stats/history.", "quick": false, "runs": 3, "seed": 20261128, "state_dir_size_metric": "state_dir_bytes uses disk allocated bytes (du -s --block-size=1); state_dir_apparent_bytes uses apparent bytes (du -sb)", "tiers": {"files": {"file_counts": [1000, 5000, 20000], "file_size_max": 16384, "file_size_min": 4096, "history_depth": 100}, "history": {"num_files": 2000, "pairs": [[100, 10], [1000, 50], [10000, 200]]}, "views": {"num_files": 2000, "ops_per_view": 200, "view_counts": [1, 2, 4, 8]}}}, "seed": 20261128}`

## 2. E2 Multi-Actor Attribution & ReadSet
### Scenario: `isolated_views` (runs: r1_isolated, r2_isolated, r3_isolated)
#### Overall (All Ops)
- M=900, K=900, Matched=900, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 720 | 180 | 80.00% | 80.00% | 20.00% |
| `session` | 900 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 720 | 180 | 80.00% | 80.00% | 20.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"<unreported>": 120, "agent:antigravity": 480}, "user:local": {"<unreported>": 60, "user:local": 240}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 300}, "agy-s2": {"agy-s2": 300}, "user-main": {"user-main": 300}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 52, "bash": 138}, "cat": {"<unreported>": 60}, "git": {"<unreported>": 14, "git": 72}, "mv": {"mv": 44}, "python3": {"<unreported>": 54, "python3": 244}, "rm": {"rm": 45}, "static_patcher": {"static_patcher": 138}, "touch": {"touch": 39}}`

#### Mutations Only (`history`)
- M=720, K=720, Matched=720, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 720 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"agent:antigravity": 480}, "user:local": {"user:local": 240}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 240}, "agy-s2": {"agy-s2": 240}, "user-main": {"user-main": 240}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 138}, "git": {"git": 72}, "mv": {"mv": 44}, "python3": {"python3": 244}, "rm": {"rm": 45}, "static_patcher": {"static_patcher": 138}, "touch": {"touch": 39}}`

#### Reads Only (`readset`)
- M=180, K=180, Matched=180, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 180 | 0.00% | 0.00% | 100.00% |
| `session` | 180 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 180 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"<unreported>": 120}, "user:local": {"<unreported>": 60}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 60}, "agy-s2": {"agy-s2": 60}, "user-main": {"user-main": 60}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 52}, "cat": {"<unreported>": 60}, "git": {"<unreported>": 14}, "python3": {"<unreported>": 54}}`

### Scenario: `shared_mount_boundary` (runs: r1_shared, r2_shared, r3_shared)
#### Overall (All Ops)
- M=150, K=150, Matched=150, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 119 | 31 | 79.33% | 79.33% | 20.67% |
| `session` | 150 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 119 | 31 | 79.33% | 79.33% | 20.67% |

- Confusion Matrix (`actor`): `{"user:local": {"<unreported>": 31, "user:local": 119}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 150}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 8, "bash": 15}, "cat": {"<unreported>": 14}, "mv": {"mv": 17}, "python3": {"<unreported>": 9, "python3": 45}, "rm": {"rm": 15}, "static_patcher": {"static_patcher": 22}, "touch": {"touch": 5}}`

#### Mutations Only (`history`)
- M=119, K=119, Matched=119, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 119 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 119 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 119 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"user:local": {"user:local": 119}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 119}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 15}, "mv": {"mv": 17}, "python3": {"python3": 45}, "rm": {"rm": 15}, "static_patcher": {"static_patcher": 22}, "touch": {"touch": 5}}`

#### Reads Only (`readset`)
- M=31, K=31, Matched=31, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 31 | 0.00% | 0.00% | 100.00% |
| `session` | 31 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 31 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"user:local": {"<unreported>": 31}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 31}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 8}, "cat": {"<unreported>": 14}, "python3": {"<unreported>": 9}}`

### ReadSet Stale-Detection Probes
- Total Probes=30, Initial Fresh Rate=100.00%
- **Experiment** (n=15): Stale_Detection_Recall=100.00%, False_Fresh_Rate=0.00%, Mutated_Path_Identified=15/15
- **Control** (n=15): Control_Fresh_Specificity=100.00%, False_Stale_Rate=0.00%

## 3. E3 Performance Comparison (Mean ± SD [95% t-CI])
- Warmup rows excluded from stats: `72`

| Experiment | Workload | Metric (Unit) | Config | n | Mean ± SD [95% CI] | Ratio vs Baseline | Retention % |
| :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Baseline-0` | 5 | 12.994 ± 9.200 [1.572, 24.417] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Control-Passthrough` | 5 | 762.171 ± 44.049 [707.478, 816.863] | 58.653x | 5865.35% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `EpochFS-Default` | 5 | 825.980 ± 27.575 [791.742, 860.219] | 63.564x | 6356.40% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Baseline-0` | 5 | 3.556 ± 0.131 [3.394, 3.718] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Control-Passthrough` | 5 | 205.911 ± 17.053 [184.737, 227.085] | 57.901x | 5790.09% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `EpochFS-Default` | 5 | 269.845 ± 21.557 [243.079, 296.611] | 75.879x | 7587.88% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Baseline-0` | 5 | 11.729 ± 0.358 [11.284, 12.174] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Control-Passthrough` | 5 | 1005.763 ± 57.288 [934.632, 1076.895] | 85.749x | 8574.94% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `EpochFS-Default` | 5 | 3203.251 ± 163.540 [3000.192, 3406.310] | 273.103x | 27310.27% |
| `E3` | `MA-1` | `total_ms` (ms) | `Baseline-0` | 5 | 28.280 ± 9.062 [17.029, 39.531] | 1.000x | 100.00% |
| `E3` | `MA-1` | `total_ms` (ms) | `Control-Passthrough` | 5 | 1973.845 ± 100.391 [1849.195, 2098.495] | 69.797x | 6979.69% |
| `E3` | `MA-1` | `total_ms` (ms) | `EpochFS-Default` | 5 | 4299.076 ± 194.382 [4057.723, 4540.429] | 152.019x | 15201.92% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Baseline-0` | 3 | 0.411 ± 0.027 [0.342, 0.479] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Control-Passthrough` | 3 | 1.140 ± 0.048 [1.019, 1.260] | 2.775x | 277.49% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-Default` | 3 | 1.403 ± 0.275 [0.719, 2.087] | 3.417x | 341.66% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-NoBypass` | 3 | 2.356 ± 0.159 [1.962, 2.750] | 5.738x | 573.84% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Baseline-0` | 3 | 0.263 ± 0.031 [0.185, 0.341] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Control-Passthrough` | 3 | 1.142 ± 0.031 [1.064, 1.220] | 4.340x | 434.04% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-Default` | 3 | 1.264 ± 0.098 [1.020, 1.508] | 4.805x | 480.54% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-NoBypass` | 3 | 3.022 ± 0.105 [2.760, 3.283] | 11.484x | 1148.42% |
| `E3` | `MA-2` | `pytest_s` (s) | `Baseline-0` | 3 | 0.132 ± 0.002 [0.127, 0.136] | 1.000x | 100.00% |
| `E3` | `MA-2` | `pytest_s` (s) | `Control-Passthrough` | 3 | 0.174 ± 0.007 [0.156, 0.193] | 1.324x | 132.43% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-Default` | 3 | 0.194 ± 0.008 [0.174, 0.214] | 1.474x | 147.37% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-NoBypass` | 3 | 0.253 ± 0.005 [0.240, 0.265] | 1.917x | 191.75% |
| `E3` | `MA-2` | `total_s` (s) | `Baseline-0` | 3 | 0.806 ± 0.003 [0.798, 0.813] | 1.000x | 100.00% |
| `E3` | `MA-2` | `total_s` (s) | `Control-Passthrough` | 3 | 2.456 ± 0.054 [2.322, 2.590] | 3.049x | 304.90% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-Default` | 3 | 2.862 ± 0.381 [1.916, 3.807] | 3.552x | 355.24% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-NoBypass` | 3 | 5.631 ± 0.255 [4.998, 6.264] | 6.990x | 699.01% |
| `E3` | `MA-3` | `events_per_s` (events/s) | `EpochFS-Default` | 5 | 73.772 ± 3.132 [69.883, 77.660] | N/A | N/A |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Baseline-0` | 5 | 1662.190 ± 183.628 [1434.190, 1890.190] | 1.000x | 100.00% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Control-Passthrough` | 5 | 378.646 ± 22.028 [351.295, 405.997] | 0.228x | 22.78% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `EpochFS-Default` | 5 | 72.150 ± 3.398 [67.931, 76.370] | 0.043x | 4.34% |
| `E3` | `MA-3` | `total_s` (s) | `Baseline-0` | 5 | 0.182 ± 0.020 [0.158, 0.207] | 1.000x | 100.00% |
| `E3` | `MA-3` | `total_s` (s) | `Control-Passthrough` | 5 | 0.795 ± 0.048 [0.734, 0.855] | 4.360x | 436.03% |
| `E3` | `MA-3` | `total_s` (s) | `EpochFS-Default` | 5 | 4.166 ± 0.200 [3.917, 4.414] | 22.859x | 2285.95% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Baseline-0` | 5 | 10.690 ± 0.396 [10.198, 11.183] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Control-Passthrough` | 5 | 56.371 ± 4.997 [50.167, 62.576] | 5.273x | 527.31% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `EpochFS-Default` | 5 | 91.578 ± 5.520 [84.724, 98.431] | 8.566x | 856.63% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Baseline-0` | 5 | 11986.940 ± 458.064 [11418.188, 12555.692] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Control-Passthrough` | 5 | 2284.648 ± 197.753 [2039.110, 2530.187] | 0.191x | 19.06% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `EpochFS-Default` | 5 | 1401.848 ± 85.673 [1295.472, 1508.224] | 0.117x | 11.69% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Baseline-0` | 5 | 49.584 ± 3.550 [45.176, 53.992] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Control-Passthrough` | 5 | 103.792 ± 18.526 [80.790, 126.795] | 2.093x | 209.33% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `EpochFS-Default` | 5 | 248.235 ± 44.485 [193.000, 303.470] | 5.006x | 500.64% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Baseline-0` | 5 | 2592.317 ± 189.062 [2357.568, 2827.065] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Control-Passthrough` | 5 | 1259.718 ± 186.059 [1028.698, 1490.737] | 0.486x | 48.59% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `EpochFS-Default` | 5 | 529.899 ± 99.685 [406.126, 653.671] | 0.204x | 20.44% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Baseline-0` | 5 | 15436.890 ± 1671.420 [13361.582, 17512.198] | 1.000x | 100.00% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Control-Passthrough` | 5 | 3668.671 ± 95.946 [3549.540, 3787.802] | 0.238x | 23.77% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `EpochFS-Default` | 5 | 499.370 ± 10.770 [485.997, 512.742] | 0.032x | 3.23% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Baseline-0` | 5 | 0.287 ± 0.034 [0.246, 0.329] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Control-Passthrough` | 5 | 1.297 ± 0.037 [1.251, 1.343] | 4.512x | 451.21% |
| `E3` | `MB-2` | `p50_ms` (ms) | `EpochFS-Default` | 5 | 9.799 ± 0.248 [9.491, 10.107] | 34.090x | 3409.01% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Baseline-0` | 5 | 0.504 ± 0.065 [0.423, 0.585] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Control-Passthrough` | 5 | 1.725 ± 0.075 [1.632, 1.818] | 3.423x | 342.28% |
| `E3` | `MB-2` | `p95_ms` (ms) | `EpochFS-Default` | 5 | 12.053 ± 0.424 [11.526, 12.579] | 23.913x | 2391.34% |
| `E3` | `MB-2` | `total_ms` (ms) | `Baseline-0` | 5 | 327.115 ± 37.217 [280.905, 373.325] | 1.000x | 100.00% |
| `E3` | `MB-2` | `total_ms` (ms) | `Control-Passthrough` | 5 | 1363.631 ± 35.325 [1319.770, 1407.491] | 4.169x | 416.87% |
| `E3` | `MB-2` | `total_ms` (ms) | `EpochFS-Default` | 5 | 10016.399 ± 218.925 [9744.572, 10288.225] | 30.620x | 3062.04% |
| `E3` | `MB-3` | `total_ms` (ms) | `Baseline-0` | 5 | 9.045 ± 0.919 [7.903, 10.186] | 1.000x | 100.00% |
| `E3` | `MB-3` | `total_ms` (ms) | `Control-Passthrough` | 5 | 853.247 ± 40.447 [803.026, 903.468] | 94.337x | 9433.67% |
| `E3` | `MB-3` | `total_ms` (ms) | `EpochFS-Default` | 5 | 2953.168 ± 160.042 [2754.453, 3151.883] | 326.508x | 32650.82% |
| `E3` | `OP-1` | `checkpoint_d2000_ms` (ms) | `EpochFS-Default` | 5 | 13.972 ± 2.069 [11.404, 16.540] | N/A | N/A |
| `E3` | `OP-1` | `checkpoint_d500_ms` (ms) | `EpochFS-Default` | 5 | 5.725 ± 0.307 [5.343, 6.106] | N/A | N/A |
| `E3` | `OP-1` | `diff_d2000_ms` (ms) | `EpochFS-Default` | 5 | 7.369 ± 1.645 [5.326, 9.411] | N/A | N/A |
| `E3` | `OP-1` | `diff_d500_ms` (ms) | `EpochFS-Default` | 5 | 4.363 ± 0.405 [3.861, 4.866] | N/A | N/A |
| `E3` | `OP-1` | `fork_d2000_ms` (ms) | `EpochFS-Default` | 5 | 54.951 ± 5.001 [48.741, 61.160] | N/A | N/A |
| `E3` | `OP-1` | `fork_d500_ms` (ms) | `EpochFS-Default` | 5 | 45.237 ± 4.569 [39.564, 50.911] | N/A | N/A |
| `E3` | `OP-1` | `history_d2000_ms` (ms) | `EpochFS-Default` | 5 | 4.255 ± 1.407 [2.507, 6.002] | N/A | N/A |
| `E3` | `OP-1` | `history_d500_ms` (ms) | `EpochFS-Default` | 5 | 4.313 ± 1.179 [2.849, 5.777] | N/A | N/A |
| `E3` | `OP-1` | `restore_d2000_ms` (ms) | `EpochFS-Default` | 5 | 47.055 ± 7.132 [38.200, 55.910] | N/A | N/A |
| `E3` | `OP-1` | `restore_d500_ms` (ms) | `EpochFS-Default` | 5 | 42.434 ± 3.270 [38.375, 46.494] | N/A | N/A |

## 4. E4 Storage & Deduplication Metrics
### Workload: `MA-2` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 148557.000 ± 0.000 [148557.000, 148557.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 149264.000 ± 0.000 [149264.000, 149264.000] |
| raw | `raw_write_syscalls` (count) | 3 | 7.000 ± 0.000 [7.000, 7.000] |
| raw | `recorded_version_events` (count) | 3 | 6.000 ± 0.000 [6.000, 6.000] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 149264.000 ± 0.000 [149264.000, 149264.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 241664.000 ± 0.000 [241664.000, 241664.000] |
| raw | `v_head_bytes` (bytes) | 3 | 19481656.000 ± 1.000 [19481653.516, 19481658.484] |
| raw | `v_naive_bytes` (bytes) | 3 | 1040.000 ± 0.000 [1040.000, 1040.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 164214.000 ± 0.000 [164214.000, 164214.000] |
| derived | `coalescing_ratio` (x) | 3 | 1.167 ± 0.000 [1.167, 1.167] |
| derived | `dedup_factor` (x) | 3 | 0.007 ± 0.000 [0.007, 0.007] |
| derived | `dedup_factor_disk` (x) | 3 | 0.004 ± 0.000 [0.004, 0.004] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | -23136.923 ± 0.000 [-23136.923, -23136.923] |
| derived | `dedup_saving_pct` (pct) | 3 | -14252.308 ± 0.000 [-14252.308, -14252.308] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.474 ± 0.000 [0.474, 0.474] |
| derived | `storage_amp` (x) | 3 | 0.016 ± 0.000 [0.016, 0.016] |
| derived | `storage_amp_disk` (x) | 3 | 0.021 ± 0.000 [0.021, 0.021] |

### Workload: `MA-2` (`EpochFS-NoBypass`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 21953643.333 ± 15507.558 [21915120.001, 21992166.666] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 21953644.333 ± 15507.558 [21915121.001, 21992167.666] |
| raw | `raw_write_syscalls` (count) | 3 | 1306.000 ± 0.000 [1306.000, 1306.000] |
| raw | `recorded_version_events` (count) | 3 | 801.000 ± 0.000 [801.000, 801.000] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 21953644.333 ± 15507.558 [21915121.001, 21992167.666] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 22370986.667 ± 15507.206 [22332464.209, 22409509.124] |
| raw | `v_head_bytes` (bytes) | 3 | 19481789.000 ± 0.000 [19481789.000, 19481789.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 40987752.667 ± 0.577 [40987751.232, 40987754.101] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 3086155.333 ± 7280.384 [3068069.658, 3104241.008] |
| derived | `coalescing_ratio` (x) | 3 | 1.630 ± 0.000 [1.630, 1.630] |
| derived | `dedup_factor` (x) | 3 | 1.867 ± 0.001 [1.864, 1.870] |
| derived | `dedup_factor_disk` (x) | 3 | 1.832 ± 0.001 [1.829, 1.835] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 45.420 ± 0.038 [45.326, 45.514] |
| derived | `dedup_saving_pct` (pct) | 3 | 46.439 ± 0.038 [46.345, 46.533] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 1.285 ± 0.000 [1.284, 1.286] |
| derived | `storage_amp_disk` (x) | 3 | 1.307 ± 0.000 [1.306, 1.308] |

### Workload: `MA-3` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `raw_write_syscalls` (count) | 3 | 2420.000 ± 0.000 [2420.000, 2420.000] |
| raw | `recorded_version_events` (count) | 3 | 306.667 ± 0.577 [305.232, 308.101] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_head_bytes` (bytes) | 3 | 331776.000 ± 0.000 [331776.000, 331776.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 5024426.667 ± 9459.307 [5000928.188, 5047925.146] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 602910.667 ± 2842.729 [595848.860, 609972.473] |
| derived | `coalescing_ratio` (x) | 3 | 7.891 ± 0.015 [7.854, 7.928] |
| derived | `dedup_factor` (x) | 3 | 28.527 ± 0.054 [28.394, 28.661] |
| derived | `dedup_factor_disk` (x) | 3 | 28.527 ± 0.054 [28.394, 28.661] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 96.495 ± 0.007 [96.478, 96.511] |
| derived | `dedup_saving_pct` (pct) | 3 | 96.495 ± 0.007 [96.478, 96.511] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 2.348 ± 0.009 [2.327, 2.369] |
| derived | `storage_amp_disk` (x) | 3 | 2.348 ± 0.009 [2.327, 2.369] |

### Workload: `fork-3way` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 208896.000 ± 0.000 [208896.000, 208896.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `raw_write_syscalls` (count) | 3 | 240.000 ± 0.000 [240.000, 240.000] |
| raw | `recorded_version_events` (count) | 3 | 120.000 ± 0.000 [120.000, 120.000] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `v_head_bytes` (bytes) | 3 | 659456.000 ± 0.000 [659456.000, 659456.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 1966080.000 ± 0.000 [1966080.000, 1966080.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 336319.667 ± 37.528 [336226.442, 336412.892] |
| derived | `coalescing_ratio` (x) | 3 | 2.000 ± 0.000 [2.000, 2.000] |
| derived | `dedup_factor` (x) | 3 | 7.619 ± 0.000 [7.619, 7.619] |
| derived | `dedup_factor_disk` (x) | 3 | 7.619 ± 0.000 [7.619, 7.619] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 86.875 ± 0.000 [86.875, 86.875] |
| derived | `dedup_saving_pct` (pct) | 3 | 86.875 ± 0.000 [86.875, 86.875] |
| derived | `gc_reclaim_pct` (pct) | 3 | 19.048 ± 0.000 [19.048, 19.048] |
| derived | `storage_amp` (x) | 3 | 0.901 ± 0.000 [0.901, 0.901] |
| derived | `storage_amp_disk` (x) | 3 | 0.901 ± 0.000 [0.901, 0.901] |

## 5. E6 Scaling Benchmarks
| Dimension | Tier | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | ---: | :--- | ---: | :--- |
| `files` | `1000` | `checkpoint_ms` (ms) | 3 | 4.858 ± 0.776 [2.932, 6.785] |
| `files` | `1000` | `daemon_vm_hwm_kb` (KB) | 3 | 9326.667 ± 68.391 [9156.772, 9496.561] |
| `files` | `1000` | `daemon_vm_hwm_mb` (MB) | 3 | 9.108 ± 0.067 [8.942, 9.274] |
| `files` | `1000` | `fork_ms` (ms) | 3 | 782.747 ± 32.776 [701.327, 864.168] |
| `files` | `1000` | `git_status_ms` (ms) | 3 | 1593.042 ± 108.883 [1322.558, 1863.526] |
| `files` | `1000` | `mount_startup_ms` (ms) | 3 | 24.224 ± 0.455 [23.093, 25.355] |
| `files` | `5000` | `checkpoint_ms` (ms) | 3 | 5.621 ± 0.376 [4.686, 6.556] |
| `files` | `5000` | `daemon_vm_hwm_kb` (KB) | 3 | 12942.667 ± 72.037 [12763.715, 13121.619] |
| `files` | `5000` | `daemon_vm_hwm_mb` (MB) | 3 | 12.639 ± 0.070 [12.465, 12.814] |
| `files` | `5000` | `fork_ms` (ms) | 3 | 4129.870 ± 357.994 [3240.555, 5019.185] |
| `files` | `5000` | `git_status_ms` (ms) | 3 | 7792.086 ± 774.903 [5867.100, 9717.073] |
| `files` | `5000` | `mount_startup_ms` (ms) | 3 | 51.615 ± 10.782 [24.831, 78.399] |
| `files` | `20000` | `checkpoint_ms` (ms) | 3 | 14.623 ± 1.828 [10.081, 19.165] |
| `files` | `20000` | `daemon_vm_hwm_kb` (KB) | 3 | 25974.667 ± 255.573 [25339.782, 26609.551] |
| `files` | `20000` | `daemon_vm_hwm_mb` (MB) | 3 | 25.366 ± 0.250 [24.746, 25.986] |
| `files` | `20000` | `fork_ms` (ms) | 3 | 19520.112 ± 1048.669 [16915.046, 22125.178] |
| `files` | `20000` | `git_status_ms` (ms) | 3 | 32424.265 ± 498.342 [31186.301, 33662.230] |
| `files` | `20000` | `mount_startup_ms` (ms) | 3 | 145.235 ± 20.348 [94.688, 195.782] |
| `history` | `100_10` | `diff_nearest_ms` (ms) | 3 | 6.169 ± 0.174 [5.737, 6.600] |
| `history` | `100_10` | `fsck_ms` (ms) | 3 | 59.696 ± 2.700 [52.988, 66.404] |
| `history` | `100_10` | `history_limit20_ms` (ms) | 3 | 2.207 ± 0.120 [1.908, 2.506] |
| `history` | `100_10` | `restore_ms` (ms) | 3 | 65.544 ± 4.508 [54.345, 76.743] |
| `history` | `100_10` | `state_dir_apparent_bytes` (bytes) | 3 | 22926355.000 ± 198853.200 [22432370.839, 23420339.161] |
| `history` | `100_10` | `state_dir_bytes` (bytes) | 3 | 27189248.000 ± 198940.827 [26695046.160, 27683449.840] |
| `history` | `1000_50` | `diff_nearest_ms` (ms) | 3 | 6.708 ± 0.280 [6.013, 7.403] |
| `history` | `1000_50` | `fsck_ms` (ms) | 3 | 293.258 ± 34.114 [208.512, 378.004] |
| `history` | `1000_50` | `history_limit20_ms` (ms) | 3 | 2.673 ± 0.047 [2.557, 2.789] |
| `history` | `1000_50` | `restore_ms` (ms) | 3 | 74.140 ± 1.141 [71.304, 76.975] |
| `history` | `1000_50` | `state_dir_apparent_bytes` (bytes) | 3 | 32589803.333 ± 269953.109 [31919195.267, 33260411.400] |
| `history` | `1000_50` | `state_dir_bytes` (bytes) | 3 | 38851925.333 ± 159288.239 [38456227.065, 39247623.601] |
| `history` | `10000_200` | `diff_nearest_ms` (ms) | 3 | 7.549 ± 0.529 [6.234, 8.863] |
| `history` | `10000_200` | `fsck_ms` (ms) | 3 | 4131.797 ± 59.204 [3984.725, 4278.870] |
| `history` | `10000_200` | `history_limit20_ms` (ms) | 3 | 4.018 ± 0.378 [3.078, 4.957] |
| `history` | `10000_200` | `restore_ms` (ms) | 3 | 90.778 ± 9.576 [66.990, 114.566] |
| `history` | `10000_200` | `state_dir_apparent_bytes` (bytes) | 3 | 133453333.333 ± 8194460.998 [113096940.101, 153809726.566] |
| `history` | `10000_200` | `state_dir_bytes` (bytes) | 3 | 159582890.667 ± 9490604.654 [136006662.726, 183159118.607] |
| `views` | `1` | `agg_throughput_ops_s` (ops/s) | 3 | 326.092 ± 8.219 [305.675, 346.509] |
| `views` | `1` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `1` | `op_p95_ms` (ms) | 3 | 4.478 ± 0.214 [3.946, 5.011] |
| `views` | `2` | `agg_throughput_ops_s` (ops/s) | 3 | 383.331 ± 26.920 [316.458, 450.204] |
| `views` | `2` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `2` | `op_p95_ms` (ms) | 3 | 8.516 ± 0.992 [6.053, 10.980] |
| `views` | `4` | `agg_throughput_ops_s` (ops/s) | 3 | 398.700 ± 18.710 [352.222, 445.179] |
| `views` | `4` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `4` | `op_p95_ms` (ms) | 3 | 16.361 ± 0.715 [14.585, 18.138] |
| `views` | `8` | `agg_throughput_ops_s` (ops/s) | 3 | 412.420 ± 11.568 [383.684, 441.156] |
| `views` | `8` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `8` | `op_p95_ms` (ms) | 3 | 31.920 ± 0.663 [30.273, 33.567] |
