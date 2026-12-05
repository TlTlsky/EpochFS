# EpochFS Evaluation Summary: `day11_full_20261205`

## 1. Environment & Parameters
- **Collected At (UTC)**: `2026-12-05T13:18:51Z`
- **OS / Kernel**: `Ubuntu 22.04.5 LTS` / `6.18.33.2-microsoft-standard-WSL2`
- **CPU / RAM**: `Intel(R) Core(TM) i5-14500HX` (20 cores) / `7.61 GiB`
- **Rust / fusermount3**: `rustc 1.100.0 (0ef1bc386 2026-11-09)` / `fusermount3 version: 3.10.5`
- **Git Commit**: `5db998be78b8086c31d0bd6920ebbc64961dd570` (branch `feat/v2-restart`, dirty=`True`)
- **epochfs SHA256**: `12adc2955b7c4163adbeb6d1406122b14722645d90c92a7f16f03ef667718130`
- **Workspace FS Types**: `/home/titi/.cache/epochfs-eval`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/day11_full_20261205/e6_scaling`=`ext2/ext3`, `/home/titi/competition_operatingsystem`=`ext2/ext3`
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
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 64, "bash": 140}, "cat": {"<unreported>": 61}, "git": {"<unreported>": 7, "git": 69}, "mv": {"mv": 57}, "python3": {"<unreported>": 48, "python3": 234}, "rm": {"rm": 45}, "static_patcher": {"static_patcher": 129}, "touch": {"touch": 46}}`

#### Mutations Only (`history`)
- M=720, K=720, Matched=720, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 720 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"agent:antigravity": 480}, "user:local": {"user:local": 240}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 240}, "agy-s2": {"agy-s2": 240}, "user-main": {"user-main": 240}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 140}, "git": {"git": 69}, "mv": {"mv": 57}, "python3": {"python3": 234}, "rm": {"rm": 45}, "static_patcher": {"static_patcher": 129}, "touch": {"touch": 46}}`

#### Reads Only (`readset`)
- M=180, K=180, Matched=180, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 180 | 0.00% | 0.00% | 100.00% |
| `session` | 180 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 180 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"<unreported>": 120}, "user:local": {"<unreported>": 60}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 60}, "agy-s2": {"agy-s2": 60}, "user-main": {"user-main": 60}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 64}, "cat": {"<unreported>": 61}, "git": {"<unreported>": 7}, "python3": {"<unreported>": 48}}`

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
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 10, "bash": 12}, "cat": {"<unreported>": 13}, "mv": {"mv": 13}, "python3": {"<unreported>": 8, "python3": 49}, "rm": {"rm": 16}, "static_patcher": {"static_patcher": 24}, "touch": {"touch": 5}}`

#### Mutations Only (`history`)
- M=119, K=119, Matched=119, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 119 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 119 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 119 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"user:local": {"user:local": 119}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 119}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 12}, "mv": {"mv": 13}, "python3": {"python3": 49}, "rm": {"rm": 16}, "static_patcher": {"static_patcher": 24}, "touch": {"touch": 5}}`

#### Reads Only (`readset`)
- M=31, K=31, Matched=31, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 31 | 0.00% | 0.00% | 100.00% |
| `session` | 31 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 31 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"user:local": {"<unreported>": 31}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 31}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 10}, "cat": {"<unreported>": 13}, "python3": {"<unreported>": 8}}`

### ReadSet Stale-Detection Probes
- Total Probes=30, Initial Fresh Rate=100.00%
- **Experiment** (n=15): Stale_Detection_Recall=100.00%, False_Fresh_Rate=0.00%, Mutated_Path_Identified=15/15
- **Control** (n=15): Control_Fresh_Specificity=100.00%, False_Stale_Rate=0.00%

## 3. E3 Performance Comparison (Mean ± SD [95% t-CI])
- Warmup rows excluded from stats: `72`

| Experiment | Workload | Metric (Unit) | Config | n | Mean ± SD [95% CI] | Ratio vs Baseline | Retention % |
| :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Baseline-0` | 5 | 12.396 ± 1.792 [10.171, 14.621] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Control-Passthrough` | 5 | 1130.100 ± 82.418 [1027.767, 1232.434] | 91.167x | 9116.72% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `EpochFS-Default` | 5 | 1165.258 ± 69.601 [1078.839, 1251.678] | 94.003x | 9400.34% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Baseline-0` | 5 | 4.875 ± 0.731 [3.967, 5.783] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Control-Passthrough` | 5 | 297.044 ± 33.843 [255.023, 339.065] | 60.932x | 6093.23% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `EpochFS-Default` | 5 | 359.154 ± 12.298 [343.885, 374.424] | 73.673x | 7367.29% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Baseline-0` | 5 | 16.155 ± 1.983 [13.693, 18.617] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Control-Passthrough` | 5 | 1469.312 ± 70.849 [1381.342, 1557.281] | 90.951x | 9095.10% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `EpochFS-Default` | 5 | 5018.718 ± 101.796 [4892.324, 5145.112] | 310.661x | 31066.08% |
| `E3` | `MA-1` | `total_ms` (ms) | `Baseline-0` | 5 | 33.426 ± 4.011 [28.445, 38.407] | 1.000x | 100.00% |
| `E3` | `MA-1` | `total_ms` (ms) | `Control-Passthrough` | 5 | 2896.456 ± 121.832 [2745.184, 3047.727] | 86.653x | 8665.31% |
| `E3` | `MA-1` | `total_ms` (ms) | `EpochFS-Default` | 5 | 6543.131 ± 115.289 [6399.983, 6686.279] | 195.750x | 19575.05% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Baseline-0` | 3 | 0.680 ± 0.217 [0.140, 1.219] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Control-Passthrough` | 3 | 1.619 ± 0.022 [1.565, 1.673] | 2.382x | 238.24% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-Default` | 3 | 2.010 ± 0.126 [1.697, 2.324] | 2.958x | 295.77% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-NoBypass` | 3 | 3.860 ± 0.062 [3.705, 4.015] | 5.679x | 567.89% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Baseline-0` | 3 | 0.359 ± 0.036 [0.270, 0.448] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Control-Passthrough` | 3 | 1.599 ± 0.090 [1.375, 1.822] | 4.455x | 445.50% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-Default` | 3 | 2.261 ± 0.396 [1.276, 3.246] | 6.301x | 630.12% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-NoBypass` | 3 | 4.837 ± 0.210 [4.315, 5.358] | 13.480x | 1347.99% |
| `E3` | `MA-2` | `pytest_s` (s) | `Baseline-0` | 3 | 0.166 ± 0.008 [0.147, 0.185] | 1.000x | 100.00% |
| `E3` | `MA-2` | `pytest_s` (s) | `Control-Passthrough` | 3 | 0.227 ± 0.013 [0.196, 0.259] | 1.368x | 136.84% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-Default` | 3 | 0.310 ± 0.027 [0.244, 0.377] | 1.870x | 187.01% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-NoBypass` | 3 | 0.368 ± 0.030 [0.293, 0.443] | 2.216x | 221.58% |
| `E3` | `MA-2` | `total_s` (s) | `Baseline-0` | 3 | 1.205 ± 0.249 [0.585, 1.824] | 1.000x | 100.00% |
| `E3` | `MA-2` | `total_s` (s) | `Control-Passthrough` | 3 | 3.445 ± 0.112 [3.166, 3.724] | 2.860x | 286.00% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-Default` | 3 | 4.582 ± 0.361 [3.685, 5.479] | 3.804x | 380.38% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-NoBypass` | 3 | 9.065 ± 0.248 [8.448, 9.681] | 7.525x | 752.54% |
| `E3` | `MA-3` | `events_per_s` (events/s) | `EpochFS-Default` | 5 | 41.561 ± 1.686 [39.467, 43.654] | N/A | N/A |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Baseline-0` | 5 | 1237.348 ± 141.089 [1062.165, 1412.530] | 1.000x | 100.00% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Control-Passthrough` | 5 | 223.103 ± 10.742 [209.765, 236.441] | 0.180x | 18.03% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `EpochFS-Default` | 5 | 39.734 ± 1.632 [37.707, 41.760] | 0.032x | 3.21% |
| `E3` | `MA-3` | `total_s` (s) | `Baseline-0` | 5 | 0.245 ± 0.026 [0.212, 0.278] | 1.000x | 100.00% |
| `E3` | `MA-3` | `total_s` (s) | `Control-Passthrough` | 5 | 1.347 ± 0.067 [1.264, 1.431] | 5.502x | 550.23% |
| `E3` | `MA-3` | `total_s` (s) | `EpochFS-Default` | 5 | 7.560 ± 0.306 [7.181, 7.940] | 30.877x | 3087.70% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Baseline-0` | 5 | 12.317 ± 0.329 [11.909, 12.725] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Control-Passthrough` | 5 | 74.349 ± 9.354 [62.734, 85.963] | 6.036x | 603.63% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `EpochFS-Default` | 5 | 128.803 ± 16.372 [108.475, 149.131] | 10.457x | 1045.74% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Baseline-0` | 5 | 10398.282 ± 286.343 [10042.746, 10753.817] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Control-Passthrough` | 5 | 1741.281 ± 196.093 [1497.803, 1984.759] | 0.167x | 16.75% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `EpochFS-Default` | 5 | 1008.880 ± 149.020 [823.851, 1193.910] | 0.097x | 9.70% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Baseline-0` | 5 | 90.398 ± 17.840 [68.247, 112.549] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Control-Passthrough` | 5 | 155.197 ± 10.940 [141.614, 168.781] | 1.717x | 171.68% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `EpochFS-Default` | 5 | 315.923 ± 35.112 [272.326, 359.519] | 3.495x | 349.48% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Baseline-0` | 5 | 1463.355 ± 303.281 [1086.788, 1839.922] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Control-Passthrough` | 5 | 827.827 ± 54.526 [760.125, 895.529] | 0.566x | 56.57% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `EpochFS-Default` | 5 | 409.241 ± 46.147 [351.943, 466.540] | 0.280x | 27.97% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Baseline-0` | 5 | 9469.075 ± 1182.603 [8000.704, 10937.446] | 1.000x | 100.00% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Control-Passthrough` | 5 | 2213.151 ± 61.083 [2137.308, 2288.994] | 0.234x | 23.37% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `EpochFS-Default` | 5 | 294.945 ± 27.309 [261.036, 328.853] | 0.031x | 3.11% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Baseline-0` | 5 | 0.479 ± 0.051 [0.416, 0.542] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Control-Passthrough` | 5 | 2.145 ± 0.067 [2.062, 2.228] | 4.477x | 447.73% |
| `E3` | `MB-2` | `p50_ms` (ms) | `EpochFS-Default` | 5 | 16.427 ± 1.542 [14.512, 18.342] | 34.290x | 3429.05% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Baseline-0` | 5 | 0.829 ± 0.153 [0.639, 1.019] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Control-Passthrough` | 5 | 3.008 ± 0.117 [2.863, 3.154] | 3.627x | 362.74% |
| `E3` | `MB-2` | `p95_ms` (ms) | `EpochFS-Default` | 5 | 21.778 ± 2.303 [18.918, 24.637] | 26.258x | 2625.85% |
| `E3` | `MB-2` | `total_ms` (ms) | `Baseline-0` | 5 | 534.462 ± 64.600 [454.252, 614.672] | 1.000x | 100.00% |
| `E3` | `MB-2` | `total_ms` (ms) | `Control-Passthrough` | 5 | 2260.609 ± 62.808 [2182.623, 2338.595] | 4.230x | 422.97% |
| `E3` | `MB-2` | `total_ms` (ms) | `EpochFS-Default` | 5 | 17072.329 ± 1620.797 [15059.876, 19084.781] | 31.943x | 3194.30% |
| `E3` | `MB-3` | `total_ms` (ms) | `Baseline-0` | 5 | 14.512 ± 2.831 [10.996, 18.027] | 1.000x | 100.00% |
| `E3` | `MB-3` | `total_ms` (ms) | `Control-Passthrough` | 5 | 1425.769 ± 69.580 [1339.376, 1512.163] | 98.249x | 9824.93% |
| `E3` | `MB-3` | `total_ms` (ms) | `EpochFS-Default` | 5 | 5087.627 ± 152.843 [4897.851, 5277.404] | 350.587x | 35058.68% |
| `E3` | `OP-1` | `checkpoint_d2000_ms` (ms) | `EpochFS-Default` | 5 | 19.315 ± 1.307 [17.692, 20.938] | N/A | N/A |
| `E3` | `OP-1` | `checkpoint_d500_ms` (ms) | `EpochFS-Default` | 5 | 9.455 ± 0.783 [8.483, 10.426] | N/A | N/A |
| `E3` | `OP-1` | `diff_d2000_ms` (ms) | `EpochFS-Default` | 5 | 10.534 ± 0.981 [9.316, 11.753] | N/A | N/A |
| `E3` | `OP-1` | `diff_d500_ms` (ms) | `EpochFS-Default` | 5 | 7.368 ± 0.997 [6.129, 8.606] | N/A | N/A |
| `E3` | `OP-1` | `fork_d2000_ms` (ms) | `EpochFS-Default` | 5 | 97.148 ± 13.982 [79.787, 114.508] | N/A | N/A |
| `E3` | `OP-1` | `fork_d500_ms` (ms) | `EpochFS-Default` | 5 | 88.897 ± 3.858 [84.107, 93.687] | N/A | N/A |
| `E3` | `OP-1` | `history_d2000_ms` (ms) | `EpochFS-Default` | 5 | 6.735 ± 1.790 [4.512, 8.959] | N/A | N/A |
| `E3` | `OP-1` | `history_d500_ms` (ms) | `EpochFS-Default` | 5 | 5.782 ± 1.532 [3.879, 7.684] | N/A | N/A |
| `E3` | `OP-1` | `restore_d2000_ms` (ms) | `EpochFS-Default` | 5 | 90.165 ± 19.617 [65.807, 114.522] | N/A | N/A |
| `E3` | `OP-1` | `restore_d500_ms` (ms) | `EpochFS-Default` | 5 | 96.229 ± 7.041 [87.486, 104.972] | N/A | N/A |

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
| raw | `v_head_bytes` (bytes) | 3 | 19483174.333 ± 1.155 [19483171.465, 19483177.202] |
| raw | `v_naive_bytes` (bytes) | 3 | 1040.000 ± 0.000 [1040.000, 1040.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 170721.667 ± 402.532 [169721.710, 171721.624] |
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
| raw | `cas_after_gc_bytes` (bytes) | 3 | 21953933.333 ± 20205.088 [21903740.560, 22004126.106] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 21953934.333 ± 20205.088 [21903741.560, 22004127.106] |
| raw | `raw_write_syscalls` (count) | 3 | 1306.000 ± 0.000 [1306.000, 1306.000] |
| raw | `recorded_version_events` (count) | 3 | 801.000 ± 0.000 [801.000, 801.000] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 21953934.333 ± 20205.088 [21903741.560, 22004127.106] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 22369621.333 ± 20205.088 [22319428.560, 22419814.106] |
| raw | `v_head_bytes` (bytes) | 3 | 19483444.000 ± 1.000 [19483441.516, 19483446.484] |
| raw | `v_naive_bytes` (bytes) | 3 | 40992332.000 ± 0.000 [40992332.000, 40992332.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 3094640.667 ± 4032.677 [3084622.831, 3104658.503] |
| derived | `coalescing_ratio` (x) | 3 | 1.630 ± 0.000 [1.630, 1.630] |
| derived | `dedup_factor` (x) | 3 | 1.867 ± 0.002 [1.863, 1.871] |
| derived | `dedup_factor_disk` (x) | 3 | 1.833 ± 0.002 [1.828, 1.837] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 45.430 ± 0.049 [45.307, 45.552] |
| derived | `dedup_saving_pct` (pct) | 3 | 46.444 ± 0.049 [46.321, 46.566] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 1.286 ± 0.001 [1.283, 1.288] |
| derived | `storage_amp_disk` (x) | 3 | 1.307 ± 0.001 [1.304, 1.310] |

### Workload: `MA-3` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `raw_write_syscalls` (count) | 3 | 2420.000 ± 0.000 [2420.000, 2420.000] |
| raw | `recorded_version_events` (count) | 3 | 314.667 ± 1.155 [311.798, 317.535] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_head_bytes` (bytes) | 3 | 331776.000 ± 0.000 [331776.000, 331776.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 5155498.667 ± 18918.614 [5108501.709, 5202495.625] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 612134.667 ± 3462.421 [603533.441, 620735.893] |
| derived | `coalescing_ratio` (x) | 3 | 7.691 ± 0.028 [7.621, 7.761] |
| derived | `dedup_factor` (x) | 3 | 29.271 ± 0.107 [29.004, 29.538] |
| derived | `dedup_factor_disk` (x) | 3 | 29.271 ± 0.107 [29.004, 29.538] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 96.584 ± 0.013 [96.553, 96.615] |
| derived | `dedup_saving_pct` (pct) | 3 | 96.584 ± 0.013 [96.553, 96.615] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 2.376 ± 0.010 [2.350, 2.402] |
| derived | `storage_amp_disk` (x) | 3 | 2.376 ± 0.010 [2.350, 2.402] |

### Workload: `fork-3way` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 208896.000 ± 0.000 [208896.000, 208896.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `raw_write_syscalls` (count) | 3 | 240.000 ± 0.000 [240.000, 240.000] |
| raw | `recorded_version_events` (count) | 3 | 121.333 ± 1.528 [117.539, 125.128] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 258048.000 ± 0.000 [258048.000, 258048.000] |
| raw | `v_head_bytes` (bytes) | 3 | 659456.000 ± 0.000 [659456.000, 659456.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 1966080.000 ± 0.000 [1966080.000, 1966080.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 339935.667 ± 3224.764 [331924.821, 347946.512] |
| derived | `coalescing_ratio` (x) | 3 | 1.978 ± 0.025 [1.917, 2.040] |
| derived | `dedup_factor` (x) | 3 | 7.619 ± 0.000 [7.619, 7.619] |
| derived | `dedup_factor_disk` (x) | 3 | 7.619 ± 0.000 [7.619, 7.619] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 86.875 ± 0.000 [86.875, 86.875] |
| derived | `dedup_saving_pct` (pct) | 3 | 86.875 ± 0.000 [86.875, 86.875] |
| derived | `gc_reclaim_pct` (pct) | 3 | 19.048 ± 0.000 [19.048, 19.048] |
| derived | `storage_amp` (x) | 3 | 0.907 ± 0.005 [0.895, 0.919] |
| derived | `storage_amp_disk` (x) | 3 | 0.907 ± 0.005 [0.895, 0.919] |

## 5. E6 Scaling Benchmarks
| Dimension | Tier | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | ---: | :--- | ---: | :--- |
| `files` | `1000` | `checkpoint_ms` (ms) | 3 | 7.870 ± 0.996 [5.395, 10.345] |
| `files` | `1000` | `daemon_vm_hwm_kb` (KB) | 3 | 9342.667 ± 49.369 [9220.025, 9465.308] |
| `files` | `1000` | `daemon_vm_hwm_mb` (MB) | 3 | 9.124 ± 0.048 [9.004, 9.243] |
| `files` | `1000` | `fork_ms` (ms) | 3 | 1631.001 ± 18.712 [1584.516, 1677.486] |
| `files` | `1000` | `git_status_ms` (ms) | 3 | 3127.840 ± 53.739 [2994.344, 3261.337] |
| `files` | `1000` | `mount_startup_ms` (ms) | 3 | 31.870 ± 11.938 [2.215, 61.525] |
| `files` | `5000` | `checkpoint_ms` (ms) | 3 | 9.078 ± 1.356 [5.708, 12.447] |
| `files` | `5000` | `daemon_vm_hwm_kb` (KB) | 3 | 12941.333 ± 156.068 [12553.634, 13329.033] |
| `files` | `5000` | `daemon_vm_hwm_mb` (MB) | 3 | 12.638 ± 0.152 [12.259, 13.017] |
| `files` | `5000` | `fork_ms` (ms) | 3 | 7279.409 ± 717.580 [5496.821, 9061.996] |
| `files` | `5000` | `git_status_ms` (ms) | 3 | 14046.290 ± 1846.259 [9459.879, 18632.701] |
| `files` | `5000` | `mount_startup_ms` (ms) | 3 | 72.375 ± 11.144 [44.691, 100.060] |
| `files` | `20000` | `checkpoint_ms` (ms) | 3 | 20.534 ± 2.890 [13.354, 27.714] |
| `files` | `20000` | `daemon_vm_hwm_kb` (KB) | 3 | 26294.667 ± 313.032 [25517.042, 27072.291] |
| `files` | `20000` | `daemon_vm_hwm_mb` (MB) | 3 | 25.678 ± 0.306 [24.919, 26.438] |
| `files` | `20000` | `fork_ms` (ms) | 3 | 33196.951 ± 1237.050 [30123.914, 36269.988] |
| `files` | `20000` | `git_status_ms` (ms) | 3 | 59508.989 ± 5144.251 [46729.820, 72288.158] |
| `files` | `20000` | `mount_startup_ms` (ms) | 3 | 182.793 ± 26.508 [116.943, 248.643] |
| `history` | `100_10` | `diff_nearest_ms` (ms) | 3 | 10.030 ± 0.997 [7.553, 12.506] |
| `history` | `100_10` | `fsck_ms` (ms) | 3 | 92.312 ± 19.097 [44.871, 139.752] |
| `history` | `100_10` | `history_limit20_ms` (ms) | 3 | 3.823 ± 0.460 [2.679, 4.967] |
| `history` | `100_10` | `restore_ms` (ms) | 3 | 101.686 ± 7.661 [82.654, 120.717] |
| `history` | `100_10` | `state_dir_apparent_bytes` (bytes) | 3 | 22926170.000 ± 198853.200 [22432185.839, 23420154.161] |
| `history` | `100_10` | `state_dir_bytes` (bytes) | 3 | 27189248.000 ± 198940.827 [26695046.160, 27683449.840] |
| `history` | `1000_50` | `diff_nearest_ms` (ms) | 3 | 10.708 ± 1.311 [7.451, 13.965] |
| `history` | `1000_50` | `fsck_ms` (ms) | 3 | 489.363 ± 65.123 [327.587, 651.139] |
| `history` | `1000_50` | `history_limit20_ms` (ms) | 3 | 4.628 ± 0.981 [2.192, 7.064] |
| `history` | `1000_50` | `restore_ms` (ms) | 3 | 137.514 ± 4.085 [127.367, 147.660] |
| `history` | `1000_50` | `state_dir_apparent_bytes` (bytes) | 3 | 32587858.333 ± 269953.109 [31917250.267, 33258466.400] |
| `history` | `1000_50` | `state_dir_bytes` (bytes) | 3 | 38847829.333 ± 159288.239 [38452131.065, 39243527.601] |
| `history` | `10000_200` | `diff_nearest_ms` (ms) | 3 | 12.045 ± 1.325 [8.753, 15.336] |
| `history` | `10000_200` | `fsck_ms` (ms) | 3 | 5666.058 ± 468.657 [4501.836, 6830.280] |
| `history` | `10000_200` | `history_limit20_ms` (ms) | 3 | 5.751 ± 0.410 [4.732, 6.770] |
| `history` | `10000_200` | `restore_ms` (ms) | 3 | 212.385 ± 141.609 [-139.396, 564.165] |
| `history` | `10000_200` | `state_dir_apparent_bytes` (bytes) | 3 | 133433540.667 ± 8194462.987 [113077142.493, 153789938.840] |
| `history` | `10000_200` | `state_dir_bytes` (bytes) | 3 | 159562410.667 ± 9490604.654 [135986182.726, 183138638.607] |
| `views` | `1` | `agg_throughput_ops_s` (ops/s) | 3 | 186.597 ± 8.361 [165.826, 207.369] |
| `views` | `1` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `1` | `op_p95_ms` (ms) | 3 | 7.681 ± 0.276 [6.997, 8.366] |
| `views` | `2` | `agg_throughput_ops_s` (ops/s) | 3 | 202.574 ± 12.250 [172.144, 233.005] |
| `views` | `2` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `2` | `op_p95_ms` (ms) | 3 | 16.279 ± 1.222 [13.243, 19.315] |
| `views` | `4` | `agg_throughput_ops_s` (ops/s) | 3 | 215.945 ± 4.202 [205.507, 226.384] |
| `views` | `4` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `4` | `op_p95_ms` (ms) | 3 | 31.675 ± 0.518 [30.388, 32.963] |
| `views` | `8` | `agg_throughput_ops_s` (ops/s) | 3 | 215.090 ± 13.723 [181.000, 249.179] |
| `views` | `8` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `8` | `op_p95_ms` (ms) | 3 | 61.849 ± 3.915 [52.124, 71.574] |
