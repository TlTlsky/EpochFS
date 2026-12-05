# EpochFS Evaluation Summary: `day12_repro_full`

## 1. Environment & Parameters
- **Collected At (UTC)**: `2026-12-05T19:02:20Z`
- **OS / Kernel**: `Ubuntu 22.04.5 LTS` / `6.18.33.2-microsoft-standard-WSL2`
- **CPU / RAM**: `Intel(R) Core(TM) i5-14500HX` (20 cores) / `7.61 GiB`
- **Rust / fusermount3**: `rustc 1.100.0 (0ef1bc386 2026-11-09)` / `fusermount3 version: 3.10.5`
- **Git Commit**: `d268271fce03da10f3006b3ed54f0d898838be2a` (branch `feat/v2-restart`, dirty=`False`)
- **epochfs SHA256**: `595a4930e7da22cd0d046f5b98d3df1858522fd8d787d570c82be70a32a423e3`
- **Workspace FS Types**: `/home/titi/.cache/epochfs-eval`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/day12_repro_full/e2`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/day12_repro_full/e3_e4`=`ext2/ext3`, `/home/titi/.cache/epochfs-eval/day12_repro_full/e6_scaling`=`ext2/ext3`, `/home/titi/competition_operatingsystem`=`ext2/ext3`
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
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 63, "bash": 138}, "cat": {"<unreported>": 56}, "git": {"<unreported>": 9, "git": 65}, "mv": {"mv": 52}, "python3": {"<unreported>": 52, "python3": 245}, "rm": {"rm": 52}, "static_patcher": {"static_patcher": 142}, "touch": {"touch": 26}}`

#### Mutations Only (`history`)
- M=720, K=720, Matched=720, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 720 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 720 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"agent:antigravity": 480}, "user:local": {"user:local": 240}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 240}, "agy-s2": {"agy-s2": 240}, "user-main": {"user-main": 240}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 138}, "git": {"git": 65}, "mv": {"mv": 52}, "python3": {"python3": 245}, "rm": {"rm": 52}, "static_patcher": {"static_patcher": 142}, "touch": {"touch": 26}}`

#### Reads Only (`readset`)
- M=180, K=180, Matched=180, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 180 | 0.00% | 0.00% | 100.00% |
| `session` | 180 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 180 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"agent:antigravity": {"<unreported>": 120}, "user:local": {"<unreported>": 60}}`
- Confusion Matrix (`session`): `{"agy-s1": {"agy-s1": 60}, "agy-s2": {"agy-s2": 60}, "user-main": {"user-main": 60}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 63}, "cat": {"<unreported>": 56}, "git": {"<unreported>": 9}, "python3": {"<unreported>": 52}}`

### Scenario: `shared_mount_boundary` (runs: r1_shared, r2_shared, r3_shared)
#### Overall (All Ops)
- M=150, K=150, Matched=150, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 120 | 30 | 80.00% | 80.00% | 20.00% |
| `session` | 150 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 120 | 30 | 80.00% | 80.00% | 20.00% |

- Confusion Matrix (`actor`): `{"user:local": {"<unreported>": 30, "user:local": 120}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 150}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 9, "bash": 15}, "cat": {"<unreported>": 13}, "mv": {"mv": 21}, "python3": {"<unreported>": 8, "python3": 39}, "rm": {"rm": 17}, "static_patcher": {"static_patcher": 21}, "touch": {"touch": 7}}`

#### Mutations Only (`history`)
- M=120, K=120, Matched=120, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 120 | 0 | 100.00% | 100.00% | 0.00% |
| `session` | 120 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 120 | 0 | 100.00% | 100.00% | 0.00% |

- Confusion Matrix (`actor`): `{"user:local": {"user:local": 120}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 120}}`
- Confusion Matrix (`tool`): `{"bash": {"bash": 15}, "mv": {"mv": 21}, "python3": {"python3": 39}, "rm": {"rm": 17}, "static_patcher": {"static_patcher": 21}, "touch": {"touch": 7}}`

#### Reads Only (`readset`)
- M=30, K=30, Matched=30, FN=0, FP_spurious=0, FNR=0.00%

| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `actor` | 0 | 30 | 0.00% | 0.00% | 100.00% |
| `session` | 30 | 0 | 100.00% | 100.00% | 0.00% |
| `tool` | 0 | 30 | 0.00% | 0.00% | 100.00% |

- Confusion Matrix (`actor`): `{"user:local": {"<unreported>": 30}}`
- Confusion Matrix (`session`): `{"user-main": {"user-main": 30}}`
- Confusion Matrix (`tool`): `{"bash": {"<unreported>": 9}, "cat": {"<unreported>": 13}, "python3": {"<unreported>": 8}}`

### ReadSet Stale-Detection Probes
- Total Probes=30, Initial Fresh Rate=100.00%
- **Experiment** (n=15): Stale_Detection_Recall=100.00%, False_Fresh_Rate=0.00%, Mutated_Path_Identified=15/15
- **Control** (n=15): Control_Fresh_Specificity=100.00%, False_Stale_Rate=0.00%

## 3. E3 Performance Comparison (Mean ± SD [95% t-CI])
- Warmup rows excluded from stats: `72`

| Experiment | Workload | Metric (Unit) | Config | n | Mean ± SD [95% CI] | Ratio vs Baseline | Retention % |
| :--- | :--- | :--- | :--- | ---: | :--- | ---: | ---: |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Baseline-0` | 5 | 12.925 ± 1.307 [11.302, 14.548] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `Control-Passthrough` | 5 | 1330.156 ± 146.680 [1148.032, 1512.280] | 102.912x | 10291.18% |
| `E3` | `MA-1` | `git_commit_ms` (ms) | `EpochFS-Default` | 5 | 1427.422 ± 122.793 [1274.957, 1579.887] | 110.437x | 11043.71% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Baseline-0` | 5 | 5.252 ± 0.181 [5.027, 5.477] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `Control-Passthrough` | 5 | 321.102 ± 39.790 [271.697, 370.508] | 61.142x | 6114.23% |
| `E3` | `MA-1` | `git_diff_ms` (ms) | `EpochFS-Default` | 5 | 400.563 ± 41.441 [349.108, 452.018] | 76.273x | 7627.27% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Baseline-0` | 5 | 17.909 ± 1.076 [16.573, 19.245] | 1.000x | 100.00% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `Control-Passthrough` | 5 | 1716.246 ± 152.554 [1526.828, 1905.663] | 95.832x | 9583.22% |
| `E3` | `MA-1` | `git_status_ms` (ms) | `EpochFS-Default` | 5 | 5195.137 ± 464.017 [4618.993, 5771.281] | 290.088x | 29008.75% |
| `E3` | `MA-1` | `total_ms` (ms) | `Baseline-0` | 5 | 36.086 ± 0.700 [35.217, 36.954] | 1.000x | 100.00% |
| `E3` | `MA-1` | `total_ms` (ms) | `Control-Passthrough` | 5 | 3367.504 ± 329.429 [2958.471, 3776.537] | 93.319x | 9331.94% |
| `E3` | `MA-1` | `total_ms` (ms) | `EpochFS-Default` | 5 | 7023.122 ± 578.903 [6304.330, 7741.913] | 194.623x | 19462.29% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Baseline-0` | 3 | 0.467 ± 0.023 [0.410, 0.523] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `Control-Passthrough` | 3 | 1.681 ± 0.036 [1.591, 1.772] | 3.604x | 360.36% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-Default` | 3 | 1.815 ± 0.109 [1.545, 2.084] | 3.889x | 388.93% |
| `E3` | `MA-2` | `cargo_cold_s` (s) | `EpochFS-NoBypass` | 3 | 4.116 ± 0.571 [2.697, 5.535] | 8.822x | 882.21% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Baseline-0` | 3 | 0.347 ± 0.006 [0.333, 0.361] | 1.000x | 100.00% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `Control-Passthrough` | 3 | 1.659 ± 0.061 [1.509, 1.810] | 4.782x | 478.17% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-Default` | 3 | 1.806 ± 0.020 [1.758, 1.855] | 5.205x | 520.52% |
| `E3` | `MA-2` | `cargo_incremental_s` (s) | `EpochFS-NoBypass` | 3 | 4.687 ± 0.686 [2.983, 6.391] | 13.505x | 1350.48% |
| `E3` | `MA-2` | `pytest_s` (s) | `Baseline-0` | 3 | 0.203 ± 0.023 [0.145, 0.261] | 1.000x | 100.00% |
| `E3` | `MA-2` | `pytest_s` (s) | `Control-Passthrough` | 3 | 0.234 ± 0.017 [0.191, 0.277] | 1.154x | 115.37% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-Default` | 3 | 0.294 ± 0.023 [0.236, 0.353] | 1.451x | 145.09% |
| `E3` | `MA-2` | `pytest_s` (s) | `EpochFS-NoBypass` | 3 | 0.351 ± 0.042 [0.246, 0.456] | 1.730x | 173.03% |
| `E3` | `MA-2` | `total_s` (s) | `Baseline-0` | 3 | 1.017 ± 0.009 [0.993, 1.040] | 1.000x | 100.00% |
| `E3` | `MA-2` | `total_s` (s) | `Control-Passthrough` | 3 | 3.575 ± 0.072 [3.396, 3.754] | 3.517x | 351.68% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-Default` | 3 | 3.916 ± 0.133 [3.584, 4.247] | 3.852x | 385.18% |
| `E3` | `MA-2` | `total_s` (s) | `EpochFS-NoBypass` | 3 | 9.154 ± 1.218 [6.129, 12.179] | 9.005x | 900.52% |
| `E3` | `MA-3` | `events_per_s` (events/s) | `EpochFS-Default` | 5 | 47.244 ± 0.483 [46.645, 47.844] | N/A | N/A |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Baseline-0` | 5 | 1376.447 ± 60.538 [1301.280, 1451.614] | 1.000x | 100.00% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `Control-Passthrough` | 5 | 240.306 ± 11.239 [226.351, 254.261] | 0.175x | 17.46% |
| `E3` | `MA-3` | `rounds_per_s` (rounds/s) | `EpochFS-Default` | 5 | 45.398 ± 0.482 [44.799, 45.997] | 0.033x | 3.30% |
| `E3` | `MA-3` | `total_s` (s) | `Baseline-0` | 5 | 0.218 ± 0.010 [0.206, 0.230] | 1.000x | 100.00% |
| `E3` | `MA-3` | `total_s` (s) | `Control-Passthrough` | 5 | 1.251 ± 0.057 [1.180, 1.321] | 5.729x | 572.89% |
| `E3` | `MA-3` | `total_s` (s) | `EpochFS-Default` | 5 | 6.609 ± 0.071 [6.521, 6.696] | 30.276x | 3027.57% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Baseline-0` | 5 | 12.832 ± 1.073 [11.500, 14.164] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `Control-Passthrough` | 5 | 75.425 ± 8.632 [64.708, 86.143] | 5.878x | 587.80% |
| `E3` | `MB-1` | `read_latency_ms` (ms) | `EpochFS-Default` | 5 | 110.193 ± 5.003 [103.982, 116.405] | 8.587x | 858.75% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Baseline-0` | 5 | 10031.196 ± 839.306 [8989.077, 11073.315] | 1.000x | 100.00% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `Control-Passthrough` | 5 | 1713.218 ± 177.293 [1493.083, 1933.352] | 0.171x | 17.08% |
| `E3` | `MB-1` | `read_throughput` (MB/s) | `EpochFS-Default` | 5 | 1163.621 ± 55.842 [1094.285, 1232.957] | 0.116x | 11.60% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Baseline-0` | 5 | 60.779 ± 6.005 [53.323, 68.236] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `Control-Passthrough` | 5 | 117.247 ± 10.352 [104.394, 130.100] | 1.929x | 192.91% |
| `E3` | `MB-1` | `write_latency_ms` (ms) | `EpochFS-Default` | 5 | 277.180 ± 11.544 [262.846, 291.515] | 4.560x | 456.04% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Baseline-0` | 5 | 2124.166 ± 230.668 [1837.758, 2410.574] | 1.000x | 100.00% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `Control-Passthrough` | 5 | 1098.199 ± 92.168 [983.759, 1212.639] | 0.517x | 51.70% |
| `E3` | `MB-1` | `write_throughput` (MB/s) | `EpochFS-Default` | 5 | 462.447 ± 19.634 [438.069, 486.825] | 0.218x | 21.77% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Baseline-0` | 5 | 8787.324 ± 1192.085 [7307.179, 10267.468] | 1.000x | 100.00% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `Control-Passthrough` | 5 | 2179.302 ± 69.547 [2092.949, 2265.654] | 0.248x | 24.80% |
| `E3` | `MB-2` | `ops_per_sec` (ops/s) | `EpochFS-Default` | 5 | 313.931 ± 9.982 [301.538, 326.325] | 0.036x | 3.57% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Baseline-0` | 5 | 0.513 ± 0.095 [0.394, 0.631] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p50_ms` (ms) | `Control-Passthrough` | 5 | 2.153 ± 0.074 [2.061, 2.244] | 4.199x | 419.92% |
| `E3` | `MB-2` | `p50_ms` (ms) | `EpochFS-Default` | 5 | 15.286 ± 0.403 [14.785, 15.787] | 29.820x | 2982.04% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Baseline-0` | 5 | 0.889 ± 0.102 [0.762, 1.015] | 1.000x | 100.00% |
| `E3` | `MB-2` | `p95_ms` (ms) | `Control-Passthrough` | 5 | 3.301 ± 0.227 [3.020, 3.583] | 3.715x | 371.46% |
| `E3` | `MB-2` | `p95_ms` (ms) | `EpochFS-Default` | 5 | 21.402 ± 1.077 [20.065, 22.738] | 24.082x | 2408.23% |
| `E3` | `MB-2` | `total_ms` (ms) | `Baseline-0` | 5 | 578.403 ± 87.135 [470.213, 686.594] | 1.000x | 100.00% |
| `E3` | `MB-2` | `total_ms` (ms) | `Control-Passthrough` | 5 | 2296.183 ± 73.268 [2205.210, 2387.156] | 3.970x | 396.99% |
| `E3` | `MB-2` | `total_ms` (ms) | `EpochFS-Default` | 5 | 15940.054 ± 511.625 [15304.798, 16575.310] | 27.559x | 2755.87% |
| `E3` | `MB-3` | `total_ms` (ms) | `Baseline-0` | 5 | 11.386 ± 1.002 [10.141, 12.630] | 1.000x | 100.00% |
| `E3` | `MB-3` | `total_ms` (ms) | `Control-Passthrough` | 5 | 1350.120 ± 59.915 [1275.727, 1424.513] | 118.580x | 11857.99% |
| `E3` | `MB-3` | `total_ms` (ms) | `EpochFS-Default` | 5 | 5176.784 ± 562.284 [4478.628, 5874.940] | 454.672x | 45467.24% |
| `E3` | `OP-1` | `checkpoint_d2000_ms` (ms) | `EpochFS-Default` | 5 | 21.191 ± 1.740 [19.030, 23.352] | N/A | N/A |
| `E3` | `OP-1` | `checkpoint_d500_ms` (ms) | `EpochFS-Default` | 5 | 11.919 ± 2.575 [8.721, 15.116] | N/A | N/A |
| `E3` | `OP-1` | `diff_d2000_ms` (ms) | `EpochFS-Default` | 5 | 10.975 ± 1.612 [8.974, 12.977] | N/A | N/A |
| `E3` | `OP-1` | `diff_d500_ms` (ms) | `EpochFS-Default` | 5 | 8.194 ± 0.513 [7.557, 8.832] | N/A | N/A |
| `E3` | `OP-1` | `fork_d2000_ms` (ms) | `EpochFS-Default` | 5 | 107.226 ± 19.111 [83.497, 130.956] | N/A | N/A |
| `E3` | `OP-1` | `fork_d500_ms` (ms) | `EpochFS-Default` | 5 | 120.458 ± 26.150 [87.989, 152.926] | N/A | N/A |
| `E3` | `OP-1` | `history_d2000_ms` (ms) | `EpochFS-Default` | 5 | 7.148 ± 2.229 [4.380, 9.916] | N/A | N/A |
| `E3` | `OP-1` | `history_d500_ms` (ms) | `EpochFS-Default` | 5 | 7.642 ± 1.406 [5.896, 9.388] | N/A | N/A |
| `E3` | `OP-1` | `restore_d2000_ms` (ms) | `EpochFS-Default` | 5 | 100.229 ± 16.881 [79.269, 121.189] | N/A | N/A |
| `E3` | `OP-1` | `restore_d500_ms` (ms) | `EpochFS-Default` | 5 | 106.838 ± 17.188 [85.497, 128.179] | N/A | N/A |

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
| raw | `v_head_bytes` (bytes) | 3 | 19482319.333 ± 0.577 [19482317.899, 19482320.768] |
| raw | `v_naive_bytes` (bytes) | 3 | 1040.000 ± 0.000 [1040.000, 1040.000] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 165638.333 ± 36.950 [165546.542, 165730.124] |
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
| raw | `cas_after_gc_bytes` (bytes) | 3 | 21933928.000 ± 10310.094 [21908316.026, 21959539.974] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 21933929.000 ± 10310.094 [21908317.026, 21959540.974] |
| raw | `raw_write_syscalls` (count) | 3 | 1306.000 ± 0.000 [1306.000, 1306.000] |
| raw | `recorded_version_events` (count) | 3 | 801.000 ± 0.000 [801.000, 801.000] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 21933929.000 ± 10310.094 [21908317.026, 21959540.974] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 22350506.667 ± 10308.041 [22324899.793, 22376113.540] |
| raw | `v_head_bytes` (bytes) | 3 | 19482548.667 ± 1.528 [19482544.872, 19482552.461] |
| raw | `v_naive_bytes` (bytes) | 3 | 40989875.333 ± 2.082 [40989870.162, 40989880.505] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 3096228.667 ± 2686.741 [3089554.359, 3102902.975] |
| derived | `coalescing_ratio` (x) | 3 | 1.630 ± 0.000 [1.630, 1.630] |
| derived | `dedup_factor` (x) | 3 | 1.869 ± 0.001 [1.867, 1.871] |
| derived | `dedup_factor_disk` (x) | 3 | 1.834 ± 0.001 [1.832, 1.836] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 45.473 ± 0.025 [45.411, 45.536] |
| derived | `dedup_saving_pct` (pct) | 3 | 46.489 ± 0.025 [46.427, 46.552] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 1.285 ± 0.001 [1.283, 1.286] |
| derived | `storage_amp_disk` (x) | 3 | 1.306 ± 0.001 [1.305, 1.308] |

### Workload: `MA-3` (`EpochFS-Default`)
| Category | Metric (Unit) | n | Mean ± SD [95% CI] |
| :--- | :--- | ---: | :--- |
| raw | `cas_after_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `cas_before_gc_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `raw_write_syscalls` (count) | 3 | 2420.000 ± 0.000 [2420.000, 2420.000] |
| raw | `recorded_version_events` (count) | 3 | 313.000 ± 1.000 [310.516, 315.484] |
| raw | `v_cas_apparent_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_cas_disk_bytes` (bytes) | 3 | 176128.000 ± 0.000 [176128.000, 176128.000] |
| raw | `v_head_bytes` (bytes) | 3 | 331776.000 ± 0.000 [331776.000, 331776.000] |
| raw | `v_naive_bytes` (bytes) | 3 | 5128192.000 ± 16384.000 [5087491.441, 5168892.559] |
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 608636.000 ± 853.831 [606514.943, 610757.057] |
| derived | `coalescing_ratio` (x) | 3 | 7.732 ± 0.025 [7.670, 7.793] |
| derived | `dedup_factor` (x) | 3 | 29.116 ± 0.093 [28.885, 29.347] |
| derived | `dedup_factor_disk` (x) | 3 | 29.116 ± 0.093 [28.885, 29.347] |
| derived | `dedup_saving_disk_pct` (pct) | 3 | 96.565 ± 0.011 [96.538, 96.593] |
| derived | `dedup_saving_pct` (pct) | 3 | 96.565 ± 0.011 [96.538, 96.593] |
| derived | `gc_reclaim_pct` (pct) | 3 | 0.000 ± 0.000 [0.000, 0.000] |
| derived | `storage_amp` (x) | 3 | 2.365 ± 0.003 [2.359, 2.372] |
| derived | `storage_amp_disk` (x) | 3 | 2.365 ± 0.003 [2.359, 2.372] |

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
| raw | `v_wal_sqlite_bytes` (bytes) | 3 | 335965.667 ± 37.528 [335872.442, 336058.892] |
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
| `files` | `1000` | `checkpoint_ms` (ms) | 3 | 5.981 ± 0.477 [4.796, 7.166] |
| `files` | `1000` | `daemon_vm_hwm_kb` (KB) | 3 | 9322.667 ± 72.700 [9142.067, 9503.266] |
| `files` | `1000` | `daemon_vm_hwm_mb` (MB) | 3 | 9.104 ± 0.071 [8.928, 9.281] |
| `files` | `1000` | `fork_ms` (ms) | 3 | 1446.942 ± 202.105 [944.880, 1949.005] |
| `files` | `1000` | `git_status_ms` (ms) | 3 | 2858.656 ± 332.238 [2033.322, 3683.990] |
| `files` | `1000` | `mount_startup_ms` (ms) | 3 | 25.246 ± 0.492 [24.024, 26.468] |
| `files` | `5000` | `checkpoint_ms` (ms) | 3 | 10.850 ± 0.218 [10.309, 11.390] |
| `files` | `5000` | `daemon_vm_hwm_kb` (KB) | 3 | 12901.333 ± 178.004 [12459.143, 13343.524] |
| `files` | `5000` | `daemon_vm_hwm_mb` (MB) | 3 | 12.599 ± 0.174 [12.167, 13.031] |
| `files` | `5000` | `fork_ms` (ms) | 3 | 8172.075 ± 1132.191 [5359.525, 10984.625] |
| `files` | `5000` | `git_status_ms` (ms) | 3 | 14058.174 ± 1448.528 [10459.792, 17656.556] |
| `files` | `5000` | `mount_startup_ms` (ms) | 3 | 66.123 ± 0.550 [64.756, 67.490] |
| `files` | `20000` | `checkpoint_ms` (ms) | 3 | 17.264 ± 1.536 [13.448, 21.081] |
| `files` | `20000` | `daemon_vm_hwm_kb` (KB) | 3 | 26397.333 ± 566.143 [24990.942, 27803.725] |
| `files` | `20000` | `daemon_vm_hwm_mb` (MB) | 3 | 25.779 ± 0.553 [24.405, 27.152] |
| `files` | `20000` | `fork_ms` (ms) | 3 | 25622.293 ± 2838.320 [18571.439, 32673.147] |
| `files` | `20000` | `git_status_ms` (ms) | 3 | 41491.443 ± 844.017 [39394.765, 43588.120] |
| `files` | `20000` | `mount_startup_ms` (ms) | 3 | 173.957 ± 13.335 [140.831, 207.082] |
| `history` | `100_10` | `diff_nearest_ms` (ms) | 3 | 7.967 ± 1.042 [5.378, 10.556] |
| `history` | `100_10` | `fsck_ms` (ms) | 3 | 77.024 ± 5.292 [63.877, 90.171] |
| `history` | `100_10` | `history_limit20_ms` (ms) | 3 | 2.847 ± 0.354 [1.967, 3.728] |
| `history` | `100_10` | `restore_ms` (ms) | 3 | 75.739 ± 4.100 [65.554, 85.924] |
| `history` | `100_10` | `state_dir_apparent_bytes` (bytes) | 3 | 22926077.000 ± 198853.200 [22432092.839, 23420061.161] |
| `history` | `100_10` | `state_dir_bytes` (bytes) | 3 | 27189248.000 ± 198940.827 [26695046.160, 27683449.840] |
| `history` | `1000_50` | `diff_nearest_ms` (ms) | 3 | 8.302 ± 0.497 [7.068, 9.536] |
| `history` | `1000_50` | `fsck_ms` (ms) | 3 | 343.101 ± 27.661 [274.386, 411.816] |
| `history` | `1000_50` | `history_limit20_ms` (ms) | 3 | 3.145 ± 0.312 [2.371, 3.919] |
| `history` | `1000_50` | `restore_ms` (ms) | 3 | 95.373 ± 5.486 [81.745, 109.001] |
| `history` | `1000_50` | `state_dir_apparent_bytes` (bytes) | 3 | 32586905.333 ± 269953.109 [31916297.267, 33257513.400] |
| `history` | `1000_50` | `state_dir_bytes` (bytes) | 3 | 38847829.333 ± 159288.239 [38452131.065, 39243527.601] |
| `history` | `10000_200` | `diff_nearest_ms` (ms) | 3 | 11.197 ± 0.893 [8.979, 13.415] |
| `history` | `10000_200` | `fsck_ms` (ms) | 3 | 5004.605 ± 129.581 [4682.705, 5326.505] |
| `history` | `10000_200` | `history_limit20_ms` (ms) | 3 | 5.543 ± 0.557 [4.161, 6.926] |
| `history` | `10000_200` | `restore_ms` (ms) | 3 | 123.423 ± 13.299 [90.385, 156.460] |
| `history` | `10000_200` | `state_dir_apparent_bytes` (bytes) | 3 | 133423735.333 ± 8194460.998 [113067342.101, 153780128.566] |
| `history` | `10000_200` | `state_dir_bytes` (bytes) | 3 | 159552853.333 ± 9485915.367 [135988274.356, 183117432.311] |
| `views` | `1` | `agg_throughput_ops_s` (ops/s) | 3 | 267.861 ± 4.666 [256.271, 279.452] |
| `views` | `1` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `1` | `op_p95_ms` (ms) | 3 | 5.712 ± 0.203 [5.209, 6.215] |
| `views` | `2` | `agg_throughput_ops_s` (ops/s) | 3 | 290.904 ± 22.418 [235.213, 346.595] |
| `views` | `2` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `2` | `op_p95_ms` (ms) | 3 | 11.469 ± 0.868 [9.312, 13.626] |
| `views` | `4` | `agg_throughput_ops_s` (ops/s) | 3 | 318.371 ± 8.292 [297.773, 338.969] |
| `views` | `4` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `4` | `op_p95_ms` (ms) | 3 | 21.000 ± 0.358 [20.111, 21.888] |
| `views` | `8` | `agg_throughput_ops_s` (ops/s) | 3 | 296.223 ± 12.952 [264.047, 328.399] |
| `views` | `8` | `attribution_accuracy` (ratio) | 3 | 1.000 ± 0.000 [1.000, 1.000] |
| `views` | `8` | `op_p95_ms` (ms) | 3 | 46.980 ± 4.237 [36.455, 57.504] |
