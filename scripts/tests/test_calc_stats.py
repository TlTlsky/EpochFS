"""Unit tests for scripts/calc_stats.py."""

from __future__ import annotations

import csv
import json
import math
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import calc_stats  # noqa: E402


class TestStudentTAndCI(unittest.TestCase):
    def test_t_critical_values(self) -> None:
        self.assertAlmostEqual(calc_stats.t_critical_95(2), 4.3027, places=4)
        self.assertAlmostEqual(calc_stats.t_critical_95(4), 2.7764, places=4)
        self.assertAlmostEqual(calc_stats.t_critical_95(30), 2.0423, places=4)
        self.assertAlmostEqual(calc_stats.t_critical_95(31), 2.0395, places=4)
        self.assertAlmostEqual(calc_stats.t_critical_95(100), 1.9840, places=4)
        with self.assertRaises(ValueError):
            calc_stats.t_critical_95(0)

    def test_sample_stats_known_n3_and_n5(self) -> None:
        # Known sample n=3: [10, 12, 14] -> mean=12, var=(4+0+4)/2=4, sd=2, df=2
        st3 = calc_stats.compute_sample_stats([10.0, 12.0, 14.0])
        self.assertEqual(st3["n"], 3)
        self.assertAlmostEqual(st3["mean"], 12.0, places=9)
        self.assertAlmostEqual(st3["sd"], 2.0, places=9)
        self.assertEqual(st3["df"], 2)
        expected_half = 4.3027 * 2.0 / math.sqrt(3.0)
        self.assertAlmostEqual(st3["ci_half"], expected_half, places=6)
        self.assertAlmostEqual(st3["ci_low"], 12.0 - expected_half, places=6)
        self.assertAlmostEqual(st3["ci_high"], 12.0 + expected_half, places=6)

        # Known sample n=5: [2, 4, 6, 8, 10] -> mean=6, var=40/4=10, sd=sqrt(10), df=4
        st5 = calc_stats.compute_sample_stats([2.0, 4.0, 6.0, 8.0, 10.0])
        self.assertEqual(st5["n"], 5)
        self.assertAlmostEqual(st5["mean"], 6.0, places=9)
        self.assertAlmostEqual(st5["sd"], math.sqrt(10.0), places=9)
        expected_half5 = 2.7764 * math.sqrt(10.0) / math.sqrt(5.0)
        self.assertAlmostEqual(st5["ci_half"], expected_half5, places=6)

    def test_sample_stats_n1_and_empty(self) -> None:
        st1 = calc_stats.compute_sample_stats([42.0])
        self.assertEqual(st1["n"], 1)
        self.assertEqual(st1["mean"], 42.0)
        self.assertIsNone(st1["sd"])
        self.assertIsNone(st1["ci_half"])

        st0 = calc_stats.compute_sample_stats([])
        self.assertEqual(st0["n"], 0)
        self.assertIsNone(st0["mean"])


class TestAttributionMatchingAndMetrics(unittest.TestCase):
    def test_matching_edge_cases_and_scenario_separation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            in_dir = Path(tmp)
            gt_path = in_dir / "attribution_gt.jsonl"
            pred_path = in_dir / "attribution_pred.jsonl"

            gt_rows = [
                # Run 1 isolated_views:
                # 1) Exact match (create)
                {
                    "run": "r1_iso",
                    "op_id": "op1",
                    "scenario": "isolated_views",
                    "view": "ws_agy_a",
                    "expected_actor": "agent:antigravity",
                    "expected_session": "agy-s1",
                    "expected_tool": "python3",
                    "op_type": "create",
                    "rel_path": "a.py",
                    "pre_blake3": None,
                    "post_blake3": "h1",
                    "issue_ts_ns": 100,
                },
                # 2) Captured but tool misattributed (short-lived tool)
                {
                    "run": "r1_iso",
                    "op_id": "op2",
                    "scenario": "isolated_views",
                    "view": "ws_agy_b",
                    "expected_actor": "agent:antigravity",
                    "expected_session": "agy-s2",
                    "expected_tool": "static_patcher",
                    "op_type": "write",
                    "rel_path": "a.py",
                    "pre_blake3": "h1",
                    "post_blake3": "h2",
                    "issue_ts_ns": 200,
                },
                # 3) Rename match (pre_blake3=None, post_blake3=h2)
                {
                    "run": "r1_iso",
                    "op_id": "op3",
                    "scenario": "isolated_views",
                    "view": "ws",
                    "expected_actor": "user:local",
                    "expected_session": "user-main",
                    "expected_tool": "git",
                    "op_type": "rename",
                    "rel_path": "a.py",
                    "pre_blake3": None,
                    "post_blake3": "h2",
                    "issue_ts_ns": 300,
                },
                # 4) False Negative (never captured in pred)
                {
                    "run": "r1_iso",
                    "op_id": "op4",
                    "scenario": "isolated_views",
                    "view": "ws",
                    "expected_actor": "user:local",
                    "expected_session": "user-main",
                    "expected_tool": "bash",
                    "op_type": "delete",
                    "rel_path": "gone.py",
                    "pre_blake3": "h9",
                    "post_blake3": None,
                    "issue_ts_ns": 400,
                },
                # 5) Read op (captured in readset with actor=None, tool=None)
                {
                    "run": "r1_iso",
                    "op_id": "op5",
                    "scenario": "isolated_views",
                    "view": "ws_agy_a",
                    "expected_actor": "agent:antigravity",
                    "expected_session": "agy-s1",
                    "expected_tool": "python3",
                    "op_type": "read",
                    "rel_path": "cfg.toml",
                    "pre_blake3": "hcfg",
                    "post_blake3": "hcfg",
                    "issue_ts_ns": 500,
                },
                # Run 2 isolated_views: must NOT cross-match with Run 1!
                {
                    "run": "r2_iso",
                    "op_id": "op6",
                    "scenario": "isolated_views",
                    "view": "ws",
                    "expected_actor": "user:local",
                    "expected_session": "user-main",
                    "expected_tool": "bash",
                    "op_type": "create",
                    "rel_path": "only_in_r2.py",
                    "pre_blake3": None,
                    "post_blake3": "hr2",
                    "issue_ts_ns": 600,
                },
                # Run 1 shared_mount_boundary: separate scenario
                {
                    "run": "r1_shared",
                    "op_id": "op7",
                    "scenario": "shared_mount_boundary",
                    "view": "ws",
                    "expected_actor": "agent:antigravity",
                    "expected_session": "agy-s1",
                    "expected_tool": "python3",
                    "op_type": "create",
                    "rel_path": "shared.py",
                    "pre_blake3": None,
                    "post_blake3": "hs1",
                    "issue_ts_ns": 700,
                },
            ]

            pred_rows = [
                # Match op1
                {
                    "run": "r1_iso",
                    "source": "history",
                    "event_seq": 1,
                    "actor": "agent:antigravity",
                    "session": "agy-s1",
                    "tool": "python3",
                    "trust_level": "L3",
                    "op_type": "create",
                    "rel_path": "a.py",
                    "pre_blake3": None,
                    "post_blake3": "h1",
                    "ts": 105,
                },
                # Match op2, misattributed tool
                {
                    "run": "r1_iso",
                    "source": "history",
                    "event_seq": 2,
                    "actor": "agent:antigravity",
                    "session": "agy-s2",
                    "tool": "bash",
                    "trust_level": "L3",
                    "op_type": "write",
                    "rel_path": "a.py",
                    "pre_blake3": "h1",
                    "post_blake3": "h2",
                    "ts": 205,
                },
                # Match op3 rename
                {
                    "run": "r1_iso",
                    "source": "history",
                    "event_seq": 3,
                    "actor": "user:local",
                    "session": "user-main",
                    "tool": "git",
                    "trust_level": "L3",
                    "op_type": "rename",
                    "rel_path": "a.py",
                    "pre_blake3": None,
                    "post_blake3": "h2",
                    "ts": 305,
                },
                # Spurious FP in r1_iso
                {
                    "run": "r1_iso",
                    "source": "history",
                    "event_seq": 4,
                    "actor": "user:local",
                    "session": "user-main",
                    "tool": "bash",
                    "trust_level": "L3",
                    "op_type": "write",
                    "rel_path": "phantom.py",
                    "pre_blake3": "hx",
                    "post_blake3": "hy",
                    "ts": 350,
                },
                # Match op5 readset
                {
                    "run": "r1_iso",
                    "source": "readset",
                    "event_seq": 1,
                    "actor": None,
                    "session": "agy-s1",
                    "tool": None,
                    "trust_level": "L3",
                    "op_type": "read",
                    "rel_path": "cfg.toml",
                    "pre_blake3": "hcfg",
                    "post_blake3": "hcfg",
                    "ts": 505,
                },
                # Note: only_in_r2.py is predicted in r1_iso instead of r2_iso to test run isolation!
                {
                    "run": "r1_iso",
                    "source": "history",
                    "event_seq": 5,
                    "actor": "user:local",
                    "session": "user-main",
                    "tool": "bash",
                    "trust_level": "L3",
                    "op_type": "create",
                    "rel_path": "only_in_r2.py",
                    "pre_blake3": None,
                    "post_blake3": "hr2",
                    "ts": 605,
                },
                # Match op7 in shared_mount_boundary with degraded session
                {
                    "run": "r1_shared",
                    "source": "history",
                    "event_seq": 1,
                    "actor": "agent:antigravity",
                    "session": "shared-ws",
                    "tool": "python3",
                    "trust_level": "L2",
                    "op_type": "create",
                    "rel_path": "shared.py",
                    "pre_blake3": None,
                    "post_blake3": "hs1",
                    "ts": 705,
                },
            ]

            gt_path.write_text(
                "\n".join(json.dumps(r) for r in gt_rows) + "\n", encoding="utf-8"
            )
            pred_path.write_text(
                "\n".join(json.dumps(r) for r in pred_rows) + "\n", encoding="utf-8"
            )

            res = calc_stats.analyze_attribution(gt_path, pred_path)
            self.assertEqual(res["status"], "present")
            self.assertIn("isolated_views", res["scenarios"])
            self.assertIn("shared_mount_boundary", res["scenarios"])

            iso = res["scenarios"]["isolated_views"]
            ov = iso["overall"]
            # isolated_views: M=6 (op1..op6), K=6 (5 in r1_iso? no 6 in r1_iso),
            # Matched=4 (op1, op2, op3, op5), FN=2 (op4, op6 due to run isolation!), FP_spurious=2 (phantom.py + r1_iso's only_in_r2.py)
            self.assertEqual(ov["M_gt"], 6)
            self.assertEqual(ov["K_pred"], 6)
            self.assertEqual(ov["Matched"], 4)
            self.assertEqual(ov["FN"], 2)
            self.assertEqual(ov["FP_spurious"], 2)
            self.assertAlmostEqual(ov["FNR"], 2 / 6, places=9)

            # Session matches all 4 matched ops (op1, op2, op3, op5)
            sess = ov["levels"]["session"]
            self.assertEqual(sess["TP"], 4)
            self.assertEqual(sess["FP_misattr"], 0)
            self.assertAlmostEqual(sess["CondAcc"], 1.0, places=9)
            self.assertAlmostEqual(sess["Accuracy"], 4 / (4 + 0 + 2 + 2), places=9)
            self.assertAlmostEqual(sess["FPR"], (2 + 0) / 6, places=9)

            # Mutations only (history): M=5 (op1,op2,op3,op4,op6), K=5, Matched=3 (op1,op2,op3), FN=2, FP_spurious=2
            mut = iso["mutations_only"]
            self.assertEqual(mut["M_gt"], 5)
            self.assertEqual(mut["Matched"], 3)
            self.assertEqual(mut["levels"]["actor"]["TP"], 3)
            self.assertEqual(mut["levels"]["tool"]["TP"], 2)
            self.assertEqual(mut["levels"]["tool"]["FP_misattr"], 1)
            self.assertEqual(
                mut["levels"]["tool"]["confusion_matrix"]["static_patcher"]["bash"], 1
            )

            # shared_mount_boundary separated cleanly: M=1, K=1, Matched=1, actor TP=1, session TP=0
            sh = res["scenarios"]["shared_mount_boundary"]["overall"]
            self.assertEqual(sh["M_gt"], 1)
            self.assertEqual(sh["Matched"], 1)
            self.assertEqual(sh["levels"]["actor"]["TP"], 1)
            self.assertEqual(sh["levels"]["session"]["TP"], 0)
            self.assertEqual(sh["levels"]["session"]["FP_misattr"], 1)

    def test_readset_probes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "readset_probes.jsonl"
            probes = [
                {
                    "run": "r1",
                    "probe_id": "p1",
                    "group": "experiment",
                    "claim_id": "c1",
                    "files": ["a.py", "b.py"],
                    "mutated_path": "a.py",
                    "status_before": "Fresh",
                    "status_after": "Stale",
                    "expected_after": "Stale",
                    "stale_paths_reported": ["a.py"],
                },
                {
                    "run": "r1",
                    "probe_id": "p2",
                    "group": "control",
                    "claim_id": "c2",
                    "files": ["a.py", "b.py"],
                    "mutated_path": "unrelated.py",
                    "status_before": "Fresh",
                    "status_after": "Fresh",
                    "expected_after": "Fresh",
                    "stale_paths_reported": [],
                },
            ]
            p.write_text("\n".join(json.dumps(x) for x in probes) + "\n", encoding="utf-8")
            res = calc_stats.analyze_readset_probes(p)
            self.assertEqual(res["experiment"]["stale_detection_recall"], 1.0)
            self.assertEqual(res["experiment"]["false_fresh_rate"], 0.0)
            self.assertEqual(res["experiment"]["mutated_path_identified"], 1)
            self.assertEqual(res["control"]["control_fresh_specificity"], 1.0)
            self.assertEqual(res["control"]["false_stale_rate"], 0.0)


class TestE3E4E6AndDeterminism(unittest.TestCase):
    def test_perf_warmup_exclusion_and_baseline_ratio(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "perf_raw.csv"
            with open(csv_path, "w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(
                    fh,
                    fieldnames=[
                        "run_id",
                        "experiment",
                        "workload",
                        "config",
                        "iteration",
                        "warmup",
                        "metric",
                        "value",
                        "unit",
                        "notes",
                    ],
                )
                w.writeheader()
                # Warmup row (must be excluded)
                w.writerow(
                    {
                        "run_id": "t1",
                        "experiment": "E3",
                        "workload": "MB-1",
                        "config": "Baseline-0",
                        "iteration": 0,
                        "warmup": 1,
                        "metric": "latency",
                        "value": 9999.0,
                        "unit": "ms",
                        "notes": "warmup",
                    }
                )
                for i, v in enumerate([10.0, 10.0, 10.0]):
                    w.writerow(
                        {
                            "run_id": "t1",
                            "experiment": "E3",
                            "workload": "MB-1",
                            "config": "Baseline-0",
                            "iteration": i + 1,
                            "warmup": 0,
                            "metric": "latency",
                            "value": v,
                            "unit": "ms",
                            "notes": "",
                        }
                    )
                for i, v in enumerate([15.0, 15.0, 15.0]):
                    w.writerow(
                        {
                            "run_id": "t1",
                            "experiment": "E3",
                            "workload": "MB-1",
                            "config": "EpochFS-Default",
                            "iteration": i + 1,
                            "warmup": 0,
                            "metric": "latency",
                            "value": v,
                            "unit": "ms",
                            "notes": "",
                        }
                    )
            res = calc_stats.analyze_perf(csv_path)
            self.assertEqual(res["warmup_rows_excluded"], 1)
            grp = res["groups"][0]
            self.assertAlmostEqual(grp["configs"]["Baseline-0"]["mean"], 10.0, places=9)
            self.assertAlmostEqual(grp["configs"]["EpochFS-Default"]["mean"], 15.0, places=9)
            self.assertAlmostEqual(
                grp["configs"]["EpochFS-Default"]["overhead_ratio"], 1.5, places=9
            )
            self.assertAlmostEqual(
                grp["configs"]["EpochFS-Default"]["retention_pct"], 150.0, places=9
            )

    def test_e4_storage_formulas(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "storage_metrics.csv"
            with open(csv_path, "w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(
                    fh,
                    fieldnames=[
                        "run_id",
                        "workload",
                        "config",
                        "iteration",
                        "metric",
                        "value",
                        "unit",
                    ],
                )
                w.writeheader()
                rows = [
                    ("v_naive_bytes", 1000, "bytes"),
                    ("v_cas_apparent_bytes", 250, "bytes"),
                    ("v_cas_disk_bytes", 4096, "bytes"),
                    ("v_wal_sqlite_bytes", 50, "bytes"),
                    ("v_head_bytes", 100, "bytes"),
                    ("raw_write_syscalls", 120, "count"),
                    ("recorded_version_events", 30, "count"),
                    ("cas_before_gc_bytes", 400, "bytes"),
                    ("cas_after_gc_bytes", 250, "bytes"),
                ]
                for it in (1, 2, 3):
                    for m, val, unit in rows:
                        w.writerow(
                            {
                                "run_id": "t1",
                                "workload": "MA-3",
                                "config": "EpochFS-Default",
                                "iteration": it,
                                "metric": m,
                                "value": val,
                                "unit": unit,
                            }
                        )
            res = calc_stats.analyze_storage(csv_path)
            derived = res["entries"][0]["derived_metrics"]
            self.assertAlmostEqual(derived["dedup_saving_pct"]["mean"], 75.0, places=9)
            self.assertAlmostEqual(derived["dedup_factor"]["mean"], 4.0, places=9)
            self.assertAlmostEqual(derived["coalescing_ratio"]["mean"], 4.0, places=9)
            self.assertAlmostEqual(derived["storage_amp"]["mean"], 3.0, places=9)
            self.assertAlmostEqual(derived["gc_reclaim_pct"]["mean"], 37.5, places=9)

    def test_missing_files_graceful_and_byte_identical_determinism(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "raw" / "run_det"
            in_dir.mkdir(parents=True)
            # Only scaling_raw.csv present; all other files missing!
            with open(in_dir / "scaling_raw.csv", "w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(
                    fh,
                    fieldnames=[
                        "run_id",
                        "dimension",
                        "tier",
                        "iteration",
                        "metric",
                        "value",
                        "unit",
                    ],
                )
                w.writeheader()
                for tier, val in (("20000", 50.0), ("1000", 5.0), ("5000", 12.0)):
                    w.writerow(
                        {
                            "run_id": "run_det",
                            "dimension": "files",
                            "tier": tier,
                            "iteration": 1,
                            "metric": "checkpoint_ms",
                            "value": val,
                            "unit": "ms",
                        }
                    )

            out1 = root / "out1"
            out2 = root / "out2"
            j1, m1 = calc_stats.write_reports(in_dir, out1)
            j2, m2 = calc_stats.write_reports(in_dir, out2)

            self.assertEqual(j1.read_bytes(), j2.read_bytes())
            self.assertEqual(m1.read_bytes(), m2.read_bytes())

            summary = json.loads(j1.read_text(encoding="utf-8"))
            self.assertEqual(summary["e2_attribution"]["status"], "not_present")
            self.assertEqual(summary["e3_perf"]["status"], "not_present")
            self.assertEqual(summary["e4_storage"]["status"], "not_present")
            self.assertEqual(summary["e6_scaling"]["status"], "present")
            tiers = [e["tier"] for e in summary["e6_scaling"]["entries"]]
            self.assertEqual(tiers, ["1000", "5000", "20000"])

    def test_underscore_tier_sort_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "scaling_raw.csv"
            with open(csv_path, "w", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(
                    fh,
                    fieldnames=[
                        "run_id",
                        "dimension",
                        "tier",
                        "iteration",
                        "metric",
                        "value",
                        "unit",
                    ],
                )
                w.writeheader()
                for tier in ("100_10", "20_100", "10000_200", "1000_50"):
                    w.writerow(
                        {
                            "run_id": "t_sort",
                            "dimension": "history",
                            "tier": tier,
                            "iteration": 1,
                            "metric": "history_limit20_ms",
                            "value": 1.0,
                            "unit": "ms",
                        }
                    )
            res = calc_stats.analyze_scaling(csv_path)
            tiers = [e["tier"] for e in res["entries"]]
            self.assertEqual(tiers, ["20_100", "100_10", "1000_50", "10000_200"])


if __name__ == "__main__":
    unittest.main()
