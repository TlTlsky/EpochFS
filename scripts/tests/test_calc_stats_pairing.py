"""E12 (unequal samples) and ReadSet attribution matching in scripts/calc_stats.py."""

from __future__ import annotations

import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import calc_stats  # noqa: E402
import eval_lib  # noqa: E402


class _TempDirTest(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name)


class MetadataCachePairingTests(_TempDirTest):
    def report(self, runs: int, **modes: list[tuple[int, float]]) -> tuple[dict[str, Any], str]:
        cells = {
            mode: {
                "rows": [
                    {"iteration": it, "warmup": warmup, "git_ms": ms, "stat_ms": ms}
                    for it, value in rounds
                    for warmup, ms in ((True, 9999.0), (False, value))
                ]
            }
            for mode, rounds in modes.items()
        }
        (self.dir / "metadata_cache.json").write_text(
            json.dumps({"files": 150, "runs": runs, "cells": cells}), encoding="utf-8"
        )
        summary = calc_stats.build_summary(self.dir)
        return summary["metadata_cache"], calc_stats.render_markdown(summary)

    def test_interrupted_run_does_not_turn_speedup_into_slowdown(self) -> None:
        # Issue #22 E12: means are 100 / 200 = 0.50x, the only shared round is 100 / 50.
        mc, md = self.report(5, ttl0=[(1, 100.0)], ttl1000=[(1, 50.0), (2, 350.0)])
        for metric in ("git_ms", "stat_ms"):
            self.assertIsNone(mc["comparisons"][metric]["speedup_mean"])
            self.assertEqual(mc["comparisons"][metric]["paired_only_speedup_mean"], 2.0)
            self.assertIsNone(mc["comparisons"][metric]["speedup_median"])
            self.assertEqual(mc["comparisons"][metric]["paired_only_speedup_median"], 2.0)
            self.assertIsNone(mc["comparisons"][metric]["latency_reduction_pct"])
            self.assertEqual(mc["comparisons"][metric]["paired_only_latency_reduction_pct"], 50.0)
            self.assertEqual(mc["comparisons"][metric]["paired_runs"], 1)
            self.assertIsNone(mc["modes"]["ttl1000"][metric]["speedup_vs_ttl0"])
        self.assertIs(mc["complete"], False)
        self.assertIn("INCOMPLETE DATA", md)
        self.assertIn("Planned Runs: `5`", md)
        self.assertNotIn("Measured Runs: `5`", md)
        self.assertNotIn("0.50x", md)

    def test_no_shared_round_gives_no_ratio(self) -> None:
        mc, md = self.report(2, ttl0=[(1, 100.0)], ttl1000=[(2, 350.0)])
        self.assertIsNone(mc["comparisons"]["git_ms"]["speedup_mean"])
        self.assertIsNone(mc["modes"]["ttl1000"]["git_ms"]["speedup_vs_ttl0"])
        self.assertIn("INCOMPLETE DATA", md)

    def test_repeated_round_is_not_paired(self) -> None:
        # Both sides hold two samples, so equal counts alone would hide the mismatch.
        mc, md = self.report(
            2, ttl0=[(1, 100.0), (2, 100.0)], ttl1000=[(1, 50.0), (1, 900.0)]
        )
        self.assertIsNone(mc["comparisons"]["git_ms"]["speedup_mean"])
        self.assertIs(mc["complete"], False)
        self.assertIn("INCOMPLETE DATA", md)

    def test_ext4_ratio_uses_shared_rounds(self) -> None:
        mc, _ = self.report(2, ext4=[(1, 10.0)], ttl0=[(1, 20.0), (2, 180.0)])
        self.assertIsNone(mc["modes"]["ttl0"]["git_ms"]["overhead_ratio_vs_ext4"])
        self.assertEqual(mc["modes"]["ttl0"]["git_ms"]["paired_only_overhead_ratio_vs_ext4"], 2.0)

    def test_complete_run_keeps_all_rounds_and_is_not_flagged(self) -> None:
        mc, md = self.report(
            2, ttl0=[(1, 100.0), (2, 140.0)], ttl1000=[(2, 30.0), (1, 10.0)]
        )
        self.assertIs(mc["complete"], True)
        self.assertEqual(mc["comparisons"]["git_ms"]["speedup_mean"], 6.0)
        self.assertIn("Measured Runs: `2`", md)
        self.assertNotIn("INCOMPLETE DATA", md)


class OtherUnequalSampleTests(_TempDirTest):
    def test_invalid_perf_rounds_cannot_generate_a_ratio_or_publish_reports(self) -> None:
        path = self.dir / "perf_raw.csv"
        (self.dir / "bench_params.json").write_text(
            json.dumps({"e3_e4": {"runs": 3, "ma2_runs": 1}}), encoding="utf-8"
        )
        for field, bad in (
            ("run_id", "other"), ("run_id", ""), ("iteration", "unknown"),
            ("iteration", "-1"), ("iteration", "0"), ("iteration", "1.0"),
            ("iteration", ""), ("iteration", "2"), ("warmup", "1"),
            ("warmup", ""), ("warmup", "unknown"),
        ):
            with self.subTest(field=field, bad=bad):
                base = dict(run_id="test", experiment="E3", workload="MA-2", config="Baseline-0",
                            iteration=1, warmup=0, metric="latency", value=100, unit="ms")
                other = dict(base, config="EpochFS-Default", value=10)
                # Matching invalid labels on both sides used to produce a plausible 0.100x.
                if field != "run_id":
                    base[field] = bad
                other[field] = bad
                eval_lib.write_csv(path, eval_lib.PERF_RAW_COLUMNS, [base, other])
                with self.assertRaisesRegex(ValueError, "perf_raw.csv"):
                    calc_stats.write_reports(self.dir, self.dir)
                self.assertFalse((self.dir / "summary.json").exists())
                self.assertFalse((self.dir / "summary.md").exists())

    def test_perf_rejects_missing_fields_nonfinite_values_and_repeated_rounds(self) -> None:
        path = self.dir / "perf_raw.csv"
        base = dict(run_id="t", experiment="E3", workload="MA-1", config="Baseline-0",
                    iteration=1, warmup=0, metric="latency", value=10, unit="ms")
        invalid = [[dict(base, **{key: " "})]
                   for key in ("experiment", "workload", "config", "metric", "unit")]
        invalid.extend([dict(base, value=value)] for value in ("", " ", "NaN", "Infinity", "-Inf", "1e999"))
        invalid.extend([
            [dict(base, iteration=0, warmup=1, value="NaN"), base],
            [base, base],
            [base, dict(base, value=900)],
        ])
        for rows in invalid:
            with self.subTest(rows=rows):
                eval_lib.write_csv(path, eval_lib.PERF_RAW_COLUMNS, rows)
                with self.assertRaisesRegex(ValueError, "perf_raw.csv"):
                    calc_stats.write_reports(self.dir, self.dir)
                self.assertFalse((self.dir / "summary.json").exists())
                self.assertFalse((self.dir / "summary.md").exists())

    def test_perf_distinguishes_absent_plan_from_invalid_json_types(self) -> None:
        path = self.dir / "perf_raw.csv"
        params = self.dir / "bench_params.json"
        row = dict(run_id="t", experiment="E3", workload="MA-1", config="Baseline-0",
                   iteration=1, warmup=0, metric="latency", value=10, unit="ms")
        eval_lib.write_csv(path, eval_lib.PERF_RAW_COLUMNS, [row])
        for plan in (None, [], "", 0, False, {"e3_e4": None}, {"e3_e4": {"runs": None}}):
            with self.subTest(plan=plan):
                params.write_text(json.dumps(plan), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "bench_params.json"):
                    calc_stats.analyze_perf(path)
        params.write_text("{}", encoding="utf-8")
        self.assertEqual(calc_stats.analyze_perf(path)["status"], "present")

    def test_identical_duplicate_or_missing_ids_are_not_perf_pairs(self) -> None:
        samples = [(1, 2.0), (1, 5.0), (None, 7.0), (2, 3.0)]
        self.assertEqual(calc_stats.paired_samples(samples, samples), ([3.0], [3.0]))

    def test_perf_ratio_uses_shared_rounds(self) -> None:
        path = self.dir / "perf_raw.csv"
        with open(path, "w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(eval_lib.PERF_RAW_COLUMNS)
            for config, it, value in (
                ("Baseline-0", 1, 100), ("EpochFS-Default", 1, 50), ("EpochFS-Default", 2, 350),
            ):
                writer.writerow(["t", "E3", "MA-1", config, it, 0, "latency", value, "ms", ""])
        st = calc_stats.analyze_perf(path)["groups"][0]["configs"]["EpochFS-Default"]
        self.assertEqual(st["n"], 2)
        self.assertEqual(st["mean"], 200.0)
        self.assertEqual(st["overhead_ratio"], 0.5)
        self.assertEqual(st["diff_vs_baseline"], -50.0)
        self.assertEqual(st["paired_n"], 1)
        md = calc_stats.render_markdown(calc_stats.build_summary(self.dir))
        self.assertIn("0.500x (paired rounds n=1)", md)

    def test_shadow_git_ratio_is_withheld_for_unequal_counts(self) -> None:
        path = self.dir / "summary.json"
        stats = calc_stats.compute_sample_stats
        path.write_text(json.dumps({
            "shadow": {"checkpoint_ms_stats": stats([100.0]), "save_ms_stats": stats([4.0])},
            "epochfs": {"checkpoint_ms_stats": stats([50.0, 350.0]), "save_ms_stats": stats([2.0])},
        }), encoding="utf-8")
        comparison = calc_stats.analyze_shadow_git(path)["comparison"]
        self.assertIsNone(comparison["checkpoint_speedup"])
        self.assertEqual(comparison["save_total_speedup"], 2.0)


class ReadAttributionMatchingTests(_TempDirTest):
    @staticmethod
    def gt(session: str, ts: int, op: str = "read") -> dict[str, Any]:
        return {
            "run": "r1", "op_id": f"{session}-{ts}", "scenario": "isolated_views",
            "expected_actor": f"actor:{session}", "expected_session": session,
            "expected_tool": "cat", "op_type": op, "rel_path": "a.txt",
            "pre_blake3": "h", "post_blake3": "h", "issue_ts_ns": ts,
        }

    @staticmethod
    def pred(session: str, ts: int, op: str = "read", tool: str = "cat") -> dict[str, Any]:
        return {
            "run": "r1", "source": "readset" if op == "read" else "history", "event_seq": ts,
            "actor": f"actor:{session}", "session": session, "tool": tool, "op_type": op,
            "rel_path": "a.txt", "pre_blake3": "h", "post_blake3": "h", "ts": ts,
        }

    def analyze(self, gt: list[dict[str, Any]], pred: list[dict[str, Any]]) -> dict[str, Any]:
        gt_path, pred_path = self.dir / "gt.jsonl", self.dir / "pred.jsonl"
        eval_lib.write_jsonl(gt_path, gt)
        eval_lib.write_jsonl(pred_path, pred)
        res = calc_stats.analyze_attribution(gt_path, pred_path)
        return res["scenarios"]["isolated_views"]

    def test_unledgered_read_by_another_session_is_not_paired(self) -> None:
        # git refreshing its index in s2 reads the same content just before s1's read.
        reads = self.analyze(
            [self.gt("s1", 100)], [self.pred("s2", 90, tool="git"), self.pred("s1", 110)]
        )["reads_only"]
        self.assertEqual((reads["Matched"], reads["FN"], reads["FP_spurious"]), (1, 0, 1))
        for level in calc_stats.ATTRIBUTION_LEVELS:
            self.assertEqual(reads["levels"][level]["TP"], 1, level)
            self.assertEqual(reads["levels"][level]["FP_misattr"], 0, level)

    def test_reads_of_two_sessions_match_regardless_of_order(self) -> None:
        reads = self.analyze(
            [self.gt("s1", 100), self.gt("s2", 101)],
            [self.pred("s2", 110), self.pred("s1", 111)],
        )["reads_only"]
        self.assertEqual(reads["levels"]["session"]["TP"], 2)
        self.assertEqual(reads["FP_spurious"], 0)

    def test_read_recorded_under_wrong_session_is_still_penalised(self) -> None:
        reads = self.analyze([self.gt("s1", 100)], [self.pred("s2", 110)])["reads_only"]
        self.assertEqual((reads["Matched"], reads["FN"], reads["FP_spurious"]), (0, 1, 1))
        self.assertEqual(reads["levels"]["session"]["Accuracy"], 0.0)

    def test_mutation_under_wrong_session_stays_a_misattribution(self) -> None:
        muts = self.analyze(
            [self.gt("s1", 100, "write")], [self.pred("s2", 110, "write")]
        )["mutations_only"]
        self.assertEqual(muts["Matched"], 1)
        self.assertEqual(muts["levels"]["session"]["FP_misattr"], 1)


if __name__ == "__main__":
    unittest.main()
