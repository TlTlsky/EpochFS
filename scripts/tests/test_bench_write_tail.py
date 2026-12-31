"""Paired write-tail diagnostics, using synthetic samples only."""
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bench_write_tail as bench
import eval_lib


def sample(pair, role, ms):
    # Stagger file starts. The file interval must exclude time waiting to start.
    marks = [[(ms - 54 + 20 * (i // 4) + t) * 1_000_000 for t in (0, 1, 2, 2 + i, 3 + i)]
             for i in range(bench.FILES)]
    return dict(pair=pair, role=role, ms=ms, ok=True, marks_ns=marks, warmup=pair == 0,
                position=bench.order(pair).index(role), fsck=True, client_tids=[1, 2, 3, 4],
                verified_files=bench.FILES, event_paths=bench.FILES, block_bytes=bench.BLOCK_BYTES,
                write_ns=[[3000] * (bench.FILE_BYTES // bench.BLOCK_BYTES)] * bench.FILES)


class WriteTailTests(unittest.TestCase):
    def test_warmup_then_alternating_order(self):
        ab = ("baseline", "candidate")
        self.assertEqual([bench.order(i) for i in range(5)], [ab[::-1], ab, ab[::-1], ab, ab[::-1]])

    def test_pair_by_id_exclude_warmup_and_pool_file_intervals(self):
        rows = [sample(0, role, 9999) for role in bench.ROLES]
        for row in rows:
            row["write_ns"] = [[10_000] * 64] * bench.FILES
        rows.extend([sample(1, "baseline", 100), sample(1, "candidate", 80),
                     sample(2, "candidate", 220), sample(2, "baseline", 200)])
        result = bench.summarize(rows, 2)
        self.assertEqual(result["candidate_wins"], 1)
        self.assertEqual(result["paired_wall_median_change_pct"], -5)
        self.assertEqual(result["baseline"]["wall_p50_ms"], 150)
        self.assertEqual(result["baseline"]["wall_p90_ms"], 190)
        self.assertEqual(result["candidate"]["files"], 24)
        self.assertAlmostEqual(result["candidate"]["file_p95_ms"], 13.85)
        self.assertAlmostEqual(result["candidate"]["fsync_p95_ms"], 10.85)
        self.assertEqual(result["candidate"]["open_p95_ms"], 1)
        self.assertEqual(result["candidate"]["write_call_p99_us"], 3)
        self.assertEqual(result["candidate"]["write_calls"], 1536)
        self.assertEqual(result["by_order"]["AB"]["median_change_pct"], -20)
        self.assertEqual(result["by_order"]["BA"]["median_change_pct"], 10)

    def test_reject_missing_duplicate_failed_or_partial_samples(self):
        rows = [sample(i, role, 100) for i in range(2) for role in bench.order(i)]
        result = bench.summarize(rows, 1)
        self.assertEqual(result["candidate_wins"], 0)
        self.assertEqual(result["candidate"]["wall_p90_ms"], 100)
        for invalid in (rows[:-1], rows[1:], rows + [rows[-1]],
                        rows[:-1] + [dict(rows[-1], ok=False)],
                        rows[:-1] + [dict(rows[-1], fsck=False)],
                        rows[:-1] + [dict(rows[-1], event_paths=0)],
                        rows[:-1] + [dict(rows[-1], position=0)],
                        rows[:-1] + [dict(rows[-1], ms=1)],
                        rows[:-1] + [dict(rows[-1], write_ns=[])],
                        rows[:-1] + [dict(rows[-1], marks_ns=[[0, 2, 1, 4, 5]] * bench.FILES)],
                        rows[:-1] + [dict(rows[-1], marks_ns=[None] * bench.FILES)]):
            with self.assertRaises(ValueError):
                bench.summarize(invalid, 1)

    def test_reject_extra_clients_and_calls_exceeding_write_phase(self):
        rows = [sample(i, role, 100) for i in range(2) for role in bench.order(i)]
        with self.assertRaisesRegex(ValueError, "verification"):
            bench.summarize(rows[:-1] + [dict(rows[-1], client_tids=[1, 2, 3, 4, 4])], 1)
        rows[-1]["write_ns"][0] = [1_000_000] * 64
        with self.assertRaisesRegex(ValueError, "write timings"):
            bench.summarize(rows, 1)

    def test_interruption_keeps_raw_evidence_and_refuses_reuse(self):
        def interrupt(binary, layout, data, row):
            row["marks_ns"] = [None] * bench.FILES
            raise KeyboardInterrupt

        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "run"
            args = ["--baseline", sys.executable, "--candidate", sys.executable,
                    "--pairs", "1", "--output", str(output)]
            with patch("sys.stderr"), self.assertRaises(SystemExit):
                bench.main(args)
            self.assertFalse(output.exists())
            args.append("--allow-identical")
            with (patch.object(bench, "sample", side_effect=interrupt),
                  patch.object(bench, "corpus", return_value=[])):
                with self.assertRaises(KeyboardInterrupt):
                    bench.main(args)
                with self.assertRaises(FileExistsError):
                    bench.main(args)
            row, = eval_lib.read_jsonl(output / "raw.jsonl")
            self.assertFalse(row["ok"])
            self.assertIn("KeyboardInterrupt", row["error"])
            self.assertEqual(len(row["marks_ns"]), bench.FILES)
            self.assertFalse((output / "summary.json").exists())


if __name__ == "__main__":
    unittest.main()
