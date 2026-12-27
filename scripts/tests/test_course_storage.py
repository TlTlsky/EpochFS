"""Regression tests for course workloads and measurements (no real mounts required)."""
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import mock_open, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bench_perf_storage as bench
import calc_stats
import course_storage as course
import eval_lib


class CourseStorageTests(unittest.TestCase):
    def test_save_sequence(self):
        blocks = course.save_blocks()
        self.assertEqual(blocks, course.save_blocks())
        self.assertEqual(len(set(blocks)), 100)
        self.assertTrue(all(len(b) == 4096 for b in blocks))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "file"
            path.touch()
            with (patch("course_storage.time.sleep") as sleep,
                  patch("course_storage.os.fsync") as fsync,
                  patch("course_storage.os.write", wraps=os.write) as write):
                metrics = course.run_saves(path, blocks, Path("unused"), False)
            self.assertGreater(metrics["elapsed_ms"], 0)
            self.assertEqual(write.call_count, 100)
            self.assertEqual(sleep.call_count, 99)
            self.assertTrue(all(c.args == (0.020,) for c in sleep.call_args_list))
            fsync.assert_called_once()

    def test_recovery_is_untimed_and_rejects_extra_bytes(self):
        blocks = course.save_blocks()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "file"
            path.touch()

            def fake_cli(args, **kwargs):
                self.assertIn("cp-50", args)
                if args[0] == "checkpoint":
                    self.assertEqual(path.read_bytes(), blocks[49])
                elif args[0] == "restore":
                    self.assertEqual(path.read_bytes(), blocks[-1])
                    path.write_bytes(blocks[49] + b"!")

            with (patch("course_storage.time.sleep"),
                  patch("course_storage.eval_lib.run_cli", side_effect=fake_cli)):
                result = course.run_saves(path, blocks, Path("unused"), True)
            self.assertNotIn("elapsed_ms", result)
            self.assertFalse(result["verified"])
            audit = Path(tmp) / "save_100.jsonl"
            eval_lib.write_jsonl(audit, [dict(result, config="test", recovery=True)])
            self.assertEqual(calc_stats.analyze_recovery(audit)["test"]["verified"], 0)

    def test_sqlite_offline_overwrite_and_padding(self):
        with tempfile.TemporaryDirectory() as tmp:
            for mode in ("OFF", "FULL"):
                path = Path(tmp) / f"{mode}.db"
                result = course.sqlite_replay(
                    path, mode, [(2, "a", bytes(7500)), (2, "a", b"x" * 35)], 0
                )
                self.assertEqual(result["logical_bytes"], 7535)
                self.assertGreater(result["wal_page_amplification"], 0)
                self.assertGreaterEqual(result["contended_begin_ms"], 0)
                db = sqlite3.connect(path)
                try:
                    rows = db.execute("SELECT chunk_index, length(data) FROM fs_data").fetchall()
                    self.assertEqual(rows, [(0, 4096)])
                finally:
                    db.close()

    def test_seed_inclusive_and_incremental_savings(self):
        raw = dict(seed_logical_bytes=149000, cas_after_init_bytes=145000,
                   write_naive_bytes=1000, v_cas_apparent_bytes=145250)
        result = calc_stats.compute_storage_derived(raw)
        self.assertAlmostEqual(result["dedup_saving_total_pct"], 100 * (1 - 145250 / 150000))
        self.assertAlmostEqual(result["dedup_saving_delta_pct"], 75)
        raw["v_cas_apparent_bytes"] = 140000
        self.assertEqual(calc_stats.compute_storage_derived(raw)["dedup_saving_delta_pct"], 100)
        raw["write_naive_bytes"] = 0
        self.assertNotIn("dedup_saving_delta_pct", calc_stats.compute_storage_derived(raw))
        del raw["seed_logical_bytes"]
        self.assertNotIn("dedup_saving_total_pct", calc_stats.compute_storage_derived(raw))

    def test_storage_excludes_zero_iteration_and_preserves_t_ci(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "storage_metrics.csv"
            rows = [bench._storage_row("test", "MA-2", "cfg", i, "write_naive_bytes", v, "bytes")
                    for i, v in enumerate([99999, 1, 2, 3, 4, 10])]
            eval_lib.write_csv(path, eval_lib.STORAGE_METRICS_COLUMNS, rows)
            st = calc_stats.analyze_storage(path)["entries"][0]["raw_metrics"]["write_naive_bytes"]
            self.assertEqual((st["n"], st["mean"], st["median"]), (5, 4, 3))
            self.assertAlmostEqual(st["ci_half"], 2.7764 * st["sd"] / (5 ** 0.5))

    @unittest.skipUnless(os.name == "posix", "uses POSIX mount paths")
    def test_proc_mount_escape_decoded_once(self):
        self.assertEqual(eval_lib._mount_path(r"a\134040"), r"a\040")
        target = Path("/tmp/课 设\t测试")
        encoded = r"/tmp/课\040设\011测试"
        with patch("builtins.open", mock_open(read_data=f"1 2 3 4 {encoded} rw\n")):
            self.assertTrue(eval_lib.is_mounted(target))
        with patch("builtins.open", mock_open(read_data=f"x {encoded} fuse.epochfs rw\n")):
            self.assertEqual(eval_lib.list_active_fuse_mounts(Path("/tmp")), [str(target)])


if __name__ == "__main__":
    unittest.main()
