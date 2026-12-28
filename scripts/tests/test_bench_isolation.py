"""Process isolation and interrupted mount startup regressions."""
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bench_attribution
import bench_perf_storage
import eval_lib


class BenchmarkIsolationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.original = {"XDG_STATE_HOME": str(self.root / "outside")}
        for context in (patch.object(eval_lib, "CACHE_EVAL_ROOT", self.root / "scratch"),
                        patch.object(eval_lib, "EVAL_RAW_ROOT", self.root / "results"),
                        patch.dict(os.environ, self.original)):
            context.start()
            self.addCleanup(context.stop)
        os.environ.pop("EPOCHFS_RUNTIME_DIR", None)

    def test_benchmark_children_share_private_directories(self):
        def inspect_child(args):
            env = subprocess.check_output([
                sys.executable, "-c", "import json, os; print(json.dumps("
                "[os.environ['XDG_STATE_HOME'], os.environ['EPOCHFS_RUNTIME_DIR']]))"
            ], text=True)
            state, runtime = map(Path, json.loads(env))
            self.assertNotEqual(state, runtime)
            for folder in (state, runtime):
                self.assertTrue(folder.is_dir() and folder.is_relative_to(self.root / "scratch"))
            self.assertEqual(str(state), os.environ["XDG_STATE_HOME"])
            self.assertEqual(str(runtime), os.environ["EPOCHFS_RUNTIME_DIR"])
            raise KeyboardInterrupt

        for module in (bench_perf_storage, bench_attribution):
            with patch.object(module, "_run", side_effect=inspect_child), self.assertRaises(KeyboardInterrupt):
                module.main([])
            self.assertEqual(os.environ["XDG_STATE_HOME"], self.original["XDG_STATE_HOME"])
            self.assertNotIn("EPOCHFS_RUNTIME_DIR", os.environ)
            self.assertFalse(list((self.root / "scratch").iterdir()))

    def test_sqlite_only_never_resolves_epochfs(self):
        with (patch.object(eval_lib, "find_release_binaries", side_effect=AssertionError),
              patch.object(eval_lib, "check_ext4", return_value="ext4"),
              patch.object(eval_lib, "list_active_fuse_mounts", return_value=[]),
              patch.object(eval_lib, "is_mounted", return_value=False),
              patch.object(bench_perf_storage, "bench_sqlite") as sqlite):
            self.assertEqual(bench_perf_storage.main(["--only", "SQLITE-4K", "--run-id", "test"]), 0)
        sqlite.assert_called_once()
        manifest = json.loads((self.root / "results/test/env_manifest.json").read_text("utf8"))
        self.assertEqual(manifest["epochfs_bin"], "")
        self.assertEqual(os.environ["XDG_STATE_HOME"], self.original["XDG_STATE_HOME"])
        self.assertNotIn("EPOCHFS_RUNTIME_DIR", os.environ)

    def test_keyboard_interrupt_after_popen_reaps_mount(self):
        interrupted = KeyboardInterrupt()
        with (patch.object(eval_lib, "check_ext4"),
              patch.object(eval_lib, "is_mounted", side_effect=[False, True]),
              patch.object(eval_lib, "force_unmount") as unmount,
              patch.object(eval_lib.subprocess, "Popen") as launch,
              patch.object(eval_lib.time, "monotonic", side_effect=interrupted)):
            proc = launch.return_value
            proc.poll.return_value = None
            with self.assertRaises(KeyboardInterrupt) as caught:
                eval_lib.spawn_mount(self.root / "mnt", lower=self.root / "lower",
                                     bin_path=self.root / "fake", auto_init=False)
            self.assertIs(caught.exception, interrupted)
            proc.send_signal.assert_called_once_with(signal.SIGTERM)
            proc.wait.assert_called_once_with(timeout=3.0)
            unmount.assert_called_once_with(self.root / "mnt")

    def test_export_predictions_propagates_readset_v2_attribution_fields(self):
        pred_path = self.root / "pred.jsonl"
        fake_history = []
        fake_readsets = [
            {
                "session_id": "agy-s1",
                "branch_id": "main",
                "rel_path": "iso/config.toml",
                "content_hash": "a" * 64,
                "first_seq": 7,
                "last_read_ns": 123456789,
                "actor_id": "agent:antigravity",
                "last_tool_name": "python3",
                "trust_level": "L3",
            },
            {
                "session_id": "user-main",
                "branch_id": "main",
                "rel_path": "iso/legacy.txt",
                "content_hash": "b" * 64,
                "first_seq": 8,
                "last_read_ns": 123456999,
                "actor_id": "",
                "last_tool_name": "   ",
                "trust_level": "",
            },
        ]
        with patch.object(eval_lib, "run_cli", side_effect=[fake_history, fake_readsets]):
            hist_cnt, rs_cnt = bench_attribution.export_predictions(
                self.root / "mnt", "r1_isolated", pred_path, self.root / "epochfs"
            )
        self.assertEqual((hist_cnt, rs_cnt), (0, 2))
        rows = [json.loads(line) for line in pred_path.read_text("utf8").splitlines() if line.strip()]
        self.assertEqual(rows[0]["actor"], "agent:antigravity")
        self.assertEqual(rows[0]["session"], "agy-s1")
        self.assertEqual(rows[0]["tool"], "python3")
        self.assertEqual(rows[0]["trust_level"], "L3")
        self.assertIsNone(rows[1]["actor"])
        self.assertIsNone(rows[1]["tool"])
        self.assertIsNone(rows[1]["trust_level"])


if __name__ == "__main__":
    unittest.main()
