"""Pipe supervision and inotify measurement regressions, without FUSE."""
import json
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import exp_pipe_twoproc as pipes
import bench_shadow_git_inotify as bench


def stuck(peer):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    peer.step("STUCK")
    time.sleep(30)


def abrupt(peer):
    if peer.index:
        os._exit(7)
    peer.expect("UNREACHABLE")


@unittest.skipUnless(sys.platform.startswith("linux"), "requires fork and inotify")
class CourseExperiments(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)

    def test_reap_unresponsive_workers(self):
        with patch.object(pipes, "STEP_TIMEOUT_SEC", 0.3):
            with self.assertRaisesRegex(TimeoutError, "STUCK"):
                pipes.run_pair(self.out, stuck)
        result = json.loads((self.out / "workers.jsonl").read_text())
        self.assertEqual(list(result["exits"].values()), [-signal.SIGKILL] * 2)

    def test_early_exit_wakes_parent(self):
        with self.assertRaisesRegex(RuntimeError, "exited 7"):
            pipes.run_pair(self.out, abrupt)
        result = json.loads((self.out / "workers.jsonl").read_text())
        self.assertNotIn(None, result["exits"].values())

    @unittest.skipUnless(shutil.which("git"), "needs git")
    def test_git_and_hash_reader_do_not_trigger_opens(self):
        repo = bench.Shadow(self.out, self.out)
        read_dir = self.out / "reads"
        read_dir.mkdir()
        name = bench.filename(0)
        path = repo.work / name
        path.write_bytes(bench.version(0, 0))
        (read_dir / name).hardlink_to(path)
        repo.snapshot()

        def workload():
            # One client open, independent of how many times Git reads the same inode.
            (read_dir / name).read_bytes()
            (repo.requests / name).touch()
            pipes.overwrite(path, bench.version(0, 1))

        bench.monitored(repo, read_dir, workload)
        events = bench.read_rows(self.out / "inotify.jsonl")
        self.assertEqual([r["mask"] for r in events], [bench.OPEN, bench.CLOSE_WRITE])
        self.assertIn((name, bench.blake3_bytes(bench.version(0, 1))), repo.archived())
        self.assertFalse((repo.work / ".git").exists())

    def test_late_verdict_and_missing_evidence(self):
        events = []
        for i in range(3):
            name = bench.filename(i)
            pipes.record(self.out / "trace.jsonl", step="OVERWRITE", path=name,
                         target_us=500, start_ns=500000)
            pipes.record(self.out / "requests.jsonl", path=name, request_ns=600000, read_ns=0)
            if i == 2:
                continue
            current = bench.blake3_bytes(bench.version(i, 2))
            bound = bench.blake3_bytes(bench.version(i, i+1))
            events.append(dict(path=name, mask=bench.OPEN, ns=800000, digest=bound))
            pipes.record(self.out / "decisions.jsonl", path=name, ns=900000, current=current,
                         bound=bound, status="Fresh" if i == 1 else "Stale")
        metrics = bench.summarize(self.out, 3, set(), events)
        self.assertEqual(metrics["late_reads"], 2)
        self.assertEqual(metrics["missing_claims"], 1)
        self.assertEqual(metrics["false_fresh"], 1)
        self.assertEqual(metrics["missed_versions"], 6)

    def test_standard_whl02_fixtures_wired_into_pipe_experiment(self):
        self.assertEqual(pipes.parse_batch_limit(pipes.LIMIT_VARIANTS[100]), 100)
        self.assertEqual(pipes.parse_batch_limit(pipes.LIMIT_VARIANTS[150]), 150)
        self.assertEqual(pipes.parse_batch_limit(pipes.LIMIT_VARIANTS[200]), 200)
        self.assertEqual(len(pipes.LOG.splitlines()), 120)
        self.assertEqual(
            bench.blake3_bytes(pipes.LOG),
            pipes.MANIFEST["fixtures"]["access_120.log"]["blake3"],
        )

    def test_attr_ttl_ms_defaults_to_1000_and_allows_zero_ablation(self):
        import argparse

        fake_bin = self.out / "fake_epochfs"
        fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_bin.chmod(0o755)
        out_default = self.out / "out_default"
        out_zero = self.out / "out_zero"

        with patch.object(sys, "argv", ["exp_pipe_twoproc.py", "--bin", str(fake_bin), "--scratch", str(self.out), "--out", str(out_default)]):
            args_default = pipes.options(argparse.ArgumentParser(prog="exp_pipe_twoproc.py"))
        self.assertEqual(args_default.attr_ttl_ms, 1000)

        with patch.object(sys, "argv", ["exp_pipe_twoproc.py", "--bin", str(fake_bin), "--scratch", str(self.out), "--out", str(out_zero), "--attr-ttl-ms", "0"]):
            args_zero = pipes.options(argparse.ArgumentParser(prog="exp_pipe_twoproc.py"))
        self.assertEqual(args_zero.attr_ttl_ms, 0)


if __name__ == "__main__":
    unittest.main()
