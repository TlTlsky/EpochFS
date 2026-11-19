"""Behavior tests for the M1 Linux probes. Run with python3 -m unittest discover -s scripts/tests."""

import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import time
import unittest


REPO = Path(__file__).resolve().parents[2]


@unittest.skipUnless(sys.platform.startswith("linux"), "M1 probes require Linux")
class M1Tests(unittest.TestCase):
    def setUp(self):
        test_root = Path(os.environ.get("EPOCHFS_M1_TEST_ROOT", Path.home()))
        self.tempdir = tempfile.TemporaryDirectory(prefix="epochfs-m1-test-", dir=test_root)
        self.addCleanup(self.tempdir.cleanup)
        self.work = Path(self.tempdir.name)

    def invoke(self, program, *args):
        script = REPO / program
        interpreter = "bash" if script.suffix == ".sh" else sys.executable
        return subprocess.run(
            [interpreter, script, *map(str, args)], text=True, capture_output=True, timeout=40,
        )

    def output(self, result):
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        return result.stdout

    def test_baseline_environment_records_both_ext4_paths(self):
        result = self.invoke("scripts/check_env.sh", "--workdir", self.work, "--store", self.work)
        report = self.output(result)
        self.assertIn('mode = "baseline"', report)
        self.assertIn('workdir_fs = "ext4"', report)
        self.assertIn('store_fs = "ext4"', report)

    @unittest.skipUnless(Path("/mnt/c").is_mount(), "Windows mount unavailable")
    def test_baseline_rejects_windows_store_even_with_native_workdir(self):
        result = self.invoke("scripts/check_env.sh", "--workdir", self.work, "--store", "/mnt/c")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("store", result.stderr)
        self.assertIn("ext4", result.stderr)

    @unittest.skipUnless(shutil.which("git"), "git required for the real process fixture")
    def test_minimal_probe_distinguishes_three_sessions_and_two_real_tools(self):
        data = json.loads(self.output(self.invoke("scripts/probe_attribution.py", "verify", "--workdir", self.work)))
        self.assertEqual(data["mode"], "Mode-Minimal")
        self.assertEqual(data["matched"], 6)
        self.assertEqual(data["total"], 6)
        self.assertEqual(data["unregistered"]["principal_id"], "UNKNOWN_SESSION")
        self.assertEqual(len({row["session_id"] for row in data["cases"]}), 3)
        self.assertEqual({row["tool"] for row in data["cases"]}, {"git", "python3"})
        self.assertTrue(data["separate_process_sessions"])
        self.assertNotEqual(data.get("observer_pid"), data.get("controller_pid"))
        self.assertNotIn(data["observer_session"], {row["process_session"] for row in data["cases"]})
        self.assertTrue(all(row["source"] == "ProcStatRootAnchor" for row in data["cases"]))

    def test_failed_registration_does_not_execute_the_child(self):
        invalid_directory = self.work / "not-a-directory"
        invalid_directory.touch()
        marker = self.work / "ran"
        result = self.invoke(
            "scripts/probe_attribution.py", "run", "--registry", invalid_directory,
            "--principal", "user:test", "--", sys.executable,
            "-c", "from pathlib import Path; import sys; Path(sys.argv[1]).touch()", marker,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("registry", result.stderr)
        self.assertFalse(marker.exists())

    def test_wrapper_preserves_child_exit_status(self):
        result = self.invoke(
            "scripts/probe_attribution.py", "run", "--registry", self.work,
            "--principal", "user:test", "--", sys.executable, "-c", "raise SystemExit(7)",
        )
        self.assertEqual(result.returncode, 7, result.stderr)

    def test_same_pid_with_wrong_starttime_is_unknown(self):
        stat = Path(f"/proc/{os.getpid()}/stat").read_text()
        starttime = int(stat[stat.rfind(")") + 1 :].split()[19])
        (self.work / "stale.json").write_text(json.dumps({
            "principal_id": "agent:old", "session_id": "old",
            "anchors": [{"pid": os.getpid(), "starttime_ticks": starttime + 1}],
        }))
        result = self.invoke("scripts/probe_attribution.py", "resolve", "--registry", self.work, "--pid", os.getpid())
        self.assertEqual(json.loads(self.output(result))["principal_id"], "UNKNOWN_SESSION")

    def test_bare_ext4_measures_seeded_repeats_without_touching_existing_files(self):
        marker = self.work / "existing.txt"
        marker.write_text("keep")
        result = self.invoke(
            "benches/bare_ext4.py", "--workdir", self.work, "--repeats", 3, "--seq-mib", 1,
            "--files", 4, "--seed", 19,
        )
        rows = [json.loads(line) for line in self.output(result).splitlines()]
        self.assertEqual({row["trial"] for row in rows if not row["warmup"]}, {1, 2, 3})
        self.assertEqual({row["trial"] for row in rows if row["warmup"]}, {0})
        self.assertEqual({row["benchmark_id"] for row in rows}, {"MB-SEQ-IO", "MB-META-SMALL", "MB-MACRO-GIT"})
        self.assertEqual(len(rows), 12)
        self.assertTrue(all(row["profile"] == "bare_ext4" for row in rows))
        self.assertEqual(list(self.work.iterdir()), [marker])
        self.assertEqual(marker.read_text(), "keep")

    def test_generate_truth_uses_real_operations_and_fixed_seed(self):
        def generate():
            result = self.invoke("benches/attribution_ground_truth.py", "generate", "--workdir", self.work, "--seed", 19)
            return [json.loads(line) for line in self.output(result).splitlines()]

        first, second = generate(), generate()
        self.assertEqual([row["op_id"] for row in first], [row["op_id"] for row in second])
        self.assertEqual({row["op_kind"] for row in first}, {"write", "read", "rename", "unlink"})
        self.assertEqual(len({row["expected_principal"] for row in first}), 3)
        self.assertGreaterEqual(len({row["expected_tool"] for row in first}), 2)
        self.assertTrue(all(row["exit_code"] == 0 for row in first))
        self.assertTrue(all(row["result_ok"] for row in first))
        self.assertTrue(all(row["mono_start_ns"] < row["mono_end_ns"] for row in first))

    def test_ground_truth_timeout_reaps_wrapper_and_stops_child(self):
        run_tool = runpy.run_path(str(REPO / "benches/attribution_ground_truth.py")).get("run_tool")
        self.assertIsNotNone(run_tool, "ground truth should own the timed process group")
        worker_pid = self.work / "worker.pid"
        command = [sys.executable, REPO / "scripts/probe_attribution.py", "run", "--registry", self.work,
                   "--principal", "user:test", "--", sys.executable, "-c",
                   "from pathlib import Path; import os,sys,time; "
                   "Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)", worker_pid]
        start = time.monotonic()
        code, _, message = run_tool(command, self.work, timeout=2)
        self.assertLess(time.monotonic() - start, 8)
        self.assertEqual(code, 124, message)
        stat = Path(f"/proc/{worker_pid.read_text()}/stat")
        if stat.exists():
            try:
                record = stat.read_text()
            except FileNotFoundError:
                return
            self.assertEqual(record[record.rfind(")") + 1:].split()[0], "Z")

    def score(self, truth, audit):
        for name, rows in [("truth", truth), ("audit", audit)]:
            (self.work / name).write_text("".join(json.dumps(row) + "\n" for row in rows))
        return self.invoke(
            "benches/attribution_ground_truth.py", "score", "--truth", self.work / "truth", "--audit", self.work / "audit",
        )

    @staticmethod
    def truth_row(i, principal):
        return dict(op_id=str(i), op_kind="read", rel_path=f"f{i}", expected_principal=principal,
                    expected_tool="cat", mono_start_ns=10, mono_end_ns=20, exit_code=0)

    @staticmethod
    def audit_row(i, principal, tool="cat"):
        return dict(op_kind="read", rel_path=f"f{i}", principal_id=principal, tool=tool, mono_ts_ns=15)

    def test_scoring_matches_before_comparing_labels_and_counts_nonmatches(self):
        truth = [self.truth_row(i, "user:u") for i in range(4)]
        audit = [self.audit_row(0, "user:u"), self.audit_row(1, "agent:a"),
                 self.audit_row(2, "UNKNOWN_SESSION"), self.audit_row(9, "agent:a")]
        data = json.loads(self.output(self.score(truth, audit)))
        self.assertEqual(data["counts"], dict(truth=4, audit=4, matched=3, correct=1, wrong=1,
                                              unknown=1, missing=1, extra=1, joint_correct=1))
        self.assertEqual(data["joint_accuracy"], 0.2)
        audit[0]["principal_id"] = "agent:a"
        audit[0]["tool"] = "git"
        changed = json.loads(self.output(self.score(truth, audit)))
        self.assertEqual(data["pairs"], changed["pairs"])
        self.assertEqual(changed["joint_accuracy"], 0.0)

    def test_ambiguous_pairing_is_invalid_instead_of_choosing_an_event(self):
        audit = [self.audit_row(0, "user:u"), self.audit_row(0, "agent:a")]
        result = self.score([self.truth_row(0, "user:u")], audit)
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(result.stdout, result.stderr)
        self.assertEqual(json.loads(result.stdout)["status"], "ambiguous")


if __name__ == "__main__":
    unittest.main()
