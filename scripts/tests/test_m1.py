"""Behavior tests for the M1 Linux probes. Run with python3 -m unittest discover -s scripts/tests."""

import json
import os
from pathlib import Path
import runpy
from select import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock


REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))


@unittest.skipUnless(sys.platform.startswith("linux"), "M1 probes require Linux")
class M1Tests(unittest.TestCase):
    def setUp(self):
        test_root = Path(os.environ.get("EPOCHFS_M1_TEST_ROOT", Path.home()))
        self.tempdir = tempfile.TemporaryDirectory(prefix="epochfs-m1-test-", dir=test_root)
        self.addCleanup(self.tempdir.cleanup)
        self.work = Path(self.tempdir.name)

    def invoke(self, program, *args, env=None):
        script = REPO / program
        interpreter = "bash" if script.suffix == ".sh" else sys.executable
        return subprocess.run(
            [interpreter, script, *map(str, args)], text=True, capture_output=True, timeout=40,
            env=env,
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

    def test_launcher_beacon_matches_registered_session_and_can_be_disabled(self):
        keys = ("EPOCH_SESSION_ID", "EPOCH_PRINCIPAL_ID", "EPOCH_SESSION_TOKEN")
        env = {**os.environ, **dict.fromkeys(keys, "inherited-stale-value")}
        for options in ([], ["--no-env-beacon"]):
            with self.subTest(options=options):
                registry = self.work / str(len(options))
                registry.mkdir()
                result = self.invoke(
                    "scripts/probe_attribution.py", "run", *options, "--registry", registry,
                    "--principal", "user:test", "--", sys.executable,
                    "-c", "import json, os, sys; print(json.dumps([os.environ.get(k) for k in sys.argv[1:]]))",
                    *keys, env=env,
                )
                observed = json.loads(self.output(result))
                manifest, = registry.glob("*.json")
                registration = json.loads(manifest.read_text())
                session = registration["session_id"]
                expected = [None] * len(keys) if options else [session, registration["principal_id"], session]
                self.assertEqual(observed, expected)

    def test_nested_launcher_resolves_inner_without_affecting_unrelated_pids(self):
        script = REPO / "scripts/probe_attribution.py"
        with subprocess.Popen(
            [sys.executable, script, "run", "--registry", self.work, "--principal", "agent:outer", "--",
             sys.executable, script, "run", "--registry", self.work, "--principal", "agent:inner", "--",
             sys.executable, "-c", "import os,sys; print(os.getpid(), os.getppid(), flush=True); sys.stdin.read()"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, start_new_session=True,
        ) as process:
            try:
                self.assertTrue(select([process.stdout], [], [], 10)[0], "nested child did not report PID")
                pid, inner_wrapper = map(int, process.stdout.readline().split())
                for candidate, expected in ((pid, "agent:inner"), (inner_wrapper, "agent:inner"),
                                            (process.pid, "agent:outer"), (os.getpid(), "UNKNOWN_SESSION")):
                    result = self.invoke("scripts/probe_attribution.py", "resolve", "--registry", self.work,
                                         "--pid", candidate)
                    self.assertEqual(json.loads(self.output(result))["principal_id"], expected)
                (self.work / "broken.json").write_text("{")
                result = self.invoke("scripts/probe_attribution.py", "resolve", "--registry", self.work, "--pid", pid)
                self.assertEqual(json.loads(self.output(result))["principal_id"], "agent:inner")
            finally:
                process.communicate(timeout=10)

    def test_same_pid_with_wrong_starttime_is_unknown(self):
        stat = Path(f"/proc/{os.getpid()}/stat").read_text()
        starttime = int(stat[stat.rfind(")") + 1 :].split()[19])
        (self.work / "stale.json").write_text(json.dumps({
            "principal_id": "agent:old", "session_id": "old",
            "anchors": [{"pid": os.getpid(), "starttime_ticks": starttime + 1}],
        }))
        result = self.invoke("scripts/probe_attribution.py", "resolve", "--registry", self.work, "--pid", os.getpid())
        self.assertEqual(json.loads(self.output(result))["principal_id"], "UNKNOWN_SESSION")

    def test_unparseable_proc_stat_is_unknown(self):
        resolve = runpy.run_path(str(REPO / "scripts/probe_attribution.py"))["resolve"]
        for error in (ValueError, IndexError):
            with self.subTest(error=error), mock.patch.dict(resolve.__globals__, {
                "read_stat": mock.Mock(side_effect=error),
            }):
                self.assertEqual(resolve(self.work, os.getpid())["principal_id"], "UNKNOWN_SESSION")

    def test_cgroup_probe_timeout_kills_the_worker_group_and_reports_cleanup_failure(self):
        probe = runpy.run_path(str(REPO / "scripts/probe_attribution.py"))["cgroup_probe"]
        root = mock.MagicMock()
        group = root.__truediv__.return_value.__truediv__.return_value
        group.rmdir.side_effect = OSError(16, "cgroup remained busy")
        worker = mock.MagicMock(pid=12345)
        worker.communicate.side_effect = subprocess.TimeoutExpired("worker fixture", 10)
        with (mock.patch.dict(probe.__globals__, {"Path": lambda value: root if value == "/sys/fs/cgroup" else Path(value)}),
              mock.patch.object(subprocess, "Popen") as launch, mock.patch("os.killpg") as kill):
            launch.return_value.__enter__.return_value = worker
            report = probe()
        self.assertTrue(launch.call_args.kwargs["start_new_session"])
        kill.assert_called_once_with(worker.pid, signal.SIGKILL)
        worker.wait.assert_called_once()
        self.assertEqual(report["operation"], "move_or_read")
        self.assertIn("timed out", report["reason"])
        self.assertIn("cgroup remained busy", report["cleanup_error"])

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

    def test_generate_truth_can_share_an_existing_registry(self):
        workdir = self.work / "measured"
        workdir.mkdir()
        registry = self.work / "registry"
        registry.mkdir()
        marker = registry / "existing.txt"
        marker.write_text("keep")
        result = self.invoke("benches/attribution_ground_truth.py", "generate", "--workdir", workdir,
                             "--rounds", 1, "--registry", registry)
        events = [json.loads(line) for line in self.output(result).splitlines()]
        records = [json.loads(path.read_text()) for path in registry.glob("*.json")]
        self.assertEqual(len(records), 4)
        self.assertCountEqual([row["principal_id"] for row in records], [row["expected_principal"] for row in events])
        self.assertEqual(marker.read_text(), "keep")
        self.assertEqual(list(workdir.iterdir()), [])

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

    def score(self, truth, audit, *options):
        for name, rows in [("truth", truth), ("audit", audit)]:
            (self.work / name).write_text("".join(json.dumps(row) + "\n" for row in rows))
        return self.invoke(
            "benches/attribution_ground_truth.py", "score", "--truth", self.work / "truth", "--audit", self.work / "audit",
            *options,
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

    def test_false_positives_include_observed_and_declared_classes_without_truth_rows(self):
        truth = [self.truth_row(0, "user:u"), self.truth_row(1, "agent:a")]
        audit = [self.audit_row(i, "agent:b") for i in (0, 1, 9)]
        data = json.loads(self.output(self.score(truth, audit)))
        self.assertEqual(data["per_principal"]["agent:b"], dict(tp=0, fn=0, fp=3, tn=0, fpr=1.0))
        self.assertAlmostEqual(data["macro_fpr"], 1 / 3)
        self.assertAlmostEqual(data["fpr_micro"], 3 / 7)
        self.assertEqual(data["unexpected_principals"], ["agent:b"])
        fixed = json.loads(self.output(self.score(truth, audit, "--principal", "agent:idle")))
        self.assertEqual(fixed["per_principal"]["agent:idle"]["tn"], 3)
        self.assertEqual(fixed["precision_named"], 0.0)
        self.assertEqual(fixed["fdr_named"], 1.0)
        self.assertEqual(fixed["spurious_rate"], 0.5)

    def test_score_rejects_invalid_truth_principals_without_emitting_metrics(self):
        for principal in ("UNKNOWN_SESSION", "", " ", None, 1):
            with self.subTest(principal=principal):
                result = self.score([self.truth_row(0, "user:u"), self.truth_row(1, principal)],
                                    [self.audit_row(0, "user:u"), self.audit_row(1, "UNKNOWN_SESSION")])
                self.assertNotEqual(result.returncode, 0)
                data = json.loads(result.stdout)
                self.assertEqual(data["status"], "invalid_principals")
                self.assertNotIn("precision_named", data)

    def test_score_rejects_invalid_audit_principals_without_emitting_metrics(self):
        for principal in ("", " ", None, 1):
            with self.subTest(principal=principal):
                result = self.score([self.truth_row(0, "user:u")], [self.audit_row(0, principal)])
                self.assertNotEqual(result.returncode, 0)
                data = json.loads(result.stdout)
                self.assertEqual(data["status"], "invalid_audit_principals")
                self.assertNotIn("precision_named", data)

    def test_score_matches_python_entry_points_without_matching_unrelated_names(self):
        truth = [{**self.truth_row(0, "user:u"), "expected_tool": "python3"}]
        cases = (("python", 1.0), ("python3", 1.0), ("python3.10", 1.0), ("python3.14t", 1.0),
                 ("python2", 0.0), ("python3-helper", 0.0))
        for observed, expected in cases:
            with self.subTest(observed=observed):
                data = json.loads(self.output(self.score(truth, [self.audit_row(0, "user:u", observed)])))
                self.assertEqual(data["joint_accuracy"], expected)

    def test_pairing_reports_both_directions_in_an_overlapping_conflict(self):
        first = self.truth_row(0, "user:u")
        second = {**first, "op_id": "1", "mono_start_ns": 15}
        late = self.audit_row(0, "user:u")
        early = {**late, "mono_ts_ns": 12}
        data = json.loads(self.score([first, second], [late, early]).stdout)
        self.assertEqual(data["status"], "ambiguous")
        self.assertIn({"op_id": "0", "audit_indices": [0, 1]}, data["conflicts"])
        self.assertIn({"op_ids": ["0", "1"], "audit_indices": [0]}, data["conflicts"])


if __name__ == "__main__":
    unittest.main()
