"""Unit tests for scripts/test_all.sh and scripts/fault_injection.sh CLI & guards."""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import e1_e5_runner  # noqa: E402
import eval_lib  # noqa: E402

REPO_ROOT = SCRIPTS_DIR.parent
TEST_ALL_SH = SCRIPTS_DIR / "test_all.sh"
EVAL_ALL_SH = SCRIPTS_DIR / "eval_all.sh"
FAULT_INJECTION_SH = SCRIPTS_DIR / "fault_injection.sh"
E1_E5_RUNNER_PY = SCRIPTS_DIR / "e1_e5_runner.py"


class TestTestAllScriptCliAndGuards(unittest.TestCase):
    def test_help_flag_short_and_long_exit_zero(self) -> None:
        for flag in ("--help", "-h"):
            proc = subprocess.run(
                ["bash", str(TEST_ALL_SH), flag],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("--quick", proc.stdout)
            self.assertIn("--full", proc.stdout)
            self.assertIn("--output-dir", proc.stdout)

    def test_mutually_exclusive_quick_and_full_returns_exit_2(self) -> None:
        proc = subprocess.run(
            ["bash", str(TEST_ALL_SH), "--quick", "--full"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("mutually exclusive", proc.stderr)

    def test_unknown_or_incomplete_arguments_return_exit_2(self) -> None:
        for bad_args in (
            ["--bogus-flag"],
            ["--output-dir"],
            ["--output-dir="],
            ["positional_arg"],
        ):
            proc = subprocess.run(
                ["bash", str(TEST_ALL_SH), *bad_args],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            self.assertEqual(
                proc.returncode,
                2,
                f"expected exit 2 for {bad_args}, got {proc.returncode}: {proc.stderr}",
            )

    def test_output_dir_on_mnt_c_is_rejected_nonzero(self) -> None:
        proc = subprocess.run(
            [
                "bash",
                str(TEST_ALL_SH),
                "--quick",
                "--output-dir",
                "/mnt/c/epochfs_disallowed_test_all_out",
            ],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("/mnt/c", proc.stderr)
        self.assertIn("ext4", proc.stderr)

    def test_fault_injection_cli_help_and_mnt_c_rejection(self) -> None:
        help_proc = subprocess.run(
            ["bash", str(FAULT_INJECTION_SH), "--help"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("--rounds", help_proc.stdout)
        self.assertIn("--output", help_proc.stdout)

        bad_rounds = subprocess.run(
            ["bash", str(FAULT_INJECTION_SH), "--rounds", "0"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        self.assertEqual(bad_rounds.returncode, 2)

        mnt_proc = subprocess.run(
            ["bash", str(FAULT_INJECTION_SH), "--output", "/mnt/c/bad_fi_report.json"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=10.0,
        )
        self.assertNotEqual(mnt_proc.returncode, 0)
        self.assertIn("ext4", mnt_proc.stderr)

    def test_output_dir_fs_accepts_ext4_and_tmpfs_rejects_mnt(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fs_t = e1_e5_runner.check_output_dir_fs(Path(tmp))
            self.assertIn(fs_t, {"ext2/ext3", "ext4", "tmpfs"})

        # /dev/shm on Linux is tmpfs; verify tmpfs output paths are accepted while workdir check_ext4 rejects tmpfs
        shm = Path("/dev/shm")
        if shm.is_dir() and eval_lib.get_fs_type(shm) == "tmpfs":
            self.assertEqual(
                e1_e5_runner.check_output_dir_fs(shm / "epochfs_nonexistent_out"),
                "tmpfs",
            )
            with self.assertRaises(RuntimeError):
                eval_lib.check_ext4(shm)

        for forbidden in ("/mnt/c/epochfs_out", "/mnt/wsl/epochfs_out"):
            with self.assertRaises(RuntimeError):
                e1_e5_runner.check_output_dir_fs(Path(forbidden))

    def test_provenance_helper_clean_and_dirty_repo(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            subprocess.run(["git", "-C", str(repo), "init", "-q", "-b", "main"], check=True)
            (repo / "src.txt").write_text("v1\n", encoding="utf-8")
            bin_file = repo / "bin" / "epochfs"
            bin_file.parent.mkdir()
            bin_payload = b"#!/bin/sh\necho ok\n"
            bin_file.write_bytes(bin_payload)
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(repo),
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@local",
                    "commit",
                    "-qm",
                    "init",
                ],
                check=True,
            )
            expected_head = subprocess.run(
                ["git", "-C", str(repo), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            expected_sha = hashlib.sha256(bin_payload).hexdigest()

            # Uncommitted artifact inside output_dir must NOT mark git_dirty=True
            out_dir = repo / "eval" / "raw_results" / "regression_full"
            out_dir.mkdir(parents=True)
            (out_dir / "compat_report.json").write_text("{}\n", encoding="utf-8")

            prov_clean = e1_e5_runner.collect_provenance(
                output_dir=out_dir,
                bin_path=bin_file,
                repo_root=repo,
            )
            self.assertEqual(prov_clean["git_commit"], expected_head)
            self.assertEqual(prov_clean["git_branch"], "main")
            self.assertIs(prov_clean["git_dirty"], False)
            self.assertEqual(prov_clean["git_dirty_paths"], [])
            self.assertEqual(prov_clean["epochfs_sha256"], expected_sha)

            # Modifying a tracked file outside output_dir MUST mark git_dirty=True
            (repo / "src.txt").write_text("v2-dirty\n", encoding="utf-8")
            prov_dirty = e1_e5_runner.collect_provenance(
                output_dir=out_dir,
                bin_path=bin_file,
                repo_root=repo,
            )
            self.assertIs(prov_dirty["git_dirty"], True)
            self.assertEqual(prov_dirty["git_dirty_paths"], ["src.txt"])

    def test_no_hardcoded_verified_boolean_literals_in_runners(self) -> None:
        pat = re.compile(r'"[a-zA-Z0-9_]*verified"\s*:\s*True\b')
        for script_path in (E1_E5_RUNNER_PY, FAULT_INJECTION_SH):
            src = script_path.read_text(encoding="utf-8")
            matches = pat.findall(src)
            self.assertEqual(
                matches,
                [],
                f"found hardcoded '*verified': True literal in {script_path.name}: {matches}",
            )

    def test_eval_all_help_and_only_stage_validation(self) -> None:
        for flag in ("--help", "-h"):
            proc = subprocess.run(
                ["bash", str(EVAL_ALL_SH), flag],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertIn("bench_metadata_cache.py", proc.stdout)
            self.assertIn("bench_shadow_git_inotify.py", proc.stdout)
            self.assertIn("--only", proc.stdout)

        for bad_args in (
            ["--only"],
            ["--only="],
            ["--only", "nonexistent_stage"],
            ["--only", "metadata_cache,"],
            ["--run-id", "../escape"],
            ["--unknown-flag"],
        ):
            proc = subprocess.run(
                ["bash", str(EVAL_ALL_SH), *bad_args],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=10.0,
            )
            self.assertEqual(
                proc.returncode,
                2,
                f"expected exit 2 for {bad_args}, got {proc.returncode}: {proc.stderr}",
            )


if __name__ == "__main__":
    unittest.main()
