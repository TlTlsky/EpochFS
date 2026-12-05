"""Unit tests for scripts/test_all.sh and scripts/fault_injection.sh CLI & guards."""

from __future__ import annotations

import subprocess
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SCRIPTS_DIR.parent
TEST_ALL_SH = SCRIPTS_DIR / "test_all.sh"
FAULT_INJECTION_SH = SCRIPTS_DIR / "fault_injection.sh"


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


if __name__ == "__main__":
    unittest.main()
