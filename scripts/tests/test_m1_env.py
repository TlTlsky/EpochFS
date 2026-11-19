"""Regression tests for the M1 environment preflight on Linux."""

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[2] / "scripts/check_env.sh"


@unittest.skipUnless(sys.platform.startswith("linux"), "environment preflight requires Linux")
class EnvironmentTests(unittest.TestCase):
    def setUp(self):
        test_root = Path(os.environ.get("EPOCHFS_M1_TEST_ROOT", Path.home()))
        tempdir = tempfile.TemporaryDirectory(prefix="epochfs-env-test-", dir=test_root)
        self.addCleanup(tempdir.cleanup)
        self.work = Path(tempdir.name)

    def invoke(self, *args, env=None):
        return subprocess.run(
            [shutil.which("bash"), SCRIPT, "--workdir", self.work, "--store", self.work, *args],
            env=env, text=True, capture_output=True, timeout=60,
        )

    def test_reports_ext4_magic_and_mount_options(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('workdir_fs_magic = "ef53"', result.stdout)
        self.assertIn('workdir_mount_options = "', result.stdout)

    def test_pre_mountpoint_accepts_native_directory(self):
        mountpoint = self.work / "mountpoint"
        mountpoint.mkdir()
        result = self.invoke("--pre-mountpoint", mountpoint)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('mountpoint_fs = "ext4"', result.stdout)

    def test_live_check_rejects_unmounted_directory(self):
        result = self.invoke("--mountpoint", self.work)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("live FUSE mount", result.stderr)

    @unittest.skipUnless(Path("/mnt/d").is_dir(), "second Windows drive unavailable")
    def test_symlink_to_non_c_windows_drive_is_rejected(self):
        alias = self.work / "windows-drive"
        alias.symlink_to("/mnt/d", target_is_directory=True)
        result = self.invoke("--store", alias)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Windows drive", result.stderr)
        self.assertIn("/mnt/d", result.stderr)

    def test_load_gate_applies_only_in_full_mode(self):
        baseline = self.invoke("--max-load1", "0")
        self.assertEqual(baseline.returncode, 0, baseline.stderr)
        full = self.invoke("--mode", "full", "--max-load1", "0")
        self.assertNotEqual(full.returncode, 0)
        self.assertIn("1-minute load", full.stderr)
        self.assertIn("max_load1 = 0.0", full.stdout)
        self.assertIn("min_free_bytes = 21474836480", full.stdout)

    @unittest.skipUnless(importlib.util.find_spec("pytest"), "pytest module unavailable")
    def test_installed_pytest_module_is_detected_without_console_script(self):
        bin_dir = self.work / "bin"
        bin_dir.mkdir()
        (bin_dir / "python3").symlink_to(sys.executable)
        for utility in ("findmnt", "git", "stat"):
            (bin_dir / utility).symlink_to(shutil.which(utility))
        env = dict(os.environ, PATH=str(bin_dir), PYTHONPATH=os.pathsep.join(sys.path))
        result = self.invoke(env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('pytest = "pytest ', result.stdout)


if __name__ == "__main__":
    unittest.main()
