"""Regression tests for the M1 environment preflight on Linux."""

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

try:
    import tomllib
except ImportError:
    tomllib = None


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

    def live_mount_fixture(self, free_bytes, options="rw"):
        mountpoint = self.work / "mountpoint"
        mountpoint.mkdir(exist_ok=True)
        hook_dir = Path(tempfile.mkdtemp(prefix="mount-probe-", dir=self.work))
        # Model the host's FUSE responses while still exercising the Bash CLI.
        (hook_dir / "sitecustomize.py").write_text(f"""
import json
import shutil
import subprocess
from types import SimpleNamespace

mountpoint = {str(mountpoint)!r}
run = subprocess.run
disk_usage = shutil.disk_usage

def find_mount(command, *args, **kwargs):
    if command[0] == "findmnt" and mountpoint in command:
        mount = {{"target": mountpoint, "fstype": "fuse.epochfs", "options": {options!r}}}
        return subprocess.CompletedProcess(command, 0, json.dumps({{"filesystems": [mount]}}), "")
    return run(command, *args, **kwargs)

def measure_space(path):
    if str(path) == mountpoint:
        return SimpleNamespace(free={free_bytes})
    return disk_usage(path)

subprocess.run = find_mount
shutil.disk_usage = measure_space
""", encoding="utf-8")
        paths = [str(hook_dir), os.environ.get("PYTHONPATH", "")]
        return mountpoint, dict(os.environ, PYTHONPATH=os.pathsep.join(filter(None, paths)))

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

    def test_live_mount_space_is_reported_and_enforced_only_in_full_mode(self):
        minimum = 20 * 1024**3
        mountpoint, env = self.live_mount_fixture(minimum - 1)
        baseline = self.invoke("--mountpoint", mountpoint, env=env)
        self.assertEqual(baseline.returncode, 0, baseline.stderr)
        self.assertIn(f"mountpoint_free_bytes = {minimum - 1}", baseline.stdout)
        self.assertNotIn("mountpoint_fs_magic", baseline.stdout)

        full = self.invoke("--mode", "full", "--mountpoint", mountpoint, env=env)
        self.assertNotEqual(full.returncode, 0)
        self.assertIn("mountpoint needs at least 20 GiB free", full.stderr)
        self.assertIn(f"mountpoint_free_bytes = {minimum - 1}", full.stdout)

        mountpoint, env = self.live_mount_fixture(minimum)
        at_limit = self.invoke("--mode", "full", "--mountpoint", mountpoint, env=env)
        self.assertIn(f"mountpoint_free_bytes = {minimum}", at_limit.stdout)
        self.assertNotIn("mountpoint needs at least 20 GiB free", at_limit.stderr)
        self.assertEqual(list(self.work.glob("**/__pycache__/sitecustomize.*.pyc")), [])

    @unittest.skipUnless(tomllib, "TOML round-trip checking requires Python 3.11+")
    def test_manifest_round_trips_mount_options_through_tomllib(self):
        options = 'rw,label="路径\\file\t\x7f"'
        mountpoint, env = self.live_mount_fixture(0, options)
        result = self.invoke("--mountpoint", mountpoint, env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        manifest = tomllib.loads(result.stdout)
        self.assertEqual(manifest["mountpoint_mount_options"], options)
        self.assertEqual(manifest["mountpoint_fs"], "fuse.epochfs")
        self.assertEqual(manifest["uid"], os.getuid())
        self.assertIsInstance(manifest["fuse_device_access"], bool)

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
