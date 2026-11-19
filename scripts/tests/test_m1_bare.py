"""Regression tests for isolation and raw failures in the M1 bare smoke runner."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


BENCH = Path(__file__).resolve().parents[2] / "benches/bare_ext4.py"


@unittest.skipUnless(sys.platform.startswith("linux") and shutil.which("git"), "Linux and Git required")
class BareExt4Tests(unittest.TestCase):
    def setUp(self):
        root = Path(os.environ.get("EPOCHFS_M1_TEST_ROOT", Path.home()))
        self.tempdir = tempfile.TemporaryDirectory(prefix="epochfs-m1-bare-test-", dir=root)
        self.addCleanup(self.tempdir.cleanup)
        self.scratch = Path(self.tempdir.name)
        self.workdir = self.scratch / "work"
        self.workdir.mkdir()
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)

    def invoke(self, *args):
        return subprocess.run(
            [sys.executable, BENCH, "--workdir", self.workdir, "--repeats", "1",
             "--seq-mib", "1", "--files", "4", "--seed", "27", *args],
            env=self.env, text=True, capture_output=True, timeout=60,
        )

    def test_git_environment_cannot_change_an_external_disposable_repository(self):
        external = self.scratch / "external"
        external.mkdir()

        def git(*args):
            return subprocess.check_output(
                ["git", "-C", external, "-c", "user.name=Scratch", "-c", "user.email=test@example.invalid",
                 "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
                env=self.env, text=True, stderr=subprocess.PIPE, timeout=10,
            )

        git("init", "--quiet", "--template=")
        git("commit", "--quiet", "--allow-empty", "-m", "Start scratch fixture")
        marker = external / "fixture.txt"
        marker.write_text("outside the trial directory\n", encoding="utf-8")
        original_head = git("rev-parse", "HEAD")
        original_status = git("status", "--porcelain")

        poisoned_config = self.scratch / "gitconfig"
        poisoned_config.write_text("[init]\n\tdefaultBranch = invalid branch name\n", encoding="utf-8")
        self.env.update(GIT_DIR=str(external / ".git"), GIT_WORK_TREE=str(external),
                        GIT_CONFIG_GLOBAL=str(poisoned_config))
        result = self.invoke()
        self.env["GIT_CONFIG_GLOBAL"] = os.devnull

        self.assertEqual(git("rev-parse", "HEAD"), original_head)
        self.assertEqual(git("status", "--porcelain"), original_status)
        self.assertEqual(marker.read_text(encoding="utf-8"), "outside the trial directory\n")
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(sum(row["benchmark_id"] == "MB-MACRO-GIT" for row in rows), 2)

    def test_failures_preserve_exit_code_parameters_and_timing(self):
        bin_dir = self.scratch / "bin"
        bin_dir.mkdir()
        cargo = bin_dir / "cargo"
        cargo.write_text(
            '#!/bin/sh\n[ "$1" != --version ] || { echo "cargo test stub"; exit 0; }\n'
            '[ "$*" = "check --offline --locked" ] || exit 24\n'
            'echo "intentional fixture failure" >&2\nexit 23\n',
            encoding="utf-8",
        )
        cargo.chmod(0o755)
        self.env["PATH"] = f"{bin_dir}{os.pathsep}{self.env['PATH']}"
        result = self.invoke("--toolchain")

        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertEqual(len(rows), 10)
        self.assertTrue(all(row["workdir"] == str(self.workdir.resolve()) for row in rows))
        self.assertTrue(all((row["seed"], row["seq_mib"], row["files"]) == (27, 1, 4) for row in rows))
        self.assertTrue(all(row["mono_end_ns"] > row["mono_start_ns"] for row in rows))
        failures = [row for row in rows if row["benchmark_id"] == "MB-MACRO-CARGO"]
        self.assertEqual(len(failures), 2)
        for row in failures:
            self.assertEqual(row["status"], "failed")
            self.assertEqual(row["exit_code"], 23)
            self.assertIn("intentional fixture failure", row["stderr"])

    def test_pytest_cli_fallback_is_used_when_module_is_unavailable(self):
        bin_dir = self.scratch / "bin"
        bin_dir.mkdir()
        (bin_dir / "sitecustomize.py").write_text(
            "import sys\nsys.modules['pytest'] = None\n", encoding="utf-8",
        )
        cargo = bin_dir / "cargo"
        cargo.write_text('#!/bin/sh\necho "cargo test stub"\n', encoding="utf-8")
        cargo.chmod(0o755)
        pytest = bin_dir / "pytest"
        pytest.write_text('#!/bin/sh\n[ "$1" != --version ] || { echo "pytest CLI fixture"; exit 0; }\n'
                          '[ "$1" = -q ] && [ -f test_fixture.py ]\n', encoding="utf-8")
        pytest.chmod(0o755)
        self.env.update(PATH=f"{bin_dir}{os.pathsep}{self.env['PATH']}", PYTHONPATH=str(bin_dir))

        preflight = subprocess.run(
            ["bash", BENCH.parent.parent / "scripts/check_env.sh", "--workdir", self.workdir,
             "--store", self.workdir], env=self.env, text=True, capture_output=True, timeout=40,
        )
        self.assertEqual(preflight.returncode, 0, preflight.stderr)
        self.assertIn('pytest = "pytest CLI fixture"', preflight.stdout)
        result = self.invoke("--toolchain")
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        pytest_rows = [row for row in rows if row["benchmark_id"] == "MB-MACRO-PYTEST"]
        self.assertEqual([row["status"] for row in pytest_rows], ["ok", "ok"])

    def test_sequential_timing_covers_only_the_write_and_read(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stderr)
        rows = [json.loads(line) for line in result.stdout.splitlines()]
        for row in rows:
            if row["benchmark_id"] == "MB-SEQ-IO":
                self.assertEqual(row["elapsed_ns"], row["write_ns"] + row["read_ns"])
