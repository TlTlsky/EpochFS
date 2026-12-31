"""E11: one evaluation run must benchmark exactly the binary it was asked for."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_lib  # noqa: E402

# Stands in for every bench script. It resolves the binary like the real ones do:
# `--bin` when given, else eval_lib's default. It then records what it would measure.
FAKE_BENCH = """
import argparse, json, pathlib, sys
import eval_lib
parser = argparse.ArgumentParser()
parser.add_argument("--bin", "--epochfs-bin")
args, _ = parser.parse_known_args()
binary = pathlib.Path(args.bin) if args.bin else eval_lib.get_epochfs_bin()
eval_lib.append_jsonl(eval_lib.REPO_ROOT / "measured.jsonl",
                      {"bench": pathlib.Path(__file__).stem, "content": binary.read_text()})
"""
BENCHES = (
    "bench_attribution",
    "bench_perf_storage",
    "bench_scaling",
    "bench_metadata_cache",
    "bench_shadow_git_inotify",
)


def _executable(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    path.chmod(0o755)
    return path


class EvalAllBinaryTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.repo = self.root / "repo"
        scripts = self.repo / "scripts"
        scripts.mkdir(parents=True)
        for name in ("eval_all.sh", "mount_paths.sh", "eval_lib.py", "calc_stats.py"):
            shutil.copy2(SCRIPTS_DIR / name, scripts / name)
        for name in BENCHES:
            (scripts / f"{name}.py").write_text(FAKE_BENCH, encoding="utf-8")
        self.default = _executable(self.repo / "target/release/epochfs", "#!/bin/sh\n# new\n")
        _executable(self.repo / "target/release/epochfs-mcp", "#!/bin/sh\n# new mcp\n")
        self.old = _executable(self.root / "old build/epochfs", "#!/bin/sh\n# old\n")
        # cargo must not run for a custom binary; record it if it does.
        _executable(self.root / "path/cargo", f"#!/bin/sh\ntouch '{self.root}/cargo-ran'\n")

    def run_eval(self, *args: str, binary: str | None = None, cwd: Path | None = None):
        env = dict(os.environ, HOME=str(self.root), PATH=f"{self.root}/path:{os.environ['PATH']}")
        env.pop("EPOCHFS_BIN", None)
        env.pop("EPOCHFS_MCP_BIN", None)
        if binary is not None:
            env["EPOCHFS_BIN"] = binary
        return subprocess.run(
            ["bash", str(self.repo / "scripts/eval_all.sh"), "--quick", "--run-id", "t", *args],
            cwd=cwd or self.repo, env=env, capture_output=True, text=True, timeout=60,
        )

    def measured(self) -> dict[str, str]:
        path = self.repo / "measured.jsonl"
        if not path.exists():
            return {}
        return {r["bench"]: r["content"] for r in eval_lib.read_jsonl(path)}

    def test_every_stage_measures_the_requested_old_binary(self) -> None:
        proc = self.run_eval(binary=str(self.old))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(self.measured(), {name: self.old.read_text() for name in BENCHES})
        self.assertFalse((self.root / "cargo-ran").exists())

        summary = json.loads((self.repo / "eval/reports/t/summary.json").read_text("utf-8"))
        self.assertIs(summary["stage_binaries"]["consistent"], True)
        sha = hashlib.sha256(self.old.read_bytes()).hexdigest()
        self.assertEqual(
            summary["stage_binaries"]["stages"],
            {
                stage: {"stage": stage, "path": str(self.old), "sha256": sha}
                for stage in ("e2", "e3", "e6", "metadata_cache", "shadow_git")
            },
        )

    def test_default_run_builds_and_measures_target_release(self) -> None:
        proc = self.run_eval()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(self.measured(), {name: self.default.read_text() for name in BENCHES})
        self.assertTrue((self.root / "cargo-ran").exists())

    def test_relative_binary_is_relative_to_the_caller(self) -> None:
        proc = self.run_eval("--only", "e2,e3", binary="epochfs", cwd=self.old.parent)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(set(self.measured().values()), {self.old.read_text()})

    def test_missing_binary_stops_instead_of_measuring_another(self) -> None:
        proc = self.run_eval(binary=str(self.root / "missing/epochfs"))
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertIn("EPOCHFS_BIN is not an executable file", proc.stderr)
        self.assertEqual(self.measured(), {})
        self.assertFalse((self.root / "cargo-ran").exists())

    def test_binary_replaced_during_a_stage_aborts_the_run(self) -> None:
        with open(self.repo / "scripts/bench_attribution.py", "a", encoding="utf-8") as fh:
            fh.write('binary.write_text("#!/bin/sh\\n# rebuilt\\n")\n')
        proc = self.run_eval(binary=str(self.old))
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertIn("changed during the run", proc.stderr)
        self.assertEqual(set(self.measured()), {"bench_attribution"})

    def test_mcp_replaced_during_stage_is_detected(self) -> None:
        _executable(self.old.parent / "epochfs-mcp", "old mcp")
        with (self.repo / "scripts/bench_attribution.py").open("a", encoding="utf-8") as fh:
            fh.write('binary.with_name("epochfs-mcp").write_text("changed")\n')
        proc = self.run_eval(binary=str(self.old))
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("changed during the run", proc.stderr)
        self.assertEqual(set(self.measured()), {"bench_attribution"})

    def test_rerun_archives_only_prior_binary_records(self) -> None:
        old_run = self.run_eval("--only", "e3", binary=str(self.old))
        self.assertEqual(old_run.returncode, 0, old_run.stderr)
        run = self.repo / "eval/raw_results/t"
        ledger = run / "stage_binaries.jsonl"
        previous = ledger.read_bytes()
        # Stand in for the archive made by bench_perf_storage at stage startup.
        with (self.repo / "scripts/bench_perf_storage.py").open("a", encoding="utf-8") as fh:
            fh.write('ledger = eval_lib.REPO_ROOT / "eval/raw_results/t/stage_binaries.jsonl"\n'
                     'ledger.with_name("prior.jsonl").write_bytes(ledger.read_bytes())\n')
        rerun = self.run_eval("--only", "e3")
        self.assertEqual(rerun.returncode, 0, rerun.stderr)
        self.assertEqual((run / "prior.jsonl").read_bytes(), previous)
        self.assertEqual(eval_lib.read_jsonl(ledger)[-1]["path"], str(self.default))

    def test_report_blocks_when_stages_of_one_run_used_different_binaries(self) -> None:
        self.assertEqual(self.run_eval("--only", "e2").returncode, 0)
        proc = self.run_eval("--only", "e3,stats", binary=str(self.old))
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("SHA256", proc.stderr)
        report = self.repo / "eval/reports/t"
        self.assertFalse((report / "summary.json").exists())

        # Re-running the odd stage with the same binary now permits a report.
        self.assertEqual(self.run_eval("--only", "e2,stats", binary=str(self.old)).returncode, 0)
        self.assertNotIn("different epochfs binaries", (report / "summary.md").read_text("utf-8"))


class EvalLibBinaryTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.default = _executable(self.root / "repo/target/release/epochfs", "new")
        self.default_mcp = _executable(self.root / "repo/target/release/epochfs-mcp", "new mcp")
        self.old = _executable(self.root / "old/epochfs", "old")
        patcher = patch.object(eval_lib, "REPO_ROOT", self.root / "repo")
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_override_selects_binary_and_never_pairs_it_with_another_mcp(self) -> None:
        with patch.dict(os.environ, {"EPOCHFS_BIN": str(self.old)}):
            self.assertEqual(eval_lib.get_epochfs_bin(), self.old)
            with self.assertRaises(FileNotFoundError):
                eval_lib.get_mcp_bin()
            old_mcp = _executable(self.old.parent / "epochfs-mcp", "old mcp")
            self.assertEqual(eval_lib.find_release_binaries(), (self.old, old_mcp))

    def test_unusable_override_raises_without_building(self) -> None:
        with (patch.dict(os.environ, {"EPOCHFS_BIN": str(self.root / "gone")}),
              patch.object(eval_lib, "_cargo_build_release", side_effect=AssertionError)):
            with self.assertRaises(FileNotFoundError):
                eval_lib.get_epochfs_bin()

    def test_empty_or_unset_override_uses_target_release(self) -> None:
        with patch.dict(os.environ, {"EPOCHFS_BIN": ""}):
            self.assertEqual(
                eval_lib.find_release_binaries(), (self.default, self.default_mcp)
            )

    def test_manifest_does_not_report_an_unrelated_mcp_server(self) -> None:
        with patch.object(eval_lib, "check_ext4", return_value="ext4"):
            manifest = eval_lib.collect_env_manifest(bin_path=self.old)
        self.assertEqual(manifest["epochfs_bin"], str(self.old))
        self.assertEqual(manifest["epochfs_mcp_bin"], "")
        self.assertEqual(manifest["epochfs_mcp_sha256"], "")


if __name__ == "__main__":
    unittest.main()
