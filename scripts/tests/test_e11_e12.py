"""Unit tests for Issue #22 E11 (unified binary provenance) and E12 (paired cache stats)."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import calc_stats  # noqa: E402
import eval_lib  # noqa: E402

EVAL_ALL_SH = SCRIPTS_DIR / "eval_all.sh"


def _make_exec(path: Path, body: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    path.chmod(0o755)
    return path


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    for args in (
        ("init", "-q", "-b", "main"),
        ("config", "user.name", "Test"),
        ("config", "user.email", "test@epochfs.local"),
        ("config", "commit.gpgsign", "false"),
    ):
        subprocess.run(["git", "-C", str(repo), *args], check=True)
    (repo / "README.md").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)


class TestE11BinaryProvenance(unittest.TestCase):
    def test_get_epochfs_bin_honors_env_and_validates_companion_mcp(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            custom_dir = root / "custom"
            custom_bin = _make_exec(custom_dir / "epochfs", b"#!/bin/sh\nexit 0\n")
            custom_mcp = _make_exec(custom_dir / "epochfs-mcp", b"#!/bin/sh\nexit 0\n")
            symlink_bin = root / "link_epochfs"
            symlink_bin.symlink_to(custom_bin)

            with (
                mock.patch.dict(os.environ, {"EPOCHFS_BIN": str(symlink_bin)}, clear=False),
                mock.patch.object(
                    eval_lib,
                    "_cargo_build_release",
                    side_effect=AssertionError("must not invoke cargo build when EPOCHFS_BIN is set"),
                ),
            ):
                os.environ.pop("EPOCHFS_MCP_BIN", None)
                got_bin, got_mcp = eval_lib.find_release_binaries(build_if_missing=True)
                self.assertEqual(got_bin, custom_bin.resolve())
                self.assertEqual(got_mcp, custom_mcp.resolve())
                self.assertEqual(
                    eval_lib.get_epochfs_bin(build_if_missing=False),
                    custom_bin.resolve(),
                )
                self.assertEqual(
                    eval_lib.get_mcp_bin(build_if_missing=False),
                    custom_mcp.resolve(),
                )

    def test_get_epochfs_bin_rejects_missing_nonexec_or_empty_env_without_fallback(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            missing = root / "does_not_exist"
            non_exec = root / "epochfs"
            non_exec.write_bytes(b"#!/bin/sh\nexit 0\n")
            non_exec.chmod(stat.S_IRUSR | stat.S_IWUSR)

            with (
                mock.patch.dict(os.environ, {"EPOCHFS_BIN": str(missing)}, clear=False),
                mock.patch.object(
                    eval_lib,
                    "_cargo_build_release",
                    side_effect=AssertionError("must not invoke cargo build when EPOCHFS_BIN is set"),
                ),
            ):
                with self.assertRaises((FileNotFoundError, ValueError)):
                    eval_lib.get_epochfs_bin(build_if_missing=True)

            with (
                mock.patch.dict(os.environ, {"EPOCHFS_BIN": str(non_exec)}, clear=False),
                mock.patch.object(
                    eval_lib,
                    "_cargo_build_release",
                    side_effect=AssertionError("must not invoke cargo build when EPOCHFS_BIN is set"),
                ),
            ):
                with self.assertRaises((PermissionError, ValueError)):
                    eval_lib.get_epochfs_bin(build_if_missing=True)

            with (
                mock.patch.dict(os.environ, {"EPOCHFS_BIN": "   "}, clear=False),
                mock.patch.object(
                    eval_lib,
                    "_cargo_build_release",
                    side_effect=AssertionError("must not invoke cargo build when EPOCHFS_BIN is set"),
                ),
            ):
                with self.assertRaises(ValueError):
                    eval_lib.get_epochfs_bin(build_if_missing=True)

    def test_get_epochfs_bin_errors_when_companion_mcp_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            solo_bin = _make_exec(root / "solo" / "epochfs", b"#!/bin/sh\nexit 0\n")
            with (
                mock.patch.dict(os.environ, {"EPOCHFS_BIN": str(solo_bin)}, clear=False),
                mock.patch.object(
                    eval_lib,
                    "_cargo_build_release",
                    side_effect=AssertionError("must not invoke cargo build when EPOCHFS_BIN is set"),
                ),
            ):
                os.environ.pop("EPOCHFS_MCP_BIN", None)
                with self.assertRaises(FileNotFoundError) as ctx:
                    eval_lib.find_release_binaries(build_if_missing=True)
                self.assertIn("epochfs-mcp", str(ctx.exception))

    def test_eval_all_passes_epochfs_bin_to_every_stage_and_rejects_bad_env(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            custom_dir = root / "custom"
            custom_bin = _make_exec(custom_dir / "epochfs", b"#!/bin/sh\nexit 0\n")
            _make_exec(custom_dir / "epochfs-mcp", b"#!/bin/sh\nexit 0\n")

            stub_dir = root / "stubs"
            log_path = root / "python_calls.jsonl"
            _make_exec(
                stub_dir / "python3",
                (
                    "#!/usr/bin/env bash\n"
                    f"echo \"$*\" >> {json.dumps(str(log_path))}\n"
                    "exit 0\n"
                ).encode("utf-8"),
            )
            cargo_log = root / "cargo_calls.log"
            _make_exec(
                stub_dir / "cargo",
                (
                    "#!/usr/bin/env bash\n"
                    f"echo \"$*\" >> {json.dumps(str(cargo_log))}\n"
                    "exit 99\n"
                ).encode("utf-8"),
            )

            env = os.environ.copy()
            env["PATH"] = f"{stub_dir}:{env['PATH']}"
            env["EPOCHFS_BIN"] = str(custom_bin)
            env.pop("EPOCHFS_MCP_BIN", None)

            try:
                proc = subprocess.run(
                    [
                        "bash",
                        str(EVAL_ALL_SH),
                        "--run-id",
                        "test_e11_stub_check",
                        "--quick",
                        "--only",
                        "e2,e3,e6,metadata_cache,shadow_git",
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                self.assertEqual(
                    proc.returncode, 0, f"stderr={proc.stderr}\nstdout={proc.stdout}"
                )

                calls = log_path.read_text(encoding="utf-8").splitlines()
                expected_bin = str(custom_bin.resolve())
                for stage_script in (
                    "bench_attribution.py",
                    "bench_perf_storage.py",
                    "bench_scaling.py",
                    "bench_metadata_cache.py",
                    "bench_shadow_git_inotify.py",
                ):
                    matching = [line for line in calls if stage_script in line]
                    self.assertEqual(
                        len(matching), 1, f"missing {stage_script} in {calls}"
                    )
                    self.assertIn(
                        expected_bin,
                        matching[0],
                        f"{stage_script} missing binary: {matching[0]}",
                    )
                    self.assertTrue(
                        "--epochfs-bin" in matching[0] or "--bin" in matching[0],
                        f"{stage_script} did not pass explicit bin flag: {matching[0]}",
                    )

                # Missing EPOCHFS_BIN must fail immediately without falling back to build/default.
                bad_env = os.environ.copy()
                bad_env["PATH"] = f"{stub_dir}:{bad_env['PATH']}"
                bad_env["EPOCHFS_BIN"] = str(root / "nonexistent_epochfs")
                bad_proc = subprocess.run(
                    [
                        "bash",
                        str(EVAL_ALL_SH),
                        "--run-id",
                        "test_e11_bad_env",
                        "--only",
                        "e2",
                    ],
                    env=bad_env,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertNotEqual(bad_proc.returncode, 0)
                self.assertFalse(
                    cargo_log.exists(),
                    f"eval_all.sh must NOT invoke cargo build on bad EPOCHFS_BIN: {cargo_log.read_text() if cargo_log.exists() else ''}",
                )
            finally:
                for cleanup_dir in (
                    Path.home() / ".cache" / "epochfs-eval" / "test_e11_stub_check",
                    Path.home() / ".cache" / "epochfs-eval" / "test_e11_bad_env",
                    eval_lib.REPO_ROOT / "eval" / "raw_results" / "test_e11_stub_check",
                    eval_lib.REPO_ROOT / "eval" / "raw_results" / "test_e11_bad_env",
                ):
                    if cleanup_dir.exists():
                        for p in sorted(cleanup_dir.rglob("*"), reverse=True):
                            if p.is_file() or p.is_symlink():
                                p.unlink()
                            else:
                                p.rmdir()
                        cleanup_dir.rmdir()

    def test_calc_stats_blocks_summary_on_cross_stage_sha256_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            _init_git_repo(repo)
            bin_v1 = _make_exec(root / "v1" / "epochfs", b"#!/bin/sh\necho v1\n")
            _make_exec(root / "v1" / "epochfs-mcp", b"#!/bin/sh\necho mcp-v1\n")
            bin_v2 = _make_exec(root / "v2" / "epochfs", b"#!/bin/sh\necho v2\n")
            _make_exec(root / "v2" / "epochfs-mcp", b"#!/bin/sh\necho mcp-v2\n")

            run_dir = repo / "eval" / "raw_results" / "run_mix"
            eval_lib.write_env_manifest(
                run_dir, bin_path=bin_v1, repo_root=repo, stage="e2"
            )
            eval_lib.write_env_manifest(
                run_dir, bin_path=bin_v2, repo_root=repo, stage="e3_e4"
            )
            manifest = json.loads((run_dir / "env_manifest.json").read_text(encoding="utf-8"))
            self.assertIs(manifest["provenance_consistent"], False)
            self.assertEqual(manifest["stage_snapshots"][0]["stage"], "e2")
            self.assertEqual(manifest["stage_snapshots"][0]["epochfs_sha256"], _sha256(bin_v1))
            self.assertEqual(manifest["stage_snapshots"][1]["stage"], "e3_e4")
            self.assertEqual(manifest["stage_snapshots"][1]["epochfs_sha256"], _sha256(bin_v2))

            with self.assertRaises(ValueError) as ctx:
                calc_stats.write_reports(run_dir, root / "report")
            self.assertIn("SHA256", str(ctx.exception))


class TestE12PairedMetadataCacheStats(unittest.TestCase):
    def test_issue22_counterexample_incomplete_suppresses_misleading_speedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "raw"
            in_dir.mkdir()
            payload = {
                "files": 2000,
                "runs": 5,
                "planned_rounds": 5,
                "cells": {
                    "ttl0": {
                        "rows": [
                            {"round_idx": 1, "iteration": 1, "warmup": False, "git_ms": 100.0, "stat_ms": 20.0},
                        ]
                    },
                    "ttl1000": {
                        "rows": [
                            {"round_idx": 1, "iteration": 1, "warmup": False, "git_ms": 50.0, "stat_ms": 10.0},
                            {"round_idx": 2, "iteration": 2, "warmup": False, "git_ms": 350.0, "stat_ms": 70.0},
                        ]
                    },
                },
            }
            (in_dir / "metadata_cache.json").write_text(json.dumps(payload), encoding="utf-8")

            summary = calc_stats.build_summary(in_dir)
            mc = summary["metadata_cache"]
            self.assertEqual(mc["planned_rounds"], 5)
            self.assertEqual(mc["completed_rounds"]["ttl0"], 1)
            self.assertEqual(mc["completed_rounds"]["ttl1000"], 2)
            self.assertEqual(mc["paired_rounds"], [1])
            self.assertEqual(mc["paired_round_count"], 1)
            self.assertEqual(mc["completion_status"], "INCOMPLETE")
            self.assertIs(mc["headline_allowed"], False)

            cmp_git = mc["comparisons"]["git_ms"]
            self.assertEqual(cmp_git["paired_rounds"], [1])
            self.assertIsNone(cmp_git["speedup_mean"])
            self.assertIsNone(cmp_git["speedup_median"])
            self.assertAlmostEqual(cmp_git["paired_only_speedup_mean"], 2.0, places=9)

            md = calc_stats.render_markdown(summary)
            self.assertIn("INCOMPLETE", md)
            self.assertNotIn("Measured Runs: `5`", md)
            self.assertNotIn("0.50x", md)

    def test_duplicate_round_idx_is_resolved_deterministically_and_flagged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "raw"
            in_dir.mkdir()
            payload = {
                "files": 100,
                "planned_rounds": 2,
                "cells": {
                    "ttl0": {
                        "rows": [
                            {"round_idx": 1, "warmup": False, "git_ms": 999.0, "stat_ms": 99.0},
                            {"round_idx": 1, "warmup": False, "git_ms": 200.0, "stat_ms": 40.0},
                            {"round_idx": 2, "warmup": False, "git_ms": 220.0, "stat_ms": 44.0},
                        ]
                    },
                    "ttl1000": {
                        "rows": [
                            {"round_idx": 1, "warmup": False, "git_ms": 100.0, "stat_ms": 20.0},
                            {"round_idx": 2, "warmup": False, "git_ms": 110.0, "stat_ms": 22.0},
                        ]
                    },
                },
            }
            (in_dir / "metadata_cache.json").write_text(json.dumps(payload), encoding="utf-8")

            mc = calc_stats.analyze_metadata_cache(in_dir / "metadata_cache.json")
            self.assertEqual(mc["completion_status"], "COMPLETE")
            self.assertIs(mc["headline_allowed"], True)
            self.assertEqual(mc["duplicate_rounds"]["ttl0"], [1])
            self.assertEqual(mc["paired_rounds"], [1, 2])
            self.assertAlmostEqual(mc["comparisons"]["git_ms"]["ttl0_mean"], 210.0, places=9)
            self.assertAlmostEqual(mc["comparisons"]["git_ms"]["speedup_mean"], 2.0, places=9)

    def test_partial_two_paired_rounds_of_five_marks_incomplete_and_pairs_intersection(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            in_dir = root / "raw"
            in_dir.mkdir()
            payload = {
                "files": 500,
                "planned_rounds": 5,
                "cells": {
                    "ttl0": {
                        "rows": [
                            {"round_idx": 1, "warmup": False, "git_ms": 200.0, "stat_ms": 50.0},
                            {"round_idx": 2, "warmup": False, "git_ms": 300.0, "stat_ms": 75.0},
                        ]
                    },
                    "ttl1000": {
                        "rows": [
                            {"round_idx": 1, "warmup": False, "git_ms": 50.0, "stat_ms": 10.0},
                            {"round_idx": 2, "warmup": False, "git_ms": 75.0, "stat_ms": 15.0},
                            {"round_idx": 3, "warmup": False, "git_ms": 9999.0, "stat_ms": 9999.0},
                        ]
                    },
                },
            }
            (in_dir / "metadata_cache.json").write_text(json.dumps(payload), encoding="utf-8")

            mc = calc_stats.analyze_metadata_cache(in_dir / "metadata_cache.json")
            self.assertEqual(mc["completion_status"], "INCOMPLETE")
            self.assertIs(mc["headline_allowed"], False)
            self.assertEqual(mc["paired_rounds"], [1, 2])
            self.assertIsNone(mc["comparisons"]["git_ms"]["speedup_mean"])
            self.assertAlmostEqual(
                mc["comparisons"]["git_ms"]["paired_only_speedup_mean"], 4.0, places=9
            )

    def test_bench_metadata_cache_source_records_round_idx_and_planned_rounds(self) -> None:
        src = (SCRIPTS_DIR / "bench_metadata_cache.py").read_text(encoding="utf-8")
        self.assertIn("planned_rounds", src)
        self.assertIn("round_idx", src)
        self.assertIn("epochfs_sha256", src)
        self.assertIn("--epochfs-bin", src)


if __name__ == "__main__":
    unittest.main()
