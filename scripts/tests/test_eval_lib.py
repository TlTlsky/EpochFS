"""Unit tests for scripts/eval_lib.py (real git init repos, no git mocking)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_lib  # noqa: E402


def _git(cwd: Path, *args: str) -> None:
    env_args = [
        "git",
        "-C",
        str(cwd),
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@epochfs.local",
        "-c",
        "commit.gpgsign=false",
        *args,
    ]
    subprocess.run(
        env_args,
        check=True,
        capture_output=True,
        text=True,
    )


def _init_seeded_repo(repo: Path) -> Path:
    _git(repo, "init", "-q", "-b", "main")
    (repo / "src").mkdir(parents=True, exist_ok=True)
    (repo / "src" / "lib.rs").write_text("pub fn v() -> u32 { 1 }\n", encoding="utf-8")
    (repo / "README.md").write_text("# EpochFS Test Repo\n", encoding="utf-8")
    (repo / "doc with space.md").write_text("base\n", encoding="utf-8")
    dummy_bin = repo / "bin" / "epochfs"
    dummy_bin.parent.mkdir(parents=True, exist_ok=True)
    dummy_bin.write_bytes(b"#!/bin/sh\nexit 0\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "initial seed")
    return dummy_bin


class TestEvalLibGitDirtyAndExt4(unittest.TestCase):
    def test_1_clean_repository_reports_not_dirty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)

            manifest = eval_lib.collect_env_manifest(
                bin_path=dummy_bin,
                repo_root=repo,
            )
            self.assertIs(manifest["git_dirty"], False)
            self.assertEqual(manifest["git_dirty_paths"], [])
            self.assertNotIn("git_status_error", manifest)

    def test_2_only_current_run_dir_untracked_outputs_reports_not_dirty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)

            run_dir = repo / "eval" / "raw_results" / "run_curr"
            (run_dir / "nested dir").mkdir(parents=True)
            (run_dir / "perf_raw.csv").write_text("col1,col2\n1,2\n", encoding="utf-8")
            (run_dir / "nested dir" / "file with spaces.json").write_text(
                "{}\n", encoding="utf-8"
            )

            out_path = eval_lib.write_env_manifest(
                run_dir=run_dir,
                bin_path=dummy_bin,
                repo_root=repo,
            )
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertIs(saved["git_dirty"], False)
            self.assertEqual(saved["git_dirty_paths"], [])

    def test_3_current_run_dir_plus_modified_tracked_file_reports_dirty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)

            run_dir = repo / "eval" / "raw_results" / "run_curr"
            run_dir.mkdir(parents=True)
            (run_dir / "raw.jsonl").write_text("{}\n", encoding="utf-8")

            # Modify a tracked file outside run_dir
            (repo / "src" / "lib.rs").write_text(
                "pub fn v() -> u32 { 2 }\n", encoding="utf-8"
            )

            out_path = eval_lib.write_env_manifest(
                run_dir=run_dir,
                bin_path=dummy_bin,
                repo_root=repo,
            )
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertIs(saved["git_dirty"], True)
            self.assertEqual(saved["git_dirty_paths"], ["src/lib.rs"])

    def test_4_current_run_dir_plus_sibling_or_root_untracked_file_reports_dirty(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)

            run_dir = repo / "eval" / "raw_results" / "run_curr"
            run_dir.mkdir(parents=True)
            (run_dir / "bench.csv").write_text("a,b\n", encoding="utf-8")

            # Sibling directory under same parent eval/raw_results/ + prefix lookalike + root untracked
            other_dir = repo / "eval" / "raw_results" / "other_run"
            other_dir.mkdir(parents=True)
            (other_dir / "x.txt").write_text("untracked sibling\n", encoding="utf-8")

            prefix_collision = repo / "eval" / "raw_results" / "run_curr_extra"
            prefix_collision.mkdir(parents=True)
            (prefix_collision / "y.txt").write_text("prefix lookalike\n", encoding="utf-8")

            (repo / "untracked root.txt").write_text("root dirty\n", encoding="utf-8")

            out_path = eval_lib.write_env_manifest(
                run_dir=run_dir,
                bin_path=dummy_bin,
                repo_root=repo,
            )
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertIs(saved["git_dirty"], True)
            self.assertEqual(
                saved["git_dirty_paths"],
                [
                    "eval/raw_results/other_run/x.txt",
                    "eval/raw_results/run_curr_extra/y.txt",
                    "untracked root.txt",
                ],
            )

    def test_staged_rename_and_non_git_failure_not_silently_clean(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)

            run_dir = repo / "eval" / "raw_results" / "run_curr"
            run_dir.mkdir(parents=True)

            # Staged rename of a file with spaces into run_dir must STILL report source path as dirty!
            _git(
                repo,
                "mv",
                "doc with space.md",
                "eval/raw_results/run_curr/moved doc.md",
            )
            manifest = eval_lib.collect_env_manifest(
                bin_path=dummy_bin,
                run_dir=run_dir,
                repo_root=repo,
            )
            self.assertIs(manifest["git_dirty"], True)
            self.assertEqual(manifest["git_dirty_paths"], ["doc with space.md"])

            # Non-git directory failure must set git_dirty=True and record git_status_error
            non_git = Path(tmp) / "not_a_git_repo"
            non_git.mkdir()
            failed_manifest = eval_lib.collect_env_manifest(
                bin_path=dummy_bin,
                repo_root=non_git,
            )
            self.assertIs(failed_manifest["git_dirty"], True)
            self.assertEqual(failed_manifest["git_dirty_paths"], [])
            self.assertIn("git_status_error", failed_manifest)
            self.assertTrue(failed_manifest["git_status_error"].startswith("error(rc="))

    def test_5_check_ext4_rejects_mnt_c_and_accepts_native_ext4(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fs_type = eval_lib.check_ext4(Path(tmp))
            self.assertIn(fs_type, {"ext2/ext3", "ext4"})

        # Even if /mnt/c does or doesn't exist, /mnt/c/... must be rejected; test live /mnt/c if present.
        if Path("/mnt/c").exists():
            with self.assertRaises(RuntimeError):
                eval_lib.check_ext4(Path("/mnt/c"))
            with self.assertRaises(RuntimeError):
                eval_lib.check_ext4(Path("/mnt/c/epochfs_nonexistent_probe_dir"))
        else:
            with self.assertRaises(RuntimeError):
                eval_lib.check_ext4(Path("/mnt/c/epochfs_nonexistent_probe_dir"))

    def test_6_write_env_manifest_multistage_provenance_and_drift(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "repo"
            repo.mkdir()
            dummy_bin = _init_seeded_repo(repo)
            run_dir = repo / "eval" / "raw_results" / "run_multi"
            ws1 = root / "ws_e2"
            ws2 = root / "ws_e3"
            ws3 = root / "ws_e6"
            for d in (ws1, ws2, ws3):
                d.mkdir()

            # Stage 1 (e.g. bench_attribution)
            p1 = eval_lib.write_env_manifest(
                run_dir=run_dir,
                workspace_dirs=[ws1],
                bin_path=dummy_bin,
                repo_root=repo,
            )
            m1 = json.loads(p1.read_text(encoding="utf-8"))
            self.assertIs(m1["provenance_consistent"], True)
            self.assertEqual(len(m1["stage_snapshots"]), 1)
            self.assertIn(str(ws1.resolve()), m1["fs_types"])
            self.assertIs(m1["git_dirty"], False)

            # Stage 2 (e.g. bench_perf_storage) with same commit & same binary sha
            p2 = eval_lib.write_env_manifest(
                run_dir=run_dir,
                workspace_dirs=[ws2],
                bin_path=dummy_bin,
                repo_root=repo,
            )
            m2 = json.loads(p2.read_text(encoding="utf-8"))
            self.assertIs(m2["provenance_consistent"], True)
            self.assertEqual(len(m2["stage_snapshots"]), 2)
            # Both ws1 and ws2 preserved in merged fs_types!
            self.assertIn(str(ws1.resolve()), m2["fs_types"])
            self.assertIn(str(ws2.resolve()), m2["fs_types"])
            self.assertIs(m2["git_dirty"], False)

            # Stage 3 after a new commit -> provenance_consistent must flip to False!
            (repo / "README.md").write_text("# Updated Commit\n", encoding="utf-8")
            _git(repo, "add", "README.md")
            _git(repo, "commit", "-qm", "second commit mid-run")
            p3 = eval_lib.write_env_manifest(
                run_dir=run_dir,
                workspace_dirs=[ws3],
                bin_path=dummy_bin,
                repo_root=repo,
            )
            m3 = json.loads(p3.read_text(encoding="utf-8"))
            self.assertIs(m3["provenance_consistent"], False)
            self.assertEqual(len(m3["stage_snapshots"]), 3)
            self.assertIn(str(ws1.resolve()), m3["fs_types"])
            self.assertIn(str(ws2.resolve()), m3["fs_types"])
            self.assertIn(str(ws3.resolve()), m3["fs_types"])

    def test_7_spawn_mount_log_redirection_no_pipe_stall_and_early_exit_diag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lower = root / "lower"
            mnt = root / "mnt"
            ready = root / "mount.ready"
            lower.mkdir()
            mnt.mkdir()

            # Fake mount binary that writes >128 KiB to stdout & stderr (exceeding 64 KiB pipe buffer)
            # before exiting non-zero; verifies zero pipe deadlock and diagnostic log capture!
            fake_bin = root / "fake_epochfs"
            fake_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "sys.stdout.write('OUT-' + ('x' * 140000) + '\\n')\n"
                "sys.stdout.flush()\n"
                "sys.stderr.write('ERR-EARLY-EXIT-MARKER-' + ('y' * 140000) + '\\n')\n"
                "sys.stderr.flush()\n"
                "sys.exit(17)\n",
                encoding="utf-8",
            )
            fake_bin.chmod(0o755)

            with self.assertRaises(RuntimeError) as ctx:
                eval_lib.spawn_mount(
                    mnt,
                    lower=lower,
                    ready_file=ready,
                    auto_init=False,
                    bin_path=fake_bin,
                    timeout_s=5.0,
                )
            msg = str(ctx.exception)
            self.assertIn("rc=17", msg)
            self.assertIn("ERR-EARLY-EXIT-MARKER-", msg)
            self.assertTrue((root / ".mnt.stdout.log").is_file())
            self.assertTrue((root / ".mnt.stderr.log").is_file())


if __name__ == "__main__":
    unittest.main()
