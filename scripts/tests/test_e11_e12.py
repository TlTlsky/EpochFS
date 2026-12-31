"""Standalone benchmark provenance (E11) and planned cache rounds (E12)."""

from __future__ import annotations

from contextlib import nullcontext
import json
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(SCRIPTS))
import bench_attribution  # noqa: E402
import bench_perf_storage  # noqa: E402
import bench_scaling  # noqa: E402
import calc_stats  # noqa: E402
import eval_lib  # noqa: E402


class BenchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("EPOCHFS_MCP_BIN", None)

    def executable(self, name, payload):
        path = self.root / name
        path.write_bytes(payload)
        path.chmod(0o755)
        return path

    def test_explicit_binary_overrides_environment_without_build(self):
        cli = self.executable("custom cli", b"v1")
        os.environ["EPOCHFS_BIN"] = str(self.root / "missing")
        with patch.object(eval_lib, "_cargo_build_release", side_effect=AssertionError):
            self.assertEqual(eval_lib.resolve_epochfs_bin(cli), cli)
            with self.assertRaises(FileNotFoundError):
                eval_lib.resolve_epochfs_bin()
            os.environ["EPOCHFS_BIN"] = str(cli)
            with self.assertRaises(FileNotFoundError):
                eval_lib.resolve_epochfs_bin(self.root / "bad")
            with self.assertRaises(FileNotFoundError):
                eval_lib.get_mcp_bin()
            mcp = self.executable("external mcp", b"mcp")
            os.environ["EPOCHFS_MCP_BIN"] = str(mcp)
            self.assertEqual(eval_lib.get_mcp_bin(), mcp)
            os.environ["EPOCHFS_MCP_BIN"] = str(self.root / "missing")
            with self.assertRaises(FileNotFoundError):
                eval_lib.get_mcp_bin()

    def test_standalone_help_advertises_both_binary_flags(self):
        for name in ("attribution", "perf_storage", "scaling", "metadata_cache", "shadow_git_inotify"):
            result = subprocess.run([sys.executable, str(SCRIPTS / f"bench_{name}.py"), "--help"],
                                    text=True, capture_output=True, check=True)
            self.assertIn("--bin", result.stdout)
            self.assertIn("--epochfs-bin", result.stdout)

    def test_partial_rerun_cannot_relabel_prior_storage_samples(self):
        # A failed SQLite-only rerun must leave no old E4 rows under its new manifest.
        sample = self.root / "storage_metrics.csv"
        sample.write_text("older sample", encoding="utf-8")
        manifest = self.root / "env_manifest.json"
        previous = json.dumps({"git_commit": "old build"})
        manifest.write_text(previous, encoding="utf-8")
        scaling = self.root / "scaling_raw.csv"
        scaling.touch()

        def replace_manifest(*args, **kwargs):
            self.assertFalse(sample.exists())
            manifest.write_text("new build", encoding="utf-8")

        with (patch.object(eval_lib, "ensure_run_dir", return_value=self.root),
              patch.object(eval_lib, "ensure_scratch_dir", return_value=self.root / "scratch"),
              patch.object(eval_lib, "write_env_manifest", side_effect=replace_manifest),
              patch.object(eval_lib, "list_active_fuse_mounts", return_value=[]),
              patch.object(eval_lib, "is_mounted", return_value=False),
              patch.object(bench_perf_storage, "bench_sqlite", side_effect=RuntimeError("stopped")),
              self.assertRaisesRegex(RuntimeError, "stopped")):
            bench_perf_storage._run(bench_perf_storage.parse_args(
                ["--run-id", "partial", "--only", "SQLITE-4K"]))
        archive, = self.root.glob("previous-e3-e4-*")
        self.assertTrue(scaling.exists())
        self.assertEqual((archive / sample.name).read_text(encoding="utf-8"), "older sample")
        self.assertEqual((archive / manifest.name).read_text(encoding="utf-8"), previous)
        self.assertEqual(manifest.read_text(encoding="utf-8"), "new build")

    def test_archive_reports_prior_storage_after_e2_reran_with_a_different_build(self):
        # The runner starts E2 before archiving the previous E3/E4 data.
        manifest = self.root / "env_manifest.json"
        ledger = self.root / "stage_binaries.jsonl"
        old = {"stage": "e3_e4", "git_commit": "old", "epochfs_sha256": "A",
               "epochfs_mcp_sha256": "M"}
        new = {"stage": "e2", "git_commit": "new", "epochfs_sha256": "B",
               "epochfs_mcp_sha256": "N"}
        manifest.write_text(json.dumps({**new, "stage_snapshots": [old, new]}), encoding="utf-8")
        eval_lib.record_stage_binary(self.root, "e3", "/old", "A", "/mcp", "M")
        eval_lib.record_stage_binary(self.root, "e2", "/new", "B", "/mcp", "N")
        originals = {f.name: f.read_bytes() for f in (manifest, ledger)}
        (self.root / "perf_raw.csv").touch()
        bench_perf_storage._archive_previous_samples(self.root)
        archive, = self.root.glob("previous-e3-e4-*")
        report = calc_stats.build_summary(archive)
        self.assertEqual(report["env_manifest"]["data"]["git_commit"], "old")
        self.assertEqual(set(report["stage_binaries"]["stages"]), {"e3"})
        for name, content in originals.items():
            self.assertEqual((self.root / name).read_bytes(), content)
            self.assertEqual((archive / "full-run" / name).read_bytes(), content)

    def test_archive_keeps_storage_mismatches_and_unattributed_records(self):
        for idx, stage in enumerate(("e3_e4", None, "custom", "ledger")):
            with self.subTest(stage=stage):
                run = self.root / str(idx)
                run.mkdir()
                snaps = [{"stage": "e3_e4", "epochfs_sha256": "A"}]
                if stage == "ledger":
                    eval_lib.record_stage_binary(run, "e3", "/other", "B")
                    eval_lib.record_stage_binary(run, "e2", "/new", "C")
                else:
                    snaps.append({"stage": stage, "epochfs_sha256": "B"})
                snaps.append({"stage": "e2", "epochfs_sha256": "C"})
                (run / "env_manifest.json").write_text(
                    json.dumps({"stage_snapshots": snaps, "epochfs_sha256": "C"}), encoding="utf-8")
                (run / "perf_raw.csv").touch()
                bench_perf_storage._archive_previous_samples(run)
                archive, = run.glob("previous-e3-e4-*")
                with self.assertRaisesRegex(ValueError, "SHA256"):
                    calc_stats.build_summary(archive)

    def test_mcp_drift_between_named_stages_blocks_reports_until_rerun(self):
        cli = self.executable("epochfs", b"v1")
        mcp = self.executable("epochfs-mcp", b"a")
        with (patch.object(eval_lib, "CACHE_EVAL_ROOT", self.root),
              patch.object(eval_lib, "check_ext4", return_value="ext4"),
              patch.object(eval_lib, "_cmd_stdout", return_value="test"),
              patch.object(eval_lib, "collect_git_dirty_status", return_value=(False, [], None))):
            def snapshot(stage):
                path = eval_lib.write_env_manifest(self.root, bin_path=cli, stage=stage)
                return json.loads(path.read_text(encoding="utf-8"))

            first = snapshot("e2")
            self.assertEqual(first["stage_snapshots"][0]["epochfs_mcp_sha256"],
                             eval_lib._sha256_file(mcp))
            mcp.write_bytes(b"b")
            mixed = snapshot("e3_e4")
            self.assertFalse(mixed["provenance_consistent"])
            self.assertFalse(eval_lib.verify_env_manifest_binary_consistency(mixed)[0])
            out = self.root / "report"
            with self.assertRaisesRegex(ValueError, "epochfs-mcp.*SHA256"):
                calc_stats.write_reports(self.root, out)
            self.assertFalse((out / "summary.json").exists())
            self.assertTrue(snapshot("e2")["provenance_consistent"])
            calc_stats.write_reports(self.root, out)

            # On upgrade the only record of the old MCP may be at top level.
            old = first["stage_snapshots"][0]
            old.pop("stage")
            old.pop("epochfs_mcp_sha256")
            (self.root / "env_manifest.json").write_text(json.dumps(first), encoding="utf-8")
            self.assertFalse(snapshot("e6")["provenance_consistent"])

    def test_broken_manifest_cannot_be_overwritten_or_reported(self):
        path = self.root / "env_manifest.json"
        for invalid in ('{"git_commit":', "null", "[]", '{"stage_snapshots":[null]}',
                        '{"epochfs_sha256":[]}', '{"stage_snapshots":[{"stage":2}]}'):
            with self.subTest(invalid=invalid):
                path.write_text(invalid, encoding="utf-8")
                with (patch.object(eval_lib, "collect_env_manifest") as collect,
                      self.assertRaisesRegex(ValueError, "env_manifest.json")):
                    eval_lib.write_env_manifest(self.root, stage="e6")
                collect.assert_not_called()
                self.assertEqual(path.read_text(encoding="utf-8"), invalid)
                with self.assertRaises(ValueError):
                    calc_stats.build_summary(self.root)

    def test_invalid_manifest_stops_reruns_before_sample_cleanup(self):
        conflict = {"epochfs_sha256": "new", "stage_snapshots": [{"epochfs_sha256": "old"}]}
        for bench, sample in ((bench_attribution, "attribution_gt.jsonl"),
                              (bench_perf_storage, "perf_raw.csv"),
                              (bench_scaling, "scaling_raw.csv")):
            for i, invalid in enumerate(('{"truncated":', json.dumps(conflict))):
                with self.subTest(bench=bench.__name__, case=i):
                    run = self.root / f"{bench.__name__}-{i}"
                    run.mkdir()
                    (run / "env_manifest.json").write_text(invalid, encoding="utf-8")
                    (run / sample).write_bytes(b"original")
                    with (patch.object(eval_lib, "EVAL_RAW_ROOT", self.root),
                          patch.object(eval_lib, "isolated_epochfs_env", nullcontext),
                          patch.object(eval_lib, "ensure_scratch_dir", return_value=self.root),
                          patch.object(eval_lib, "resolve_epochfs_bin", return_value=self.root / "bin"),
                          patch.object(eval_lib, "collect_env_manifest") as collect,
                          self.assertRaisesRegex(ValueError, "env_manifest.json")):
                        bench.main(["--run-id", run.name, "--quick"])
                    collect.assert_not_called()
                    self.assertTrue((run / sample).is_file())
                    self.assertEqual((run / sample).read_bytes(), b"original")

    def test_standalone_rerun_preserves_old_samples_and_provenance(self):
        cli = self.executable("epochfs", b"new")
        for stage, bench, names in (
            ("e2", bench_attribution, ("attribution_gt.jsonl", "attribution_pred.jsonl", "readset_probes.jsonl")),
            ("e6", bench_scaling, ("scaling_raw.csv",)),
        ):
            with (self.subTest(stage=stage),
                  patch.object(eval_lib, "EVAL_RAW_ROOT", self.root),
                  patch.object(eval_lib, "CACHE_EVAL_ROOT", self.root / "cache"),
                  patch.object(eval_lib, "check_ext4", return_value="ext4"),
                  patch.object(eval_lib, "_cmd_stdout", return_value="test"),
                  patch.object(eval_lib, "collect_git_dirty_status", return_value=(False, [], None)),
                  patch.object(eval_lib, "list_active_fuse_mounts", return_value=[]),
                  patch.object(bench_attribution, "compile_static_patcher", return_value=cli)):
                run = self.root / stage
                run.mkdir()
                args = ["--run-id", stage, "--quick", "--runs", "1", "--bin", str(cli)]
                if stage == "e6":
                    args.extend(["--dimensions", "files"])
                old = {name: b"old sample\n" for name in names}
                old["env_manifest.json"] = json.dumps({"stage_snapshots": [
                    {"stage": stage, "epochfs_sha256": "old"}]}).encode()
                old["bench_params.json"] = b'{"unrelated": 1}'
                old["stage_binaries.jsonl"] = json.dumps(
                    {"stage": stage, "path": "old-cli", "sha256": "old"}).encode() + b"\n"
                for name, data in old.items():
                    (run / name).write_bytes(data)
                (run / "perf_raw.csv").touch()

                with (patch.dict(os.environ, {"EPOCHFS_MCP_BIN": str(self.root / "missing")}),
                      self.assertRaisesRegex(FileNotFoundError, "EPOCHFS_MCP_BIN")):
                    bench.main(args)
                with (patch.object(eval_lib, "write_bench_params", side_effect=OSError("disk full")),
                      self.assertRaisesRegex(OSError, "disk full")):
                    bench.main(args)
                self.assertEqual({p.name: p.read_bytes() for p in run.iterdir()},
                                 {**old, "perf_raw.csv": b""})

                def interrupted(*args, **kwargs):
                    for name in names:
                        self.assertFalse((run / name).exists())
                    (run / names[0]).write_bytes(b"new sample\n")
                    raise RuntimeError("interrupted")

                with (patch.object(bench_attribution, "run_isolated_views_scenario", interrupted),
                      patch.object(bench_scaling, "run_dimension_files", interrupted),
                      self.assertRaisesRegex(RuntimeError, "interrupted")):
                    bench.main(args)
                archive, = run.glob(f"previous-{stage}-*")
                for name, data in old.items():
                    self.assertEqual((archive / name).read_bytes(), data)
                self.assertTrue((run / "perf_raw.csv").is_file())
                self.assertEqual((run / names[0]).read_bytes(), b"new sample\n")
                self.assertEqual(json.loads((run / "bench_params.json").read_bytes())["unrelated"], 1)
                self.assertEqual(eval_lib.read_jsonl(run / "stage_binaries.jsonl"), [])
                self.assertEqual(eval_lib.read_env_manifest(run / "env_manifest.json")["epochfs_sha256"],
                                 eval_lib._sha256_file(cli))

    def test_missing_ledger_digest_blocks_both_reports(self):
        ledger = self.root / "stage_binaries.jsonl"
        ledger.write_text('{"stage":"e3","path":"cli"}\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "stage_binaries.jsonl"):
            calc_stats.write_reports(self.root, self.root)
        self.assertFalse((self.root / "summary.json").exists())
        self.assertFalse((self.root / "summary.md").exists())

    def test_empty_legacy_stage_digests_do_not_erase_top_level_fingerprints(self):
        cli = self.executable("epochfs", b"new")
        path = self.root / "env_manifest.json"
        with (patch.object(eval_lib, "CACHE_EVAL_ROOT", self.root),
              patch.object(eval_lib, "check_ext4", return_value="ext4"),
              patch.object(eval_lib, "_cmd_stdout", return_value="test"),
              patch.object(eval_lib, "collect_git_dirty_status", return_value=(False, [], None))):
            for key in ("epochfs_sha256", "epochfs_mcp_sha256"):
                with self.subTest(key=key):
                    self.executable("epochfs-mcp", b"new companion")
                    old = {key: "old", "stage_snapshots": [
                        {"stage": "e2", "git_commit": "test", key: ""}]}
                    path.write_text(json.dumps(old), encoding="utf-8")
                    eval_lib.write_env_manifest(self.root, bin_path=cli, stage="e6")
                    manifest = json.loads(path.read_text(encoding="utf-8"))
                    self.assertFalse(manifest["provenance_consistent"])
                    with self.assertRaisesRegex(ValueError, "SHA256"):
                        calc_stats.build_summary(self.root)

    def test_metadata_and_stage_ledger_are_checked_even_without_manifest(self):
        ledger = self.root / "stage_binaries.jsonl"
        ledger.write_text(json.dumps({"stage": "e2", "path": "cli", "sha256": "a",
                                      "epochfs_mcp_sha256": "b"}), encoding="utf-8")
        for cli, mcp in (("x", "b"), ("a", "x")):
            with self.subTest(cli=cli, mcp=mcp):
                with self.assertRaisesRegex(ValueError, "SHA256"):
                    self.report(self.rows(1), self.rows(1), planned_rounds=1,
                                epochfs_sha256=cli, epochfs_mcp_sha256=mcp)

    def test_legacy_manifest_mcp_and_shadow_summary_must_agree(self):
        (self.root / "env_manifest.json").write_text(
            json.dumps({"epochfs_sha256": "a", "epochfs_mcp_sha256": "b"}), encoding="utf-8")
        shadow = self.root / "shadow_inotify.json"
        shadow.write_text(json.dumps({"epochfs_sha256": "a", "epochfs_mcp_sha256": "c",
                                      "shadow": {}, "epochfs": {}}), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "epochfs-mcp.*SHA256"):
            calc_stats.build_summary(self.root)
        shadow.write_text(json.dumps({"epochfs_sha256": "a", "shadow": {}, "epochfs": {}}),
                          encoding="utf-8")
        calc_stats.build_summary(self.root)

    def test_speed_only_producer_preserves_legacy_fields_and_hashes_cli(self):
        import bench_metadata_cache as cache
        cli = self.executable("epochfs", b"v1")
        out = self.root / "metadata_cache.json"
        args = ["cache", "--epochfs-bin", str(cli), "--only", "speed", "--runs", "2",
                "--files", "1", "--scratch", str(self.root), "--out", str(out)]

        def make_seed(path, count, seed):
            path.mkdir()
            (path / "a").write_bytes(b"a" * 1024)
            return ["a"]

        # Exercise the producer's real warmup/round recording without a mount.
        def fake_mount(mount, *, lower, **kwargs):
            shutil.copytree(lower, mount)
            return nullcontext()

        with (patch.object(sys, "argv", args),
              patch.object(cache, "_create_git_template", side_effect=make_seed),
              patch.object(cache.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, b"")),
              patch.object(cache.time, "sleep"),
              patch.object(cache.eval_lib, "epochfs_mount", side_effect=fake_mount),
              patch.object(eval_lib, "check_ext4", return_value="ext4"),
              patch("builtins.print")):
            cache.main()
        raw = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(raw["epochfs_sha256"], eval_lib._sha256_file(cli))
        self.assertEqual(raw["epochfs_mcp_sha256"], "")
        self.assertEqual(raw["planned_rounds"], raw["runs"])
        for cell in raw["cells"].values():
            self.assertEqual([r["round_idx"] for r in cell["rows"]], [1, 1, 2, 2])
            self.assertTrue(all(r["iteration"] == r["round_idx"] for r in cell["rows"]))
        self.assertTrue(calc_stats.analyze_metadata_cache(out)["headline_allowed"])

    @staticmethod
    def rows(*indices):
        return [{"round_idx": i, "git_ms": 2 * i, "stat_ms": i} for i in indices]

    def report(self, base, target, **params):
        data = dict(params, cells={"ttl0": {"rows": base}, "ttl1000": {"rows": target}})
        raw = self.root / "metadata_cache.json"
        raw.write_text(json.dumps(data), encoding="utf-8")
        out, md = calc_stats.write_reports(self.root, self.root / "out")
        return (json.loads(out.read_text(encoding="utf-8"))["metadata_cache"],
                md.read_text(encoding="utf-8"))

    def test_rerun_failing_before_first_sample_drops_previous_complete_result(self):
        import bench_metadata_cache as cache
        self.report(self.rows(1), self.rows(1), planned_rounds=1)
        out = self.root / "metadata_cache.json"
        cli = self.executable("epochfs", b"new")
        args = ["cache", "--bin", str(cli), "--only", "speed", "--runs", "2",
                "--scratch", str(self.root), "--out", str(out)]
        with (patch.object(sys, "argv", args),
              patch.object(eval_lib, "check_ext4", return_value="ext4"),
              patch.object(cache, "run_speed", side_effect=RuntimeError("stopped")),
              self.assertRaisesRegex(RuntimeError, "stopped")):
            cache.main()
        result = calc_stats.analyze_metadata_cache(out)
        self.assertFalse(result["headline_allowed"])
        self.assertEqual(result["epochfs_sha256"], eval_lib._sha256_file(cli))
        self.assertEqual(result["modes"], {})

    def test_conflicting_rounds_and_non_boolean_warmup_withhold_headline(self):
        for bad in ({"iteration": 2}, {"iteration": True}, {"warmup": "false"},
                    {"warmup": 1}, {"warmup": None}):
            with self.subTest(bad=bad):
                base = [dict(self.rows(1)[0], **bad)]
                if "warmup" in bad:
                    base += self.rows(1)
                mc, md = self.report(base, self.rows(1), planned_rounds=1)
                self.assertEqual(mc["invalid_rows"], {"ttl0": 1})
                self.assertEqual(mc["modes"]["ttl0"]["warmup_rows_excluded"], 0)
                self.assertFalse(mc["headline_allowed"])
                self.assertNotIn("Speedup (Mean)", md)

    def test_duplicate_rounds_on_either_or_both_sides_withhold_headline(self):
        for duplicate_both in (False, True):
            target = self.rows(1, 1, 2) if duplicate_both else self.rows(1, 2)
            base = [{"round_idx": 1, "git_ms": 999, "stat_ms": 99}, *self.rows(1, 2)]
            mc, md = self.report(base, target, planned_rounds=2)
            self.assertEqual(mc["duplicate_rounds"]["ttl0"], [1])
            self.assertEqual(mc["modes"]["ttl0"]["git_ms"]["mean"], 3)
            self.assertFalse(mc["headline_allowed"])
            self.assertIn("INCOMPLETE", md)
            self.assertIn("Duplicate", md)
            self.assertNotIn("Speedup (Mean)", md)
            self.assertIsNone(mc["comparisons"]["git_ms"]["speedup_mean"])

    def test_round_ids_metrics_and_denominator_must_be_complete(self):
        for base, params in (
            (self.rows(1, 3), {"planned_rounds": 2}),
            (self.rows(1, 2, 3), {"planned_rounds": 2}),
            (self.rows(1, 2), {"planned_rounds": True}),
            (self.rows(1, 2, 0), {"planned_rounds": 2}),
            (self.rows(1, 2), {"planned_rounds": 5, "runs": 2}),
            (self.rows(1, 2), {"planned_rounds": 2, "runs": 5}),
            (self.rows(1, 2), {}),
            ([*self.rows(1), {"round_idx": 2, "git_ms": 3}], {"runs": 2}),
            ([*self.rows(1), {"round_idx": 2, "git_ms": 3, "stat_ms": float("nan")}], {"runs": 2}),
        ):
            with self.subTest(base=base, params=params):
                mc, md = self.report(base, self.rows(1, 2), **params)
                self.assertEqual(mc["completion_status"], "INCOMPLETE")
                self.assertFalse(mc["headline_allowed"])
                self.assertNotIn("Speedup (Mean)", md)

    def test_matching_gaps_on_both_sides_do_not_satisfy_plan(self):
        mc, _ = self.report(self.rows(1, 3), self.rows(1, 3), planned_rounds=2)
        self.assertEqual(mc["paired_round_count"], 2)
        self.assertFalse(mc["headline_allowed"])

    def test_legacy_iteration_pairs_with_new_round_idx_and_ignores_warmup(self):
        base = [{"iteration": 1, "git_ms": 8, "stat_ms": 4}]
        target = [dict(self.rows(1)[0], warmup=True), *self.rows(1)]
        mc, md = self.report(base, target, planned_rounds=1)
        self.assertEqual(mc["completed_rounds"], {"ttl0": 1, "ttl1000": 1})
        self.assertEqual(mc["paired_rounds"], [1])
        self.assertTrue(mc["headline_allowed"])
        self.assertEqual(mc["comparisons"]["git_ms"]["speedup_mean"], 4)
        self.assertIn("Measured Runs", md)


if __name__ == "__main__":
    unittest.main()
