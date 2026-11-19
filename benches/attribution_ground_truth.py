#!/usr/bin/env python3
"""Generate independent M1 events or score normalized audit JSONL against them."""

import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import time


def run_tool(command, workdir, timeout):
    with subprocess.Popen(command, cwd=workdir, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, start_new_session=True) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
            return process.returncode, stdout, stderr
        except BaseException as error:
            # The launcher forks a tool. Waiting for just the launcher can leave that tool alive.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            if isinstance(error, subprocess.TimeoutExpired):
                return 124, "", f"operation exceeded {timeout} seconds"
            raise


def generate(workdir, seed, rounds):
    rng = random.Random(seed)
    launcher = Path(__file__).resolve().parents[1] / "scripts/probe_attribution.py"
    failed = False
    with tempfile.TemporaryDirectory(prefix="epochfs-gt-registry-") as registry:
        with tempfile.TemporaryDirectory(prefix="epochfs-gt-", dir=workdir) as folder:
            root = Path(folder)
            for trial in range(rounds):
                source, dest = root / f"shared-{trial}.txt", root / f"renamed-{trial}.txt"
                payload = f"epochfs-gt:{seed}:{trial}\n"
                actors = ["user:dev", "agent:a", "agent:b"]
                rng.shuffle(actors)
                operations = (
                    ("write", source, None, "python3", [sys.executable, "-c",
                        "from pathlib import Path; import sys; Path(sys.argv[1]).write_text(sys.argv[2])", source, payload]),
                    ("read", source, None, "cat", ["cat", "--", source]),
                    ("rename", source, dest, "mv", ["mv", "--", source, dest]),
                    ("unlink", dest, None, "rm", ["rm", "--", dest]),
                )
                for index, (kind, path, target, tool, command) in enumerate(operations):
                    principal = actors[index % len(actors)]
                    start = time.monotonic_ns()
                    exit_code, stdout, stderr = run_tool(
                        [sys.executable, launcher, "run", "--registry", registry, "--principal", principal,
                         "--", *command], workdir, timeout=15,
                    )
                    end = time.monotonic_ns()
                    result_ok = exit_code == 0 and (kind != "read" or stdout == payload)
                    record = {
                        "op_id": f"{seed}:{trial}:{index}", "seed": seed, "trial": trial,
                        "expected_principal": principal, "expected_tool": tool, "op_kind": kind,
                        "rel_path": path.relative_to(workdir).as_posix(),
                        "dst_rel_path": target.relative_to(workdir).as_posix() if target is not None else None,
                        "mono_start_ns": start, "mono_end_ns": end, "exit_code": exit_code,
                        "result_ok": result_ok,
                    }
                    if not result_ok:
                        record["error"] = stderr.strip() or "observed operation result differed from fixture"
                        failed = True
                    print(json.dumps(record), flush=True)
    return 1 if failed else 0


def read_jsonl(path):
    with path.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def object_key(row):
    return row["op_kind"], row["rel_path"], row.get("dst_rel_path")


def ratio(numerator, denominator):
    return numerator / denominator if denominator else None


def score(truth, audit, tolerance_ns):
    op_ids = [row["op_id"] for row in truth]
    if not op_ids or len(set(op_ids)) != len(op_ids):
        return {"status": "invalid_truth_ids", "truth": len(truth), "audit": len(audit)}
    failed = [row["op_id"] for row in truth if row["exit_code"] != 0 or not row.get("result_ok", True)]
    if failed:
        return {"status": "workload_failed", "truth": len(truth), "audit": len(audit), "failed_op_ids": failed}

    by_object = defaultdict(list)
    for index, event in enumerate(audit):
        by_object[object_key(event)].append((index, event))
    pairs = {}
    reverse = {}
    ambiguous = []
    for item in truth:
        digest = item.get("expected_blob_hash")
        matches = [index for index, event in by_object[object_key(item)]
                   if item["mono_start_ns"] - tolerance_ns <= event["mono_ts_ns"] <= item["mono_end_ns"] + tolerance_ns
                   and (digest is None or digest == event.get("blob_hash"))]
        if len(matches) > 1:
            ambiguous.append({"op_id": item["op_id"], "audit_indices": matches})
        elif matches:
            index = matches[0]
            if index in reverse:
                ambiguous.append({"op_ids": [reverse[index], item["op_id"]], "audit_indices": matches})
            pairs[item["op_id"]] = index
            reverse[index] = item["op_id"]
    if ambiguous:
        return {"status": "ambiguous", "truth": len(truth), "audit": len(audit), "conflicts": ambiguous}

    # Labels enter only here, after every event pair has been fixed.
    classified = []
    counts = dict(truth=len(truth), audit=len(audit), matched=len(pairs), correct=0, wrong=0,
                  unknown=0, missing=0, extra=len(audit) - len(pairs), joint_correct=0)
    for item in truth:
        index = pairs.get(item["op_id"])
        actual = None if index is None else audit[index]["principal_id"]
        expected = item["expected_principal"]
        classified.append((expected, actual))
        if index is None:
            counts["missing"] += 1
        elif actual == "UNKNOWN_SESSION":
            counts["unknown"] += 1
        elif actual == expected:
            counts["correct"] += 1
            counts["joint_correct"] += audit[index]["tool"] == item["expected_tool"]
        else:
            counts["wrong"] += 1
    classified.extend((None, event["principal_id"]) for i, event in enumerate(audit) if i not in reverse)

    per_principal = {}
    for principal in sorted({row["expected_principal"] for row in truth}):
        negatives = [actual for expected, actual in classified if expected != principal]
        fp = negatives.count(principal)
        per_principal[principal] = {"fp": fp, "tn": len(negatives) - fp, "fpr": ratio(fp, len(negatives))}
    valid_fprs = [row["fpr"] for row in per_principal.values() if row["fpr"] is not None]
    denominator = len(truth) + counts["extra"]
    return {"status": "ok", "counts": counts, "pairs": pairs, "per_principal": per_principal,
            "accuracy": ratio(counts["correct"], denominator),
            "joint_accuracy": ratio(counts["joint_correct"], denominator),
            "fnr": ratio(counts["missing"] + counts["unknown"] + counts["wrong"], len(truth)),
            "unknown_rate": ratio(counts["unknown"], len(truth)),
            "macro_fpr": ratio(sum(valid_fprs), len(valid_fprs))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    workload = sub.add_parser("generate", help="run a repeatable workload and emit independent truth records")
    workload.add_argument("--workdir", required=True, type=Path)
    workload.add_argument("--seed", type=int, default=19)
    workload.add_argument("--rounds", type=int, default=3)
    compare = sub.add_parser("score", help="compare normalized audit events (op_kind, rel_path, mono_ts_ns, principal_id, tool)")
    compare.add_argument("--truth", required=True, type=Path)
    compare.add_argument("--audit", required=True, type=Path)
    compare.add_argument("--tolerance-ns", type=int, default=0)
    args = parser.parse_args()
    if args.action == "generate":
        if args.rounds < 1:
            parser.error("--rounds must be positive")
        return generate(args.workdir.resolve(strict=True), args.seed, args.rounds)
    if args.tolerance_ns < 0:
        parser.error("--tolerance-ns must be non-negative")
    result = score(read_jsonl(args.truth), read_jsonl(args.audit), args.tolerance_ns)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"attribution_ground_truth: {error}", file=sys.stderr)
        raise SystemExit(1)
