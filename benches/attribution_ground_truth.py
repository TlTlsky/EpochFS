#!/usr/bin/env python3
"""Generate independent M1 events or score normalized audit JSONL against them."""

import argparse
from collections import Counter, defaultdict
from contextlib import nullcontext
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import time

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from m1_tools import tool_matches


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


def generate(workdir, seed, rounds, registry=None):
    rng = random.Random(seed)
    launcher = SCRIPTS / "probe_attribution.py"
    if registry is not None:
        registry = registry.resolve(strict=True)
        if not registry.is_dir():
            raise ValueError(f"registry must be an existing directory: {registry}")
        registry_context = nullcontext(registry)
    else:
        registry_context = tempfile.TemporaryDirectory(prefix="epochfs-gt-registry-")
    failed = False
    with registry_context as registry:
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


def valid_principal(value):
    return isinstance(value, str) and bool(value.strip())


def score(truth, audit, tolerance_ns, declared_principals=()):
    expected_principals = [*declared_principals, *(row.get("expected_principal") for row in truth)]
    if any(not valid_principal(principal) or principal == "UNKNOWN_SESSION" for principal in expected_principals):
        return {"status": "invalid_principals", "truth": len(truth), "audit": len(audit)}
    if any(not valid_principal(row.get("principal_id")) for row in audit):
        return {"status": "invalid_audit_principals", "truth": len(truth), "audit": len(audit)}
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
    reverse = defaultdict(list)
    ambiguous = []
    for item in truth:
        digest = item.get("expected_blob_hash")
        matches = [index for index, event in by_object[object_key(item)]
                   if item["mono_start_ns"] - tolerance_ns <= event["mono_ts_ns"] <= item["mono_end_ns"] + tolerance_ns
                   and (digest is None or digest == event.get("blob_hash"))]
        if len(matches) > 1:
            ambiguous.append({"op_id": item["op_id"], "audit_indices": matches})
        elif matches:
            pairs[item["op_id"]] = matches[0]
        for index in matches:
            reverse[index].append(item["op_id"])
    ambiguous.extend({"op_ids": contenders, "audit_indices": [index]}
                     for index, contenders in reverse.items() if len(contenders) > 1)
    if ambiguous:
        return {"status": "ambiguous", "truth": len(truth), "audit": len(audit), "conflicts": ambiguous}

    # Labels enter only here, after every event pair has been fixed.
    classified = []
    correct_counts = Counter()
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
            correct_counts[expected] += 1
            counts["joint_correct"] += tool_matches(item["expected_tool"], audit[index]["tool"])
        else:
            counts["wrong"] += 1
    classified.extend((None, event["principal_id"]) for i, event in enumerate(audit) if i not in reverse)

    expected_counts = Counter(row["expected_principal"] for row in truth)
    actual_counts = Counter(actual for _, actual in classified if actual and actual != "UNKNOWN_SESSION")
    roster = set(expected_principals)
    observed = actual_counts.keys()
    per_principal = {}
    for principal in sorted(roster | observed):
        tp = correct_counts[principal]
        positives = expected_counts[principal]
        negatives = len(classified) - positives
        fp = actual_counts[principal] - tp
        per_principal[principal] = {"tp": tp, "fn": positives - tp, "fp": fp, "tn": negatives - fp,
                                    "fpr": ratio(fp, negatives)}
    valid_fprs = [row["fpr"] for row in per_principal.values() if row["fpr"] is not None]
    total_fp = sum(row["fp"] for row in per_principal.values())
    total_negatives = sum(row["fp"] + row["tn"] for row in per_principal.values())
    precision = ratio(counts["correct"], counts["correct"] + total_fp)
    denominator = len(truth) + counts["extra"]
    return {"status": "ok", "counts": counts, "pairs": pairs, "per_principal": per_principal,
            "unexpected_principals": sorted(observed - roster),
            "accuracy": ratio(counts["correct"], denominator),
            "joint_accuracy": ratio(counts["joint_correct"], denominator),
            "recall_global": ratio(counts["correct"], len(truth)),
            "fnr": ratio(counts["missing"] + counts["unknown"] + counts["wrong"], len(truth)),
            "unknown_rate": ratio(counts["unknown"], len(truth)),
            "macro_fpr": ratio(sum(valid_fprs), len(valid_fprs)),
            "fpr_micro": ratio(total_fp, total_negatives),
            "precision_named": precision, "fdr_named": 1 - precision if precision is not None else None,
            "spurious_rate": ratio(counts["extra"], len(truth))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    workload = sub.add_parser("generate", help="run a repeatable workload and emit independent truth records")
    workload.add_argument("--workdir", required=True, type=Path)
    workload.add_argument("--registry", type=Path, help="reuse an existing session registry directory")
    workload.add_argument("--seed", type=int, default=19)
    workload.add_argument("--rounds", type=int, default=3)
    compare = sub.add_parser("score", help="compare normalized audit events (op_kind, rel_path, mono_ts_ns, principal_id, tool)")
    compare.add_argument("--truth", required=True, type=Path)
    compare.add_argument("--audit", required=True, type=Path)
    compare.add_argument("--tolerance-ns", type=int, default=0)
    compare.add_argument("--principal", action="append", default=[],
                         help="include a named participant even when absent from the truth stream (repeatable)")
    args = parser.parse_args()
    if args.action == "generate":
        if args.rounds < 1:
            parser.error("--rounds must be positive")
        return generate(args.workdir.resolve(strict=True), args.seed, args.rounds, registry=args.registry)
    if args.tolerance_ns < 0:
        parser.error("--tolerance-ns must be non-negative")
    if any(not valid_principal(principal) or principal == "UNKNOWN_SESSION" for principal in args.principal):
        parser.error("--principal requires a named participant")
    result = score(read_jsonl(args.truth), read_jsonl(args.audit), args.tolerance_ns, args.principal)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"attribution_ground_truth: {error}", file=sys.stderr)
        raise SystemExit(1)
