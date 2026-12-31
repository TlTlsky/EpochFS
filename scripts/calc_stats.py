#!/usr/bin/env python3
"""Pure statistical computation and report generator for EpochFS evaluation.

Reads raw CSV/JSONL/JSON outputs from `eval/raw_results/<run_id>/` and renders
deterministic `summary.json` and `summary.md` under `eval/reports/<run_id>/`.
Missing input files are reported cleanly as `not_present` without crashing.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

if __package__:
    from .eval_lib import read_env_manifest, verify_env_manifest_binary_consistency
else:
    from eval_lib import read_env_manifest, verify_env_manifest_binary_consistency

# Student two-sided t_{0.975, df} critical values for 95% confidence interval (df = 1..30).
T_CRIT_975: dict[int, float] = {
    1: 12.7062,
    2: 4.3027,
    3: 3.1824,
    4: 2.7764,
    5: 2.5706,
    6: 2.4469,
    7: 2.3646,
    8: 2.3060,
    9: 2.2622,
    10: 2.2281,
    11: 2.2010,
    12: 2.1788,
    13: 2.1604,
    14: 2.1448,
    15: 2.1314,
    16: 2.1199,
    17: 2.1098,
    18: 2.1009,
    19: 2.0930,
    20: 2.0860,
    21: 2.0796,
    22: 2.0739,
    23: 2.0687,
    24: 2.0639,
    25: 2.0595,
    26: 2.0555,
    27: 2.0518,
    28: 2.0484,
    29: 2.0452,
    30: 2.0423,
}
Z_CRIT_975: float = 1.959963984540054

PERF_CONFIG_ORDER: dict[str, int] = {
    "Baseline-0": 0,
    "Control-Passthrough": 1,
    "EpochFS-Default": 2,
    "EpochFS-NoBypass": 3,
}

ATTRIBUTION_LEVELS: tuple[str, ...] = ("actor", "session", "tool")
SCENARIO_ORDER: dict[str, int] = {
    "isolated_views": 0,
    "shared_mount_boundary": 1,
}

METADATA_CACHE_MODE_ORDER: dict[str, int] = {
    "ext4": 0,
    "passthrough": 1,
    "ttl0": 2,
    "ttl100": 3,
    "ttl1000": 4,
}
METADATA_CACHE_MODE_LABELS: dict[str, str] = {
    "ext4": "Baseline-0 (ext4)",
    "passthrough": "Control-Passthrough",
    "ttl0": "EpochFS (--attr-ttl-ms 0)",
    "ttl100": "EpochFS (--attr-ttl-ms 100)",
    "ttl1000": "EpochFS (--attr-ttl-ms 1000)",
}
SHADOW_GIT_SYSTEM_LABELS: dict[str, str] = {
    "shadow": "Baseline-ShadowGit-Inotify",
    "epochfs": "EpochFS",
}


# ---------------------------------------------------------------------------
# Core descriptive statistics
# ---------------------------------------------------------------------------


def t_critical_95(df: int) -> float:
    """Return t_{0.975, df} from a table or the large-df Cornish-Fisher expansion."""
    if df <= 0:
        raise ValueError(f"degrees of freedom must be >= 1, got {df}")
    if df <= 30:
        return T_CRIT_975[df]
    z = Z_CRIT_975
    return (
        z + (z**3 + z) / (4 * df)
        + (5*z**5 + 16*z**3 + 3*z) / (96 * df**2)
        + (3*z**7 + 19*z**5 + 17*z**3 - 15*z) / (384 * df**3)
    )


def compute_sample_stats(values: Sequence[float]) -> dict[str, Any]:
    """Compute n, mean, sample SD (n-1), 95% t-CI, min, median, max."""
    n = len(values)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "sd": None,
            "df": None,
            "t_crit": None,
            "ci_half": None,
            "ci_low": None,
            "ci_high": None,
            "min": None,
            "median": None,
            "max": None,
        }
    xs = [float(v) for v in values]
    xs_sorted = sorted(xs)
    mean = sum(xs) / n
    if n % 2 == 1:
        median = xs_sorted[n // 2]
    else:
        median = 0.5 * (xs_sorted[n // 2 - 1] + xs_sorted[n // 2])

    if n >= 2:
        var = sum((x - mean) ** 2 for x in xs) / (n - 1)
        sd = math.sqrt(var)
        df = n - 1
        t_crit = t_critical_95(df)
        ci_half = t_crit * sd / math.sqrt(n)
        ci_low = mean - ci_half
        ci_high = mean + ci_half
    else:
        sd = None
        df = 0
        t_crit = None
        ci_half = None
        ci_low = None
        ci_high = None

    return {
        "n": n,
        "mean": mean,
        "sd": sd,
        "df": df,
        "t_crit": t_crit,
        "ci_half": ci_half,
        "ci_low": ci_low,
        "ci_high": ci_high,
        "min": xs_sorted[0],
        "median": median,
        "max": xs_sorted[-1],
    }


def paired_samples(
    left: Sequence[tuple[Any, float]],
    right: Sequence[tuple[Any, float]],
) -> tuple[list[float], list[float]]:
    """Restrict two `(iteration, value)` samples to the rounds both sides completed.

    Means over different rounds are not comparable: an interrupted run can turn a speedup
    into a slowdown. Keep only rounds present exactly once on each side, since a
    repeated or unlabelled round has no unambiguous partner.
    """
    left_rounds = Counter(it for it, _ in left)
    right_rounds = Counter(it for it, _ in right)
    common = {
        it
        for it, n in left_rounds.items()
        if it not in (None, "") and n == 1 and right_rounds.get(it) == 1
    }
    return (
        [v for it, v in left if it in common],
        [v for it, v in right if it in common],
    )


# ---------------------------------------------------------------------------
# File readers
# ---------------------------------------------------------------------------


def _read_csv_rows(path: Path) -> list[dict[str, str]]:
    with open(path, "r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _read_jsonl_rows(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                rows.append(json.loads(s))
    return rows


def _read_json_optional(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return data


# ---------------------------------------------------------------------------
# E3 Performance statistics
# ---------------------------------------------------------------------------


def analyze_perf(csv_path: Path) -> dict[str, Any]:
    if not csv_path.is_file():
        return {"status": "not_present", "path": str(csv_path)}
    rows = _read_csv_rows(csv_path)
    if not rows:
        return {"status": "empty", "path": str(csv_path), "groups": []}

    params = _read_json_optional(csv_path.parent / "bench_params.json") or {}
    plan = params.get("e3_e4", {})
    if not isinstance(plan, dict):
        raise ValueError(f"{csv_path}: invalid e3_e4 plan in bench_params.json")
    for key in ("runs", "ma2_runs"):
        if key in plan and (type(plan[key]) is not int or plan[key] < 1):
            raise ValueError(f"{csv_path}: invalid {key} in bench_params.json")
    run_id = rows[0].get("run_id")
    warmup_excluded = 0
    seen: set[tuple[str, str, str, str, str, int]] = set()
    grouped: dict[tuple[str, str, str, str], dict[str, list[tuple[int, float]]]] = defaultdict(
        lambda: defaultdict(list)
    )
    for line, row in enumerate(rows, start=2):
        # Archives can be renamed. Require one run within the CSV, independent
        # of its directory name, and validate warmups before excluding them.
        if not run_id or not run_id.strip() or row.get("run_id") != run_id:
            raise ValueError(f"{csv_path}:{line}: missing or inconsistent run_id")
        raw_iteration = row.get("iteration") or ""
        if not re.fullmatch(r"0|[1-9][0-9]*", raw_iteration):
            raise ValueError(f"{csv_path}:{line}: invalid iteration {raw_iteration!r}")
        iteration = int(raw_iteration)
        if row.get("warmup") != ("1" if iteration == 0 else "0"):
            raise ValueError(f"{csv_path}:{line}: invalid warmup for iteration {iteration}")
        experiment = (row.get("experiment") or "").strip()
        workload = (row.get("workload") or "").strip()
        config = (row.get("config") or "").strip()
        metric = (row.get("metric") or "").strip()
        unit = (row.get("unit") or "").strip()
        if not all((experiment, workload, config, metric, unit)):
            raise ValueError(f"{csv_path}:{line}: missing experiment, workload, config, metric or unit")
        limit = plan.get("ma2_runs" if workload == "MA-2" else "runs")
        if limit is not None and iteration > limit:
            raise ValueError(f"{csv_path}:{line}: iteration {iteration} outside {workload} plan")
        val_str = (row.get("value") or "").strip()
        try:
            value = float(val_str)
        except ValueError as exc:
            raise ValueError(f"{csv_path}:{line}: invalid value {val_str!r}") from exc
        if not math.isfinite(value):
            raise ValueError(f"{csv_path}:{line}: non-finite value {val_str!r}")
        # Pairing alone cannot protect the per-configuration mean and sample count.
        sample = (experiment, workload, config, metric, unit, iteration)
        if sample in seen:
            raise ValueError(f"{csv_path}:{line}: duplicate sample {sample!r}")
        seen.add(sample)
        if iteration == 0:
            warmup_excluded += 1
            continue
        grouped[(experiment, workload, metric, unit)][config].append((iteration, value))

    groups_out: list[dict[str, Any]] = []
    for key in sorted(grouped.keys()):
        experiment, workload, metric, unit = key
        by_cfg = grouped[key]
        cfg_stats: dict[str, dict[str, Any]] = {}
        for cfg in sorted(
            by_cfg.keys(), key=lambda c: (PERF_CONFIG_ORDER.get(c, 99), c)
        ):
            cfg_stats[cfg] = compute_sample_stats([v for _, v in by_cfg[cfg]])

        base_samples = by_cfg.get("Baseline-0") or []
        for cfg, st in cfg_stats.items():
            base_vals, cfg_vals = paired_samples(base_samples, by_cfg[cfg])
            base_mean = compute_sample_stats(base_vals)["mean"]
            mean = compute_sample_stats(cfg_vals)["mean"]
            if base_samples and (len(base_vals), len(cfg_vals)) != (len(base_samples), st["n"]):
                st["paired_n"] = len(cfg_vals)
            if base_mean is not None and base_mean != 0.0 and mean is not None:
                st["diff_vs_baseline"] = mean - base_mean
                st["overhead_ratio"] = mean / base_mean
                st["retention_pct"] = (mean / base_mean) * 100.0
            else:
                st["diff_vs_baseline"] = None
                st["overhead_ratio"] = None
                st["retention_pct"] = None

        groups_out.append(
            {
                "experiment": experiment,
                "workload": workload,
                "metric": metric,
                "unit": unit,
                "configs": cfg_stats,
            }
        )

    return {
        "status": "present",
        "path": str(csv_path),
        "total_rows": len(rows),
        "warmup_rows_excluded": warmup_excluded,
        "groups": groups_out,
    }


# ---------------------------------------------------------------------------
# E4 Storage & Deduplication statistics
# ---------------------------------------------------------------------------


_STORAGE_DERIVED_UNITS: dict[str, str] = {
    "dedup_saving_total_pct": "pct",
    "dedup_saving_delta_pct": "pct",
    "dedup_saving_pct": "pct",
    "dedup_factor": "x",
    "coalescing_ratio": "x",
    "storage_amp": "x",
    "gc_reclaim_pct": "pct",
    "dedup_saving_disk_pct": "pct",
    "dedup_factor_disk": "x",
    "storage_amp_disk": "x",
}


def compute_storage_derived(raw_metrics: dict[str, float]) -> dict[str, float]:
    """Compute E4 derived formulas for one `(workload, config, iteration)`."""
    derived: dict[str, float] = {}
    writes = raw_metrics.get("write_naive_bytes", raw_metrics.get("v_naive_bytes"))
    seed = raw_metrics.get("seed_logical_bytes")
    initial_cas = raw_metrics.get("cas_after_init_bytes")
    # Legacy CSVs only support the original unqualified ratios.
    v_naive = (seed or 0) + writes if writes is not None else None
    v_cas_app = raw_metrics.get("v_cas_apparent_bytes")
    v_cas_disk = raw_metrics.get("v_cas_disk_bytes")
    v_cas = v_cas_app if v_cas_app is not None else v_cas_disk
    v_wal = raw_metrics.get("v_wal_sqlite_bytes")
    v_head = raw_metrics.get("v_head_bytes")
    syscalls = raw_metrics.get("raw_write_syscalls")
    events = raw_metrics.get("recorded_version_events")
    gc_before = raw_metrics.get("cas_before_gc_bytes")
    gc_after = raw_metrics.get("cas_after_gc_bytes")

    if seed is not None and v_naive and v_cas_app is not None:
        derived["dedup_saving_total_pct"] = (1.0 - v_cas_app / v_naive) * 100.0
    if initial_cas is not None and writes and v_cas_app is not None:
        delta = max(0.0, v_cas_app - initial_cas)
        derived["dedup_saving_delta_pct"] = (1.0 - delta / writes) * 100.0
    if v_naive is not None and v_naive > 0.0 and v_cas is not None:
        derived["dedup_saving_pct"] = (1.0 - (v_cas / v_naive)) * 100.0
    if v_cas is not None and v_cas > 0.0 and v_naive is not None:
        derived["dedup_factor"] = v_naive / v_cas
    if syscalls is not None and events is not None and events > 0.0:
        derived["coalescing_ratio"] = syscalls / events
    if v_head is not None and v_head > 0.0 and v_cas is not None and v_wal is not None:
        derived["storage_amp"] = (v_cas + v_wal) / v_head
    if gc_before is not None and gc_before > 0.0 and gc_after is not None:
        derived["gc_reclaim_pct"] = ((gc_before - gc_after) / gc_before) * 100.0

    # Disk-aligned variants when v_cas_disk_bytes is available.
    if v_naive is not None and v_naive > 0.0 and v_cas_disk is not None:
        derived["dedup_saving_disk_pct"] = (1.0 - (v_cas_disk / v_naive)) * 100.0
    if v_cas_disk is not None and v_cas_disk > 0.0 and v_naive is not None:
        derived["dedup_factor_disk"] = v_naive / v_cas_disk
    if (
        v_head is not None
        and v_head > 0.0
        and v_cas_disk is not None
        and v_wal is not None
    ):
        derived["storage_amp_disk"] = (v_cas_disk + v_wal) / v_head

    return derived


def analyze_storage(csv_path: Path) -> dict[str, Any]:
    if not csv_path.is_file():
        return {"status": "not_present", "path": str(csv_path)}
    rows = _read_csv_rows(csv_path)
    if not rows:
        return {"status": "empty", "path": str(csv_path), "workloads": []}

    per_iter: dict[tuple[str, str, str], dict[str, float]] = defaultdict(dict)
    units: dict[tuple[str, str, str], str] = {}
    for row in rows:
        workload = (row.get("workload") or "").strip()
        config = (row.get("config") or "").strip()
        iteration = (row.get("iteration") or "").strip()
        if iteration == "0" or row.get("warmup") == "1":
            continue
        metric = (row.get("metric") or "").strip()
        unit = (row.get("unit") or "").strip()
        val_str = (row.get("value") or "").strip()
        if not metric or not val_str:
            continue
        per_iter[(workload, config, iteration)][metric] = float(val_str)
        if unit:
            units[(workload, config, metric)] = unit

    # Group per (workload, config) -> metric -> list of values
    agg_raw: dict[tuple[str, str], dict[str, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    agg_derived: dict[tuple[str, str], dict[str, list[float]]] = defaultdict(
        lambda: defaultdict(list)
    )

    for (workload, config, _iteration) in sorted(per_iter.keys()):
        metrics_map = per_iter[(workload, config, _iteration)]
        for metric_name, val in sorted(metrics_map.items()):
            if metric_name not in _STORAGE_DERIVED_UNITS:
                agg_raw[(workload, config)][metric_name].append(val)
        derived_map = compute_storage_derived(metrics_map)
        for d_name, d_val in sorted(derived_map.items()):
            agg_derived[(workload, config)][d_name].append(d_val)

    entries: list[dict[str, Any]] = []
    all_keys = sorted(
        set(agg_raw.keys()) | set(agg_derived.keys()),
        key=lambda wc: (wc[0], PERF_CONFIG_ORDER.get(wc[1], 99), wc[1]),
    )
    for workload, config in all_keys:
        raw_stats: dict[str, Any] = {}
        for metric_name in sorted(agg_raw[(workload, config)].keys()):
            st = compute_sample_stats(agg_raw[(workload, config)][metric_name])
            st["unit"] = units.get((workload, config, metric_name), "")
            raw_stats[metric_name] = st

        derived_stats: dict[str, Any] = {}
        for d_name in sorted(agg_derived[(workload, config)].keys()):
            st = compute_sample_stats(agg_derived[(workload, config)][d_name])
            st["unit"] = _STORAGE_DERIVED_UNITS.get(d_name, "")
            derived_stats[d_name] = st

        entries.append(
            {
                "workload": workload,
                "config": config,
                "raw_metrics": raw_stats,
                "derived_metrics": derived_stats,
            }
        )

    return {
        "status": "present",
        "path": str(csv_path),
        "total_rows": len(rows),
        "entries": entries,
    }


# ---------------------------------------------------------------------------
# E2 Attribution matching & metrics
# ---------------------------------------------------------------------------


def _norm_path(path: Any) -> str:
    if path is None:
        return ""
    s = str(path).strip().lstrip("/")
    while s.startswith("./"):
        s = s[2:]
    return s


def _norm_op(op: Any) -> str:
    if op is None:
        return ""
    s = str(op).strip().lower()
    if s in {"unlink", "remove"}:
        return "delete"
    return s


def _norm_hash(h: Any) -> str:
    if h is None:
        return ""
    s = str(h).strip().lower()
    if s in {"none", "null"}:
        return ""
    return s


def _norm_label(val: Any) -> str:
    if val is None:
        return "<unreported>"
    s = str(val).strip()
    return s if s else "<unreported>"


def _parse_ts_sort_key(ts: Any) -> int:
    if ts is None:
        return 0
    if isinstance(ts, (int, float)):
        return int(ts)
    s = str(ts).strip()
    if not s:
        return 0
    if s.isdigit():
        return int(s)
    try:
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = datetime.fromisoformat(iso)
        return int(dt.timestamp() * 1_000_000_000)
    except ValueError:
        return 0


def _match_gt_pred_bucketed(
    gt_records: Sequence[dict[str, Any]],
    pred_records: Sequence[dict[str, Any]],
) -> tuple[list[tuple[dict[str, Any], dict[str, Any]]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Order-preserving 1-to-1 G<->E matching by (rel_path, op_type, pre_blake3, post_blake3).

    Reads also match on session. The ReadSet holds one entry per (session, path, content),
    so another session reading the same content is a separate fact, not a mislabelled copy.
    A read recorded under the wrong session thus scores as one FN plus one FP_spurious.
    Mutations stay session-agnostic: each yields one ordered event, so pairing by order
    is what exposes a wrong session as FP_misattr.
    """
    gt_sorted = sorted(
        enumerate(gt_records),
        key=lambda item: (_parse_ts_sort_key(item[1].get("issue_ts_ns")), item[0]),
    )
    pred_sorted = sorted(
        enumerate(pred_records),
        key=lambda item: (
            _parse_ts_sort_key(item[1].get("ts")),
            int(item[1].get("event_seq") or 0),
            item[0],
        ),
    )

    def _sig(rec: dict[str, Any], session_key: str) -> tuple[str, ...]:
        op = _norm_op(rec.get("op_type"))
        return (
            _norm_path(rec.get("rel_path")),
            op,
            _norm_hash(rec.get("pre_blake3")),
            _norm_hash(rec.get("post_blake3")),
            _norm_label(rec.get(session_key)) if op == "read" else "",
        )

    gt_buckets: dict[tuple[str, ...], list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for order_idx, (_, g) in enumerate(gt_sorted):
        gt_buckets[_sig(g, "expected_session")].append((order_idx, g))

    pred_buckets: dict[tuple[str, ...], list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for order_idx, (_, e) in enumerate(pred_sorted):
        pred_buckets[_sig(e, "session")].append((order_idx, e))

    matched_with_order: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
    fn_records: list[tuple[int, dict[str, Any]]] = []
    fp_spurious_records: list[tuple[int, dict[str, Any]]] = []

    all_sigs = set(gt_buckets.keys()) | set(pred_buckets.keys())
    for sig in sorted(all_sigs):
        g_list = gt_buckets.get(sig, [])
        e_list = pred_buckets.get(sig, [])
        k = min(len(g_list), len(e_list))
        for i in range(k):
            g_ord, g_rec = g_list[i]
            _, e_rec = e_list[i]
            matched_with_order.append((g_ord, g_rec, e_rec))
        for i in range(k, len(g_list)):
            fn_records.append(g_list[i])
        for i in range(k, len(e_list)):
            fp_spurious_records.append(e_list[i])

    matched_with_order.sort(key=lambda t: t[0])
    fn_records.sort(key=lambda t: t[0])
    fp_spurious_records.sort(key=lambda t: t[0])

    return (
        [(g, e) for _, g, e in matched_with_order],
        [g for _, g in fn_records],
        [e for _, e in fp_spurious_records],
    )


def _score_attribution_slice(
    m_total: int,
    k_total: int,
    matched_pairs: Sequence[tuple[dict[str, Any], dict[str, Any]]],
    fn_count: int,
    fp_spurious_count: int,
) -> dict[str, Any]:
    matched_count = len(matched_pairs)
    fnr = (fn_count / m_total) if m_total > 0 else None

    levels_out: dict[str, Any] = {}
    for level in ATTRIBUTION_LEVELS:
        expected_key = f"expected_{level}"
        tp = 0
        cm: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        for g, e in matched_pairs:
            exp_lbl = _norm_label(g.get(expected_key))
            pred_lbl = _norm_label(e.get(level))
            cm[exp_lbl][pred_lbl] += 1
            if exp_lbl == pred_lbl:
                tp += 1
        fp_misattr = matched_count - tp
        denom_acc = tp + fp_misattr + fp_spurious_count + fn_count
        accuracy = (tp / denom_acc) if denom_acc > 0 else None
        cond_acc = (tp / matched_count) if matched_count > 0 else None
        fpr = ((fp_spurious_count + fp_misattr) / k_total) if k_total > 0 else None
        sorted_cm = {
            exp_k: {pred_k: cm[exp_k][pred_k] for pred_k in sorted(cm[exp_k].keys())}
            for exp_k in sorted(cm.keys())
        }
        levels_out[level] = {
            "TP": tp,
            "FP_misattr": fp_misattr,
            "Accuracy": accuracy,
            "CondAcc": cond_acc,
            "FPR": fpr,
            "confusion_matrix": sorted_cm,
        }

    return {
        "M_gt": m_total,
        "K_pred": k_total,
        "Matched": matched_count,
        "FN": fn_count,
        "FP_spurious": fp_spurious_count,
        "FNR": fnr,
        "levels": levels_out,
    }


def analyze_attribution(gt_path: Path, pred_path: Path) -> dict[str, Any]:
    gt_exists = gt_path.is_file()
    pred_exists = pred_path.is_file()
    if not gt_exists and not pred_exists:
        return {
            "status": "not_present",
            "gt_path": str(gt_path),
            "pred_path": str(pred_path),
        }
    if not gt_exists or not pred_exists:
        return {
            "status": "partial_missing",
            "gt_present": gt_exists,
            "pred_present": pred_exists,
            "gt_path": str(gt_path),
            "pred_path": str(pred_path),
        }

    gt_rows = _read_jsonl_rows(gt_path)
    pred_rows = _read_jsonl_rows(pred_path)
    if not gt_rows and not pred_rows:
        return {
            "status": "empty",
            "gt_path": str(gt_path),
            "pred_path": str(pred_path),
            "scenarios": {},
        }

    # Map each run -> scenarios present in GT so pred rows without `scenario`
    # are assigned unambiguously when a run belongs to one scenario.
    gt_by_run_scenario: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    scenarios_by_run: dict[str, set[str]] = defaultdict(set)
    for g in gt_rows:
        run_key = str(g.get("run") or "default")
        scen_key = str(g.get("scenario") or "unknown")
        gt_by_run_scenario[(run_key, scen_key)].append(g)
        scenarios_by_run[run_key].add(scen_key)

    pred_by_run_scenario: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    ambiguous_pred_by_run: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in pred_rows:
        run_key = str(e.get("run") or "default")
        if e.get("scenario"):
            pred_by_run_scenario[(run_key, str(e["scenario"]))].append(e)
        else:
            run_scenarios = scenarios_by_run.get(run_key, set())
            if len(run_scenarios) == 1:
                only_scen = next(iter(run_scenarios))
                pred_by_run_scenario[(run_key, only_scen)].append(e)
            elif len(run_scenarios) == 0:
                pred_by_run_scenario[(run_key, "unknown")].append(e)
            else:
                ambiguous_pred_by_run[run_key].append(e)

    # Aggregate matched / FN / FP_spurious per scenario
    scen_matched: dict[str, list[tuple[dict[str, Any], dict[str, Any]]]] = defaultdict(list)
    scen_fn: dict[str, list[dict[str, Any]]] = defaultdict(list)
    scen_fp_spurious: dict[str, list[dict[str, Any]]] = defaultdict(list)
    scen_m: dict[str, int] = defaultdict(int)
    scen_k: dict[str, int] = defaultdict(int)
    scen_runs: dict[str, set[str]] = defaultdict(set)
    scen_ambiguous: dict[str, bool] = defaultdict(bool)

    pair_keys = set(gt_by_run_scenario.keys()) | set(pred_by_run_scenario.keys())
    for run_key, scen_key in sorted(pair_keys):
        if run_key in ambiguous_pred_by_run:
            continue
        g_list = gt_by_run_scenario.get((run_key, scen_key), [])
        e_list = pred_by_run_scenario.get((run_key, scen_key), [])
        matched, fn_list, fp_list = _match_gt_pred_bucketed(g_list, e_list)
        scen_runs[scen_key].add(run_key)
        scen_m[scen_key] += len(g_list)
        scen_k[scen_key] += len(e_list)
        scen_matched[scen_key].extend(matched)
        scen_fn[scen_key].extend(fn_list)
        scen_fp_spurious[scen_key].extend(fp_list)

    # Fallback if a single `run` combined multiple scenarios without `scenario` on pred.
    for run_key in sorted(ambiguous_pred_by_run.keys()):
        run_gt: list[dict[str, Any]] = []
        for s_key in sorted(scenarios_by_run[run_key]):
            run_gt.extend(gt_by_run_scenario[(run_key, s_key)])
        run_pred = ambiguous_pred_by_run[run_key]
        matched, fn_list, fp_list = _match_gt_pred_bucketed(run_gt, run_pred)
        for s_key in sorted(scenarios_by_run[run_key]):
            scen_runs[s_key].add(run_key)
            scen_ambiguous[s_key] = True
            scen_m[s_key] += len(gt_by_run_scenario[(run_key, s_key)])
        for g, e in matched:
            s_key = str(g.get("scenario") or "unknown")
            scen_matched[s_key].append((g, e))
            scen_k[s_key] += 1
        for g in fn_list:
            s_key = str(g.get("scenario") or "unknown")
            scen_fn[s_key].append(g)
        if fp_list:
            first_scen = sorted(scenarios_by_run[run_key])[0]
            scen_fp_spurious[first_scen].extend(fp_list)
            scen_k[first_scen] += len(fp_list)

    all_scenarios = sorted(
        set(scen_m.keys()) | set(scen_k.keys()),
        key=lambda s: (SCENARIO_ORDER.get(s, 99), s),
    )

    scenarios_out: dict[str, Any] = {}
    for scen_key in all_scenarios:
        matched_all = scen_matched[scen_key]
        fn_all = scen_fn[scen_key]
        fp_all = scen_fp_spurious[scen_key]

        overall = _score_attribution_slice(
            m_total=scen_m[scen_key],
            k_total=scen_k[scen_key],
            matched_pairs=matched_all,
            fn_count=len(fn_all),
            fp_spurious_count=len(fp_all),
        )

        # Breakdown: mutations (op_type != "read") vs reads (op_type == "read")
        mut_matched = [(g, e) for g, e in matched_all if _norm_op(g.get("op_type")) != "read"]
        mut_fn = [g for g in fn_all if _norm_op(g.get("op_type")) != "read"]
        mut_fp = [e for e in fp_all if _norm_op(e.get("op_type")) != "read"]
        mut_m = len(mut_matched) + len(mut_fn)
        mut_k = len(mut_matched) + len(mut_fp)

        read_matched = [(g, e) for g, e in matched_all if _norm_op(g.get("op_type")) == "read"]
        read_fn = [g for g in fn_all if _norm_op(g.get("op_type")) == "read"]
        read_fp = [e for e in fp_all if _norm_op(e.get("op_type")) == "read"]
        read_m = len(read_matched) + len(read_fn)
        read_k = len(read_matched) + len(read_fp)

        # Per-op-type breakdown
        op_types = sorted(
            {_norm_op(g.get("op_type")) for g, _ in matched_all}
            | {_norm_op(g.get("op_type")) for g in fn_all}
            | {_norm_op(e.get("op_type")) for e in fp_all}
        )
        by_op_type: dict[str, Any] = {}
        for op in op_types:
            op_m_pairs = [(g, e) for g, e in matched_all if _norm_op(g.get("op_type")) == op]
            op_fn_list = [g for g in fn_all if _norm_op(g.get("op_type")) == op]
            op_fp_list = [e for e in fp_all if _norm_op(e.get("op_type")) == op]
            by_op_type[op] = _score_attribution_slice(
                m_total=len(op_m_pairs) + len(op_fn_list),
                k_total=len(op_m_pairs) + len(op_fp_list),
                matched_pairs=op_m_pairs,
                fn_count=len(op_fn_list),
                fp_spurious_count=len(op_fp_list),
            )

        scenarios_out[scen_key] = {
            "runs": sorted(scen_runs[scen_key]),
            "ambiguous_spurious_split": scen_ambiguous.get(scen_key, False),
            "overall": overall,
            "mutations_only": _score_attribution_slice(
                m_total=mut_m,
                k_total=mut_k,
                matched_pairs=mut_matched,
                fn_count=len(mut_fn),
                fp_spurious_count=len(mut_fp),
            ),
            "reads_only": _score_attribution_slice(
                m_total=read_m,
                k_total=read_k,
                matched_pairs=read_matched,
                fn_count=len(read_fn),
                fp_spurious_count=len(read_fp),
            ),
            "by_op_type": by_op_type,
        }

    return {
        "status": "present",
        "gt_path": str(gt_path),
        "pred_path": str(pred_path),
        "gt_count": len(gt_rows),
        "pred_count": len(pred_rows),
        "scenarios": scenarios_out,
    }


# ---------------------------------------------------------------------------
# E2 ReadSet Stale-Detection probes
# ---------------------------------------------------------------------------


def analyze_readset_probes(probes_path: Path) -> dict[str, Any]:
    if not probes_path.is_file():
        return {"status": "not_present", "path": str(probes_path)}
    rows = _read_jsonl_rows(probes_path)
    if not rows:
        return {"status": "empty", "path": str(probes_path)}

    exp_rows = [r for r in rows if str(r.get("group") or "").lower() == "experiment"]
    ctrl_rows = [r for r in rows if str(r.get("group") or "").lower() == "control"]

    initial_fresh = sum(
        1 for r in rows if str(r.get("status_before") or "").lower() == "fresh"
    )

    exp_total = len(exp_rows)
    detected_stale = sum(
        1 for r in exp_rows if str(r.get("status_after") or "").lower() == "stale"
    )
    false_fresh = exp_total - detected_stale
    mutated_path_identified = 0
    for r in exp_rows:
        if str(r.get("status_after") or "").lower() != "stale":
            continue
        mut_path = _norm_path(r.get("mutated_path"))
        reported = [_norm_path(p) for p in (r.get("stale_paths_reported") or [])]
        if mut_path and mut_path in reported:
            mutated_path_identified += 1

    ctrl_total = len(ctrl_rows)
    remained_fresh = sum(
        1 for r in ctrl_rows if str(r.get("status_after") or "").lower() == "fresh"
    )
    false_stale = ctrl_total - remained_fresh

    return {
        "status": "present",
        "path": str(probes_path),
        "total_probes": len(rows),
        "initial_fresh_count": initial_fresh,
        "initial_fresh_rate": (initial_fresh / len(rows)) if rows else None,
        "experiment": {
            "total": exp_total,
            "detected_stale": detected_stale,
            "false_fresh": false_fresh,
            "mutated_path_identified": mutated_path_identified,
            "stale_detection_recall": (detected_stale / exp_total) if exp_total > 0 else None,
            "false_fresh_rate": (false_fresh / exp_total) if exp_total > 0 else None,
        },
        "control": {
            "total": ctrl_total,
            "remained_fresh": remained_fresh,
            "false_stale": false_stale,
            "control_fresh_specificity": (remained_fresh / ctrl_total) if ctrl_total > 0 else None,
            "false_stale_rate": (false_stale / ctrl_total) if ctrl_total > 0 else None,
        },
    }


# ---------------------------------------------------------------------------
# E6 Scaling statistics
# ---------------------------------------------------------------------------


def _tier_sort_key(tier: str) -> tuple[int, tuple[tuple[int, float, str], ...], str]:
    parts = tier.split("_")
    parsed: list[tuple[int, float, str]] = []
    all_numeric = bool(parts)
    for part in parts:
        if part:
            try:
                parsed.append((0, float(part), part))
                continue
            except ValueError:
                pass
        all_numeric = False
        parsed.append((1, 0.0, part))
    return (0 if all_numeric else 1, tuple(parsed), tier)


def analyze_scaling(csv_path: Path) -> dict[str, Any]:
    if not csv_path.is_file():
        return {"status": "not_present", "path": str(csv_path)}
    rows = _read_csv_rows(csv_path)
    if not rows:
        return {"status": "empty", "path": str(csv_path), "entries": []}

    grouped: dict[tuple[str, str, str, str], list[float]] = defaultdict(list)
    for row in rows:
        dim = (row.get("dimension") or "").strip()
        tier = (row.get("tier") or "").strip()
        metric = (row.get("metric") or "").strip()
        unit = (row.get("unit") or "").strip()
        val_str = (row.get("value") or "").strip()
        if not val_str:
            continue
        grouped[(dim, tier, metric, unit)].append(float(val_str))

    entries: list[dict[str, Any]] = []
    for dim, tier, metric, unit in sorted(
        grouped.keys(), key=lambda k: (k[0], _tier_sort_key(k[1]), k[2], k[3])
    ):
        stats = compute_sample_stats(grouped[(dim, tier, metric, unit)])
        entries.append(
            {
                "dimension": dim,
                "tier": tier,
                "metric": metric,
                "unit": unit,
                **stats,
            }
        )

    return {
        "status": "present",
        "path": str(csv_path),
        "total_rows": len(rows),
        "entries": entries,
    }


# ---------------------------------------------------------------------------
# Summary assembly & Markdown rendering (deterministic)
# ---------------------------------------------------------------------------


def _fmt_num(val: float | None, digits: int = 3) -> str:
    if val is None:
        return "N/A"
    return f"{val:.{digits}f}"


def _fmt_pct(val: float | None, digits: int = 2) -> str:
    if val is None:
        return "N/A"
    return f"{val * 100.0:.{digits}f}%"


def _fmt_ci(stats: dict[str, Any], digits: int = 3) -> str:
    mean = stats.get("mean")
    sd = stats.get("sd")
    ci_low = stats.get("ci_low")
    ci_high = stats.get("ci_high")
    if mean is None:
        return "N/A"
    if sd is None or ci_low is None or ci_high is None:
        return f"{mean:.{digits}f} (n={stats.get('n', 0)})"
    return f"{mean:.{digits}f} ± {sd:.{digits}f} [{ci_low:.{digits}f}, {ci_high:.{digits}f}]"


def analyze_recovery(path: Path) -> dict[str, dict[str, int]]:
    """Keep checkpoint accuracy separate from ordinary timed save results."""
    if not path.is_file():
        return {}
    groups = {}
    for row in _read_jsonl_rows(path):
        if not row.get("recovery") or row.get("warmup"):
            continue
        counts = groups.setdefault(row["config"], dict(attempts=0, verified=0, errors=0))
        counts["attempts"] += 1
        counts["errors"] += int("error" in row)
        counts["verified"] += int(
            "error" not in row and row.get("verified") is True
            and row.get("matched_bytes") == row.get("restored_bytes") == row.get("expected_bytes") == 4096
            and bool(row.get("expected_sha256"))
            and row["expected_sha256"] == row.get("restored_sha256")
        )
    return groups


# ---------------------------------------------------------------------------
# Course Design Multi-Baseline Comparisons (Table 4: Metadata Cache & Shadow Git)
# ---------------------------------------------------------------------------


def _coerce_stats_dict(raw_stats: Any) -> dict[str, Any]:
    if isinstance(raw_stats, dict) and "mean" in raw_stats:
        base = compute_sample_stats([])
        base.update(raw_stats)
        if base.get("median") is None and base.get("mean") is not None:
            base["median"] = base["mean"]
        return base
    if isinstance(raw_stats, (list, tuple)):
        return compute_sample_stats([float(v) for v in raw_stats])
    if isinstance(raw_stats, (int, float)) and not isinstance(raw_stats, bool):
        return compute_sample_stats([float(raw_stats)])
    return compute_sample_stats([])


def resolve_metadata_cache_path(input_dir: Path) -> Path | None:
    for name in ("metadata_cache.json", "metadata.json"):
        candidate = input_dir / name
        if candidate.is_file():
            return candidate
    return None


def resolve_shadow_git_path(input_dir: Path) -> Path | None:
    for candidate in (
        input_dir / "shadow_git" / "summary.json",
        input_dir / "shadow_inotify.json",
        input_dir / "shadow" / "summary.json",
    ):
        if candidate.is_file():
            return candidate
    return None


CACHE_METRICS = ("git_ms", "stat_ms")


def _extract_mode_rounds(
    rows: list[Any],
) -> tuple[dict[int, dict[str, float]], list[int], int]:
    """Deduplicate whole measured rows before splitting metrics. Last row wins."""
    rounds: dict[int, dict[str, float]] = {}
    duplicates: set[int] = set()
    invalid = 0
    for row in rows:
        if not isinstance(row, dict):
            invalid += 1
            continue
        warmup = row.get("warmup", False)
        if not isinstance(warmup, bool):
            invalid += 1
            continue
        if warmup:
            continue
        idx = row.get("round_idx", row.get("iteration"))
        iteration = row.get("iteration", idx)
        if type(idx) is not int or idx < 1 or type(iteration) is not int or iteration != idx:
            invalid += 1
            continue
        if idx in rounds:
            duplicates.add(idx)
        rounds[idx] = {}
        for metric in CACHE_METRICS:
            value = row.get(metric)
            if type(value) in (int, float) and math.isfinite(value) and value >= 0:
                rounds[idx][metric] = float(value)
        if len(rounds[idx]) != len(CACHE_METRICS):
            invalid += 1
    return rounds, sorted(duplicates), invalid


def _ratio(a: float | None, b: float | None) -> float | None:
    return a / b if a is not None and b is not None and b > 0 else None


def analyze_metadata_cache(json_path: Path) -> dict[str, Any]:
    if not json_path.is_file():
        return {"status": "not_present", "path": str(json_path)}
    data = json.loads(json_path.read_text(encoding="utf-8"))
    cells = data.get("cells") if isinstance(data, dict) else None
    fingerprints = _reported_fingerprints(data)
    if not isinstance(cells, dict) or not cells:
        return {"status": "empty", "path": str(json_path), "modes": {},
                "comparisons": {}, "complete": False, "headline_allowed": False,
                "completion_status": "INCOMPLETE", **fingerprints}

    planned = data.get("planned_rounds", data.get("runs"))
    if type(planned) is not int or planned < 1:
        planned = None
    modes: dict[str, Any] = {}
    samples: dict[str, dict[int, dict[str, float]]] = {}
    completed: dict[str, list[int]] = {}
    duplicates: dict[str, list[int]] = {}
    invalid: dict[str, int] = {}
    for mode in sorted(cells, key=lambda m: (METADATA_CACHE_MODE_ORDER.get(m, 99), m)):
        cell = cells[mode] or {}
        rows = cell.get("rows") if isinstance(cell.get("rows"), list) else []
        by_round, repeated, bad = _extract_mode_rounds(rows)
        samples[mode] = by_round
        if repeated:
            duplicates[mode] = repeated
        if bad:
            invalid[mode] = bad
        completed[mode] = sorted(i for i, r in by_round.items() if len(r) == len(CACHE_METRICS))
        modes[mode] = {
            "label": METADATA_CACHE_MODE_LABELS.get(mode, mode),
            "warmup_rows_excluded": sum(1 for r in rows if isinstance(r, dict) and r.get("warmup") is True),
            "completed_rounds": len(completed[mode]),
        }
        for metric in CACHE_METRICS:
            # Legacy aggregate-only cells remain descriptive and cannot be paired.
            modes[mode][metric] = (
                compute_sample_stats([r[metric] for r in by_round.values() if metric in r])
                if rows else _coerce_stats_dict(cell.get(metric))
            )

    def shared(left: str, right: str) -> list[int]:
        return sorted(set(completed.get(left, ())).intersection(completed.get(right, ())))

    paired = shared("ttl0", "ttl1000")
    # All IDs are unique positive integers, so N IDs ending at N cover exactly 1..N.
    runs = data.get("runs", planned)
    complete = (
        planned is not None
        and type(runs) is int and runs == planned
        and not duplicates
        and not invalid
        and len(paired) == planned
        and all(len(ids) == planned and ids[-1] == planned for ids in completed.values())
    )

    def paired_stats(mode: str, ids: list[int], metric: str) -> dict[str, Any]:
        return compute_sample_stats([samples[mode][idx][metric] for idx in ids])

    def ratio_fields(name: str, value: float | None) -> dict[str, float | None]:
        # A partial ratio is diagnostic only. Keep all headline fields null.
        return {name: value if complete else None, f"paired_only_{name}": value}

    comparisons: dict[str, Any] = {}
    for metric in CACHE_METRICS:
        for mode, entry in modes.items():
            for base, name in (("ext4", "overhead_ratio_vs_ext4"), ("ttl0", "speedup_vs_ttl0")):
                ids = shared(base, mode)
                a = paired_stats(base, ids, metric)["mean"]
                b = paired_stats(mode, ids, metric)["mean"]
                value = _ratio(b, a) if base == "ext4" else _ratio(a, b)
                entry[metric].update(ratio_fields(name, value))
        t0 = paired_stats("ttl0", paired, metric)
        t1 = paired_stats("ttl1000", paired, metric)
        relative = _ratio(t1["mean"], t0["mean"])
        comparisons[metric] = {
            "paired_runs": len(paired),
            "paired_rounds": paired,
            "ttl0_mean": t0["mean"],
            "ttl1000_mean": t1["mean"],
            "ttl0_median": t0["median"],
            "ttl1000_median": t1["median"],
            **ratio_fields("speedup_mean", _ratio(t0["mean"], t1["mean"])),
            **ratio_fields("speedup_median", _ratio(t0["median"], t1["median"])),
            **ratio_fields("latency_reduction_pct", (1 - relative) * 100 if relative is not None else None),
        }

    return {
        "status": "present",
        "path": str(json_path),
        **fingerprints,
        "files": data.get("files"),
        "runs": data.get("runs"),
        "planned_rounds": planned,
        "completed_runs": {mode: {k: entry[k]["n"] for k in CACHE_METRICS}
                           for mode, entry in modes.items()},
        "completed_rounds": {mode: len(ids) for mode, ids in completed.items()},
        "completed_round_indices": completed,
        "paired_rounds": paired,
        "paired_round_count": len(paired),
        "duplicate_rounds": duplicates,
        "invalid_rows": invalid,
        "complete": complete,
        "completion_status": "COMPLETE" if complete else "INCOMPLETE",
        "headline_allowed": complete,
        "seed": data.get("seed"),
        "modes": modes,
        "comparisons": comparisons,
    }


def analyze_shadow_git(json_path: Path) -> dict[str, Any]:
    if not json_path.is_file():
        return {"status": "not_present", "path": str(json_path)}
    data = json.loads(json_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or ("shadow" not in data and "epochfs" not in data):
        return {
            "status": "empty",
            "path": str(json_path),
            "systems": {},
            "comparison": {},
        }

    def _opt_stat(raw_sys: dict[str, Any], *keys: str) -> dict[str, Any] | None:
        for k in keys:
            if f"{k}_stats" in raw_sys and raw_sys[f"{k}_stats"] is not None:
                return _coerce_stats_dict(raw_sys[f"{k}_stats"])
            if k in raw_sys and raw_sys[k] is not None:
                return _coerce_stats_dict(raw_sys[k])
        return None

    systems_out: dict[str, Any] = {}
    for sys_key in ("shadow", "epochfs"):
        raw = data.get(sys_key)
        if not isinstance(raw, dict):
            continue
        rounds = int(raw.get("rounds") or 0)
        false_fresh = int(raw.get("false_fresh") or 0)
        false_fresh_pct = (
            float(raw["false_fresh_pct"])
            if raw.get("false_fresh_pct") is not None
            else ((100.0 * false_fresh / rounds) if rounds > 0 else None)
        )
        written_versions = int(raw.get("written_versions") or 0)
        missed_versions = int(raw.get("missed_versions") or 0)
        missed_version_pct = (
            float(raw["missed_version_pct"])
            if raw.get("missed_version_pct") is not None
            else ((100.0 * missed_versions / written_versions) if written_versions > 0 else None)
        )

        init_bytes_st = (
            _opt_stat(raw, "initial_git_bytes", "initial_bytes")
            if sys_key == "shadow"
            else _opt_stat(raw, "initial_state_bytes", "initial_bytes")
        )
        after_bytes_st = (
            _opt_stat(raw, "after_saves_git_bytes", "after_saves_bytes")
            if sys_key == "shadow"
            else _opt_stat(raw, "after_saves_state_bytes", "after_saves_bytes")
        )
        init_mean = (init_bytes_st or {}).get("mean")
        after_mean = (after_bytes_st or {}).get("mean")
        growth_bytes = (
            (after_mean - init_mean)
            if (init_mean is not None and after_mean is not None)
            else None
        )

        systems_out[sys_key] = {
            "label": SHADOW_GIT_SYSTEM_LABELS.get(sys_key, sys_key),
            "rounds": rounds,
            "false_fresh": false_fresh,
            "false_fresh_rate_pct": false_fresh_pct,
            "written_versions": written_versions,
            "missed_versions": missed_versions,
            "missed_version_rate_pct": missed_version_pct,
            "late_reads": int(raw.get("late_reads") or 0),
            "read_drift": int(raw.get("read_drift") or 0),
            "missing_claims": int(raw.get("missing_claims") or 0),
            "gaps_outside_window": int(raw.get("gaps_outside_window") or 0),
            "checkpoint_ms": _opt_stat(raw, "checkpoint_ms"),
            "save_ms": _opt_stat(raw, "save_ms"),
            "save_drain_ms": _opt_stat(raw, "save_drain_ms"),
            "race_drain_ms": _opt_stat(raw, "race_drain_ms"),
            "false_fresh_pct_stats": _opt_stat(raw, "false_fresh_pct"),
            "missed_version_pct_stats": _opt_stat(raw, "missed_version_pct"),
            "initial_bytes": init_bytes_st,
            "after_saves_bytes": after_bytes_st,
            "storage_growth_bytes": growth_bytes,
        }

    sh = systems_out.get("shadow") or {}
    ep = systems_out.get("epochfs") or {}
    # Aggregated statistics carry no rounds, so unequal counts are not comparable.
    def _comparable(key: str) -> bool:
        return (sh.get(key) or {}).get("n") == (ep.get(key) or {}).get("n")

    sh_cp = (sh.get("checkpoint_ms") or {}).get("mean")
    ep_cp = (ep.get("checkpoint_ms") or {}).get("mean")
    sh_save = (sh.get("save_ms") or {}).get("mean")
    sh_drain = (sh.get("save_drain_ms") or {}).get("mean")
    sh_save_total = (
        (sh_save + (sh_drain or 0.0)) if sh_save is not None else None
    )
    ep_save = (ep.get("save_ms") or {}).get("mean")
    sh_ff = sh.get("false_fresh_rate_pct")
    ep_ff = ep.get("false_fresh_rate_pct")
    sh_mv = sh.get("missed_version_rate_pct")
    ep_mv = ep.get("missed_version_rate_pct")

    comparison = {
        "checkpoint_speedup": (
            (sh_cp / ep_cp)
            if (_comparable("checkpoint_ms") and sh_cp is not None and ep_cp is not None and ep_cp > 0.0)
            else None
        ),
        "shadow_save_plus_drain_mean_ms": sh_save_total,
        "epochfs_save_mean_ms": ep_save,
        "save_total_speedup": (
            (sh_save_total / ep_save)
            if (_comparable("save_ms") and sh_save_total is not None and ep_save is not None and ep_save > 0.0)
            else None
        ),
        "false_fresh_rate_delta_pct": (
            (sh_ff - ep_ff) if (sh_ff is not None and ep_ff is not None) else None
        ),
        "missed_version_rate_delta_pct": (
            (sh_mv - ep_mv) if (sh_mv is not None and ep_mv is not None) else None
        ),
    }

    return {
        "status": "present",
        "path": str(json_path),
        **_reported_fingerprints(data),
        "runs": int(data.get("runs") or 1),
        "warmups_excluded": int(data.get("warmups_excluded") or 0),
        "files": data.get("files"),
        "saves": data.get("saves"),
        "quick": data.get("quick"),
        "attr_ttl_ms": data.get("attr_ttl_ms"),
        "coalesce_ms": data.get("coalesce_ms"),
        "systems": systems_out,
        "comparison": comparison,
    }


def _reported_fingerprints(data: Any) -> dict[str, Any]:
    keys = ("epochfs_bin", "epochfs_sha256", "epochfs_mcp_bin", "epochfs_mcp_sha256")
    return {k: data[k] for k in keys if isinstance(data, dict) and k in data}


def _check_cross_stage_sha256(summary: dict[str, Any]) -> tuple[bool, str | None]:
    """Combine independent stage manifests with the shell runner's latest records."""
    manifest = (summary.get("env_manifest") or {}).get("data") or {}
    snapshots = list(manifest.get("stage_snapshots") or [])
    for record in (summary.get("stage_binaries") or {}).get("stages", {}).values():
        snapshots.append({**record, "epochfs_sha256": record.get("sha256")})
    for name in ("metadata_cache", "shadow_git"):
        if name in summary:
            snapshots.append({"stage": name, **_reported_fingerprints(summary[name])})
    return verify_env_manifest_binary_consistency({**manifest, "stage_snapshots": snapshots})


def build_summary(input_dir: Path) -> dict[str, Any]:
    input_dir = Path(input_dir)
    env_manifest = read_env_manifest(input_dir / "env_manifest.json")
    bench_params = _read_json_optional(input_dir / "bench_params.json")

    stage_binaries_path = input_dir / "stage_binaries.jsonl"

    summary: dict[str, Any] = {
        "run_id": input_dir.name,
        "input_dir": str(input_dir),
        "env_manifest": (
            {"status": "present", "data": env_manifest}
            if env_manifest is not None
            else {"status": "not_present"}
        ),
        "bench_params": (
            {"status": "present", "data": bench_params}
            if bench_params is not None
            else {"status": "not_present"}
        ),
        "e2_attribution": analyze_attribution(
            input_dir / "attribution_gt.jsonl",
            input_dir / "attribution_pred.jsonl",
        ),
        "e2_readset_probes": analyze_readset_probes(input_dir / "readset_probes.jsonl"),
        "e3_perf": analyze_perf(input_dir / "perf_raw.csv"),
        "cp_50_recovery": analyze_recovery(input_dir / "save_100.jsonl"),
        "e4_storage": analyze_storage(input_dir / "storage_metrics.csv"),
        "e6_scaling": analyze_scaling(input_dir / "scaling_raw.csv"),
    }
    if stage_binaries_path.is_file():
        # A repeated stage replaces its raw data, so only its last record counts.
        stages = {}
        for record in _read_jsonl_rows(stage_binaries_path):
            if not isinstance(record, dict) or not all(
                isinstance(record.get(key), str) and record[key].strip()
                for key in ("stage", "path", "sha256")
            ):
                raise ValueError(f"Invalid {stage_binaries_path}: expected stage, path and sha256")
            stages[record["stage"]] = record
        summary["stage_binaries"] = {"stages": stages}
    meta_cache_path = resolve_metadata_cache_path(input_dir)
    if meta_cache_path is not None:
        summary["metadata_cache"] = analyze_metadata_cache(meta_cache_path)
    shadow_git_path = resolve_shadow_git_path(input_dir)
    if shadow_git_path is not None:
        summary["shadow_git"] = analyze_shadow_git(shadow_git_path)
    consistent, reason = _check_cross_stage_sha256(summary)
    if not consistent:
        raise ValueError(reason)
    if "stage_binaries" in summary:
        summary["stage_binaries"]["consistent"] = consistent
    return summary


def render_markdown(summary: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append(f"# EpochFS Evaluation Summary: `{summary['run_id']}`")
    lines.append("")

    # Environment
    lines.append("## 1. Environment & Parameters")
    env_sec = summary["env_manifest"]
    if env_sec["status"] == "present":
        d = env_sec["data"]
        cpu = d.get("cpu") or {}
        ram_gb = (d.get("ram_total_bytes") or 0) / (1024 ** 3)
        lines.append(f"- **Collected At (UTC)**: `{d.get('collected_at_utc', 'N/A')}`")
        lines.append(f"- **OS / Kernel**: `{d.get('os', 'N/A')}` / `{d.get('kernel', 'N/A')}`")
        lines.append(
            f"- **CPU / RAM**: `{cpu.get('model', 'N/A')}` ({cpu.get('logical_cores', 'N/A')} cores) / `{ram_gb:.2f} GiB`"
        )
        lines.append(
            f"- **Rust / fusermount3**: `{d.get('rustc_version', 'N/A')}` / `{d.get('fusermount3_version', 'N/A')}`"
        )
        lines.append(
            f"- **Git Commit**: `{d.get('git_commit', 'N/A')}` (branch `{d.get('git_branch', 'N/A')}`, dirty=`{d.get('git_dirty', 'N/A')}`)"
        )
        lines.append(f"- **epochfs SHA256**: `{d.get('epochfs_sha256', 'N/A')}`")
        if d.get("epochfs_mcp_sha256"):
            lines.append(f"- **epochfs-mcp SHA256**: `{d['epochfs_mcp_sha256']}`")
        fs_types = d.get("fs_types") or {}
        if fs_types:
            fs_desc = ", ".join(f"`{k}`=`{v}`" for k, v in sorted(fs_types.items()))
            lines.append(f"- **Workspace FS Types**: {fs_desc}")
        limits = d.get("limits_disclosed") or []
        for lim in limits:
            lines.append(f"- **Disclosed Limit**: {lim}")
    else:
        lines.append("- `env_manifest.json`: not present")

    params_sec = summary["bench_params"]
    if params_sec["status"] == "present":
        lines.append(
            f"- `bench_params.json`: `{json.dumps(params_sec['data'], sort_keys=True)}`"
        )
    else:
        lines.append("- `bench_params.json`: not present")
    stage_bins = summary.get("stage_binaries")
    if stage_bins:
        for stage, rec in stage_bins["stages"].items():
            lines.append(f"- Stage `{stage}` binary: `{rec['path']}` (sha256 `{rec['sha256']}`)")
            if rec.get("epochfs_mcp_sha256"):
                lines.append(f"  - epochfs-mcp SHA256: `{rec['epochfs_mcp_sha256']}`")
    lines.append("")

    # E2 Attribution
    lines.append("## 2. E2 Multi-Actor Attribution & ReadSet")
    e2 = summary["e2_attribution"]
    if e2["status"] != "present":
        lines.append(f"- Attribution inputs: `{e2['status']}`")
    elif not e2.get("scenarios"):
        lines.append("- Attribution inputs: empty")
    else:
        for scen_name, scen in e2["scenarios"].items():
            lines.append(f"### Scenario: `{scen_name}` (runs: {', '.join(scen['runs'])})")
            for slice_label, slice_key in (
                ("Overall (All Ops)", "overall"),
                ("Mutations Only (`history`)", "mutations_only"),
                ("Reads Only (`readset`)", "reads_only"),
            ):
                sl = scen[slice_key]
                if sl["M_gt"] == 0 and sl["K_pred"] == 0:
                    continue
                lines.append(f"#### {slice_label}")
                lines.append(
                    f"- M={sl['M_gt']}, K={sl['K_pred']}, Matched={sl['Matched']}, "
                    f"FN={sl['FN']}, FP_spurious={sl['FP_spurious']}, FNR={_fmt_pct(sl['FNR'])}"
                )
                lines.append("")
                lines.append("| Level | TP | FP_misattr | Accuracy | CondAcc | FPR |")
                lines.append("| :--- | ---: | ---: | ---: | ---: | ---: |")
                for lvl in ATTRIBUTION_LEVELS:
                    ld = sl["levels"][lvl]
                    lines.append(
                        f"| `{lvl}` | {ld['TP']} | {ld['FP_misattr']} | "
                        f"{_fmt_pct(ld['Accuracy'])} | {_fmt_pct(ld['CondAcc'])} | {_fmt_pct(ld['FPR'])} |"
                    )
                lines.append("")
                # Confusion matrices
                for lvl in ATTRIBUTION_LEVELS:
                    cm = sl["levels"][lvl]["confusion_matrix"]
                    if cm:
                        lines.append(
                            f"- Confusion Matrix (`{lvl}`): `{json.dumps(cm, sort_keys=True)}`"
                        )
                lines.append("")

    probes = summary["e2_readset_probes"]
    if probes["status"] != "present":
        lines.append(f"- ReadSet probes: `{probes['status']}`")
    else:
        exp_p = probes["experiment"]
        ctrl_p = probes["control"]
        lines.append("### ReadSet Stale-Detection Probes")
        lines.append(
            f"- Total Probes={probes['total_probes']}, Initial Fresh Rate={_fmt_pct(probes['initial_fresh_rate'])}"
        )
        lines.append(
            f"- **Experiment** (n={exp_p['total']}): Stale_Detection_Recall={_fmt_pct(exp_p['stale_detection_recall'])}, "
            f"False_Fresh_Rate={_fmt_pct(exp_p['false_fresh_rate'])}, "
            f"Mutated_Path_Identified={exp_p['mutated_path_identified']}/{exp_p['total']}"
        )
        lines.append(
            f"- **Control** (n={ctrl_p['total']}): Control_Fresh_Specificity={_fmt_pct(ctrl_p['control_fresh_specificity'])}, "
            f"False_Stale_Rate={_fmt_pct(ctrl_p['false_stale_rate'])}"
        )
    lines.append("")

    # E3 Performance
    lines.append("## 3. E3 Performance Comparison (Mean ± SD [95% t-CI])")
    e3 = summary["e3_perf"]
    if e3["status"] != "present":
        lines.append(f"- `perf_raw.csv`: `{e3['status']}`")
    elif not e3.get("groups"):
        lines.append("- `perf_raw.csv`: empty")
    else:
        lines.append(f"- Warmup rows excluded from stats: `{e3['warmup_rows_excluded']}`")
        lines.append("")
        lines.append(
            "| Experiment | Workload | Metric (Unit) | Config | n | Median | Mean ± SD [95% CI] | Ratio vs Baseline | Retention % |"
        )
        lines.append(
            "| :--- | :--- | :--- | :--- | ---: | ---: | :--- | ---: | ---: |"
        )
        for grp in e3["groups"]:
            for cfg, st in grp["configs"].items():
                ratio_s = (
                    f"{st['overhead_ratio']:.3f}x"
                    if st.get("overhead_ratio") is not None
                    else "N/A"
                )
                if st.get("paired_n") is not None:
                    ratio_s += f" (paired rounds n={st['paired_n']})"
                ret_s = (
                    f"{st['retention_pct']:.2f}%"
                    if st.get("retention_pct") is not None
                    else "N/A"
                )
                lines.append(
                    f"| `{grp['experiment']}` | `{grp['workload']}` | `{grp['metric']}` ({grp['unit']}) | "
                    f"`{cfg}` | {st['n']} | {_fmt_num(st['median'])} | {_fmt_ci(st)} | {ratio_s} | {ret_s} |"
                )
    lines.append("")

    for config, counts in sorted(summary.get("cp_50_recovery", {}).items()):
        lines.append(
            f"- Independent cp-50 recovery, `{config}`: "
            f"{counts['verified']}/{counts['attempts']} matched all 4096 bytes, "
            f"{counts['errors']} errors."
        )
    lines.append("")

    # E4 Storage
    lines.append("## 4. E4 Storage & Deduplication Metrics")
    e4 = summary["e4_storage"]
    if e4["status"] != "present":
        lines.append(f"- `storage_metrics.csv`: `{e4['status']}`")
    elif not e4.get("entries"):
        lines.append("- `storage_metrics.csv`: empty")
    else:
        lines.append("Seed-inclusive total and incremental savings use CAS file lengths. "
                     "Allocated disk bytes include block rounding. Missing baselines or zero "
                     "denominators omit the corresponding rate. Unqualified ratios in legacy "
                     "CSVs without seed data use writes alone.")
        for entry in e4["entries"]:
            lines.append(f"### Workload: `{entry['workload']}` (`{entry['config']}`)")
            lines.append("| Category | Metric (Unit) | n | Median | Mean ± SD [95% CI] |")
            lines.append("| :--- | :--- | ---: | ---: | :--- |")
            for m_name, st in entry["raw_metrics"].items():
                lines.append(
                    f"| raw | `{m_name}` ({st['unit']}) | {st['n']} | {_fmt_num(st['median'])} | {_fmt_ci(st)} |"
                )
            for m_name, st in entry["derived_metrics"].items():
                lines.append(
                    f"| derived | `{m_name}` ({st['unit']}) | {st['n']} | {_fmt_num(st['median'])} | {_fmt_ci(st)} |"
                )
            lines.append("")

    # E6 Scaling
    lines.append("## 5. E6 Scaling Benchmarks")
    e6 = summary["e6_scaling"]
    if e6["status"] != "present":
        lines.append(f"- `scaling_raw.csv`: `{e6['status']}`")
    elif not e6.get("entries"):
        lines.append("- `scaling_raw.csv`: empty")
    else:
        lines.append("| Dimension | Tier | Metric (Unit) | n | Mean ± SD [95% CI] |")
        lines.append("| :--- | ---: | :--- | ---: | :--- |")
        for item in e6["entries"]:
            lines.append(
                f"| `{item['dimension']}` | `{item['tier']}` | `{item['metric']}` ({item['unit']}) | "
                f"{item['n']} | {_fmt_ci(item)} |"
            )
    lines.append("")

    meta_sec = summary.get("metadata_cache")
    shadow_sec = summary.get("shadow_git")
    has_meta = isinstance(meta_sec, dict) and meta_sec.get("status") == "present"
    has_shadow = isinstance(shadow_sec, dict) and shadow_sec.get("status") == "present"
    if has_meta or has_shadow:
        lines.append("## 6. Course Design Multi-Baseline Comparisons (Table 4)")
        lines.append("")
        if has_meta:
            assert isinstance(meta_sec, dict)
            lines.append("### 6.1 FUSE Metadata Attribute Cache (`--attr-ttl-ms 0` vs `1000`)")
            files_desc = meta_sec.get("files") if meta_sec.get("files") is not None else "N/A"
            runs_desc = meta_sec["planned_rounds"] or "unknown"
            if meta_sec["headline_allowed"]:
                lines.append(f"- Tracked Files: `{files_desc}`, Measured Runs: `{runs_desc}`")
            else:
                lines.append(f"- Tracked Files: `{files_desc}`, Planned Runs: `{runs_desc}`")
                done = ", ".join(f"`{mode}`={n}" for mode, n in meta_sec["completed_rounds"].items())
                lines.append(
                    f"- **INCOMPLETE DATA**. Completed rounds: {done}. "
                    f"TTL 0 and 1000 share {meta_sec['paired_round_count']} complete rounds. "
                    "Performance ratios withheld."
                )
                if meta_sec["duplicate_rounds"]:
                    lines.append(f"- Duplicate round IDs (last measurement retained): "
                                 f"`{json.dumps(meta_sec['duplicate_rounds'])}`")
                if meta_sec["invalid_rows"]:
                    lines.append(f"- Invalid rows by mode: `{json.dumps(meta_sec['invalid_rows'])}`")
            cmp_git = (meta_sec.get("comparisons") or {}).get("git_ms") or {}
            cmp_stat = (meta_sec.get("comparisons") or {}).get("stat_ms") or {}
            if cmp_git.get("speedup_mean") is not None or cmp_stat.get("speedup_mean") is not None:
                git_sp = (
                    f"{cmp_git['speedup_mean']:.2f}x ({cmp_git['latency_reduction_pct']:.2f}% reduction)"
                    if cmp_git.get("speedup_mean") is not None
                    and cmp_git.get("latency_reduction_pct") is not None
                    else "N/A"
                )
                stat_sp = (
                    f"{cmp_stat['speedup_mean']:.2f}x ({cmp_stat['latency_reduction_pct']:.2f}% reduction)"
                    if cmp_stat.get("speedup_mean") is not None
                    and cmp_stat.get("latency_reduction_pct") is not None
                    else "N/A"
                )
                lines.append(
                    f"- **TTL 0 -> 1000 Speedup (Mean)**: `git status` **{git_sp}**; batch `stat` **{stat_sp}**"
                )
            lines.append("")
            lines.append(
                "| Mode (Table 4 Group) | Metric (Unit) | n | Median | Mean ± SD [95% CI] | Ratio vs ext4 | Speedup vs TTL=0 |"
            )
            lines.append(
                "| :--- | :--- | ---: | ---: | :--- | ---: | ---: |"
            )
            for mode_key, mode_data in (meta_sec.get("modes") or {}).items():
                label = mode_data.get("label") or mode_key
                for metric_key, metric_label in (
                    ("git_ms", "git_status_ms"),
                    ("stat_ms", "batch_stat_ms"),
                ):
                    st = mode_data.get(metric_key) or {}
                    ratio_ext4 = (
                        f"{st['overhead_ratio_vs_ext4']:.2f}x"
                        if st.get("overhead_ratio_vs_ext4") is not None
                        else "N/A"
                    )
                    sp_ttl0 = (
                        f"{st['speedup_vs_ttl0']:.2f}x"
                        if st.get("speedup_vs_ttl0") is not None
                        else "N/A"
                    )
                    lines.append(
                        f"| `{mode_key}` ({label}) | `{metric_label}` (ms) | {st.get('n', 0)} | "
                        f"{_fmt_num(st.get('median'))} | {_fmt_ci(st)} | {ratio_ext4} | {sp_ttl0} |"
                    )
            lines.append("")

        if has_shadow:
            assert isinstance(shadow_sec, dict)
            lines.append(
                "### 6.2 Shadow Git + `inotify` Async Baseline vs EpochFS (Table 4)"
            )
            comp = shadow_sec.get("comparison") or {}
            runs_str = f"runs={shadow_sec.get('runs', 1)}, warmups_excluded={shadow_sec.get('warmups_excluded', 0)}"
            if shadow_sec.get("files") is not None:
                runs_str += f", files={shadow_sec['files']}, saves={shadow_sec.get('saves', 'N/A')}"
            lines.append(f"- Trial Config: `{runs_str}`")
            if comp.get("checkpoint_speedup") is not None:
                lines.append(
                    f"- **Checkpoint Latency Ratio (Shadow Git / EpochFS)**: **{comp['checkpoint_speedup']:.2f}x**"
                )
            if comp.get("save_total_speedup") is not None:
                lines.append(
                    f"- **Burst Save + Drain Ratio (Shadow Git / EpochFS)**: **{comp['save_total_speedup']:.2f}x**"
                )
            lines.append("")
            lines.append(
                "| System (Table 4 Group) | Checkpoint Latency (ms) | Burst Save Latency (ms) | Async Drain Backlog (ms) | Initial Metadata/Repo (bytes) | After-Saves Metadata/Repo (bytes) |"
            )
            lines.append(
                "| :--- | :--- | :--- | :--- | :--- | :--- |"
            )
            for sys_key in ("shadow", "epochfs"):
                sys_d = (shadow_sec.get("systems") or {}).get(sys_key)
                if not sys_d:
                    continue
                cp_s = _fmt_ci(sys_d["checkpoint_ms"]) if sys_d.get("checkpoint_ms") else "N/A"
                sv_s = _fmt_ci(sys_d["save_ms"]) if sys_d.get("save_ms") else "N/A"
                dr_s = (
                    _fmt_ci(sys_d["save_drain_ms"])
                    if sys_d.get("save_drain_ms")
                    else ("0.000 (sync)" if sys_key == "epochfs" else "N/A")
                )
                ib_s = _fmt_ci(sys_d["initial_bytes"], digits=1) if sys_d.get("initial_bytes") else "N/A"
                ab_s = _fmt_ci(sys_d["after_saves_bytes"], digits=1) if sys_d.get("after_saves_bytes") else "N/A"
                lines.append(
                    f"| `{sys_d['label']}` | {cp_s} | {sv_s} | {dr_s} | {ib_s} | {ab_s} |"
                )
            lines.append("")
            lines.append(
                "| System (Table 4 Group) | Race Rounds | False Fresh | False Fresh Rate | Written Versions | Missed Versions | Missed Version Rate | Late Reads | Read Drift | Missing Claims |"
            )
            lines.append(
                "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
            )
            for sys_key in ("shadow", "epochfs"):
                sys_d = (shadow_sec.get("systems") or {}).get(sys_key)
                if not sys_d:
                    continue
                ff_rate = (
                    f"{sys_d['false_fresh_rate_pct']:.2f}%"
                    if sys_d.get("false_fresh_rate_pct") is not None
                    else "N/A"
                )
                mv_rate = (
                    f"{sys_d['missed_version_rate_pct']:.2f}%"
                    if sys_d.get("missed_version_rate_pct") is not None
                    else "N/A"
                )
                lines.append(
                    f"| `{sys_d['label']}` | {sys_d['rounds']} | {sys_d['false_fresh']} | **{ff_rate}** | "
                    f"{sys_d['written_versions']} | {sys_d['missed_versions']} | **{mv_rate}** | "
                    f"{sys_d['late_reads']} | {sys_d['read_drift']} | {sys_d['missing_claims']} |"
                )
            lines.append("")

    return "\n".join(lines)


def write_reports(input_dir: Path, output_dir: Path | None = None) -> tuple[Path, Path]:
    in_dir = Path(input_dir)
    if not in_dir.is_dir():
        raise FileNotFoundError(f"input directory does not exist: {in_dir}")
    out_dir = (
        Path(output_dir)
        if output_dir is not None
        else Path(__file__).resolve().parent.parent / "eval" / "reports" / in_dir.name
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = build_summary(in_dir)
    json_path = out_dir / "summary.json"
    md_path = out_dir / "summary.md"
    json_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    md_path.write_text(render_markdown(summary), encoding="utf-8")
    return json_path, md_path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compute EpochFS evaluation statistics and render summary.{json,md}."
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Input raw results directory (e.g. eval/raw_results/<run_id>)",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Output report directory (default: eval/reports/<run_id>)",
    )
    args = parser.parse_args(argv)
    json_path, md_path = write_reports(
        Path(args.input),
        Path(args.output) if args.output is not None else None,
    )
    print(f"Wrote {json_path} and {md_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
