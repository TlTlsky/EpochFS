"""Window metrics aggregator for coalesced workspace events."""

from dataclasses import dataclass
from typing import Iterable


@dataclass(frozen=True)
class WindowMetrics:
    """Aggregated write counts and coalescing ratio for a window."""

    raw_ops: int
    recorded_events: int
    total_bytes: int
    coalescing_ratio: float


def aggregate_window_metrics(op_sizes: Iterable[int], recorded_events: int) -> WindowMetrics:
    """Aggregate raw operation byte sizes against recorded event count."""
    sizes = list(op_sizes)
    if any(size < 0 for size in sizes):
        raise ValueError("operation size must be non-negative")
    if recorded_events < 0:
        raise ValueError("recorded_events must be non-negative")
    raw_ops = len(sizes)
    total_bytes = sum(sizes)
    ratio = (raw_ops / recorded_events) if recorded_events > 0 else 0.0
    return WindowMetrics(
        raw_ops=raw_ops,
        recorded_events=recorded_events,
        total_bytes=total_bytes,
        coalescing_ratio=ratio,
    )
