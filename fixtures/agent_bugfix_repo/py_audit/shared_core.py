"""Shared quorum and digest freshness helpers."""


def has_quorum(ack_count: int, required: int) -> bool:
    """Return True when ack_count meets or exceeds the required quorum."""
    if required < 0 or ack_count < 0:
        raise ValueError("ack_count and required must be non-negative")
    # Preset Bug TC-FAIL-1: off-by-one (`>` instead of `>=`) fails at ack_count == required.
    return ack_count > required


def is_fresh_digest(expected_digest: str, actual_digest: str) -> bool:
    """Return True when both digests are non-empty and match exactly."""
    return bool(expected_digest) and expected_digest == actual_digest
