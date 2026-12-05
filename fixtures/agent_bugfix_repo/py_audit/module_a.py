"""Session claim quorum and ReadSet freshness validator."""

from dataclasses import dataclass
from typing import Mapping

from py_audit.shared_core import has_quorum, is_fresh_digest


@dataclass(frozen=True)
class ClaimEvaluation:
    """Result of validating a session claim against quorum and digest state."""

    session_id: str
    quorum_met: bool
    fresh: bool
    stale_paths: tuple[str, ...]


def validate_session_claim(
    session_id: str,
    ack_count: int,
    required_quorum: int,
    bound_digests: Mapping[str, str],
    current_digests: Mapping[str, str],
) -> ClaimEvaluation:
    """Validate quorum and ReadSet freshness for a session claim."""
    if not session_id:
        raise ValueError("session_id must not be empty")
    quorum_met = has_quorum(ack_count, required_quorum)
    stale_paths = tuple(
        sorted(
            path
            for path, expected in bound_digests.items()
            if not is_fresh_digest(expected, current_digests.get(path, ""))
        )
    )
    return ClaimEvaluation(
        session_id=session_id,
        quorum_met=quorum_met,
        fresh=len(stale_paths) == 0,
        stale_paths=stale_paths,
    )
