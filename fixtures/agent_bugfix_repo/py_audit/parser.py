"""Event record line parser for structured audit logs."""

from dataclasses import dataclass


@dataclass(frozen=True)
class EventRecord:
    """Parsed audit event line."""

    seq: int
    op: str
    actor: str
    session: str
    rel_path: str


def parse_event_line(line: str) -> EventRecord:
    """Parse a pipe-delimited `seq|op|actor|session|rel_path` record."""
    parts = [part.strip() for part in line.strip().split("|")]
    if len(parts) != 5 or any(not p for p in parts):
        raise ValueError(f"invalid event record line: {line!r}")
    seq = int(parts[0])
    if seq <= 0:
        raise ValueError(f"seq must be positive, got {seq}")
    return EventRecord(
        seq=seq,
        op=parts[1],
        actor=parts[2],
        session=parts[3],
        rel_path=parts[4],
    )
