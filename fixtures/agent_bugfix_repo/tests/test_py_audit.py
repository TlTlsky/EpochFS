"""Unit tests for py_audit (4 tests: 3 pass + 1 preset bug TC-FAIL-1)."""

from py_audit import (
    aggregate_window_metrics,
    classify_policy_path,
    has_quorum,
    is_threshold_exceeded,
    parse_event_line,
    validate_session_claim,
)


def test_tc_fail_1_quorum_exact_threshold() -> None:
    """TC-FAIL-1: exact quorum threshold ack_count == required must satisfy quorum."""
    assert has_quorum(3, 2) is True
    assert has_quorum(2, 2) is True
    eval_res = validate_session_claim(
        session_id="agy-s1",
        ack_count=2,
        required_quorum=2,
        bound_digests={"config.toml": "abc123"},
        current_digests={"config.toml": "abc123"},
    )
    assert eval_res.quorum_met is True
    assert eval_res.fresh is True


def test_module_b_window_aggregator() -> None:
    """Window metrics aggregator computes byte totals and coalescing ratio."""
    metrics = aggregate_window_metrics([128, 256, 128], recorded_events=1)
    assert metrics.raw_ops == 3
    assert metrics.recorded_events == 1
    assert metrics.total_bytes == 512
    assert metrics.coalescing_ratio == 3.0


def test_parser_event_record() -> None:
    """Event record parser extracts sequence, operation, actor, session, and path."""
    rec = parse_event_line("42 | Write | agent:antigravity | agy-s1 | py_audit/shared_core.py")
    assert rec.seq == 42
    assert rec.op == "Write"
    assert rec.actor == "agent:antigravity"
    assert rec.session == "agy-s1"
    assert rec.rel_path == "py_audit/shared_core.py"


def test_policy_ignore_and_secret_rules() -> None:
    """Policy path classifier handles .git, secret:, bypass, and tracked files."""
    rules = ["**/target/**", "**/__pycache__/**", "secret:*.secret"]
    assert classify_policy_path(".git/HEAD", rules) == "git"
    assert classify_policy_path("keys/api.secret", rules) == "secret"
    assert classify_policy_path("target/debug/epochfs", rules) == "bypass"
    assert classify_policy_path("py_audit/shared_core.py", rules) == "tracked"
    assert is_threshold_exceeded(2048, 1024) is True
    assert is_threshold_exceeded(1024, 1024) is False
