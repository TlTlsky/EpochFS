# Shared Audit Notes

- Baseline repo contains 12 source files (6 Python + 6 Rust) and 8 unit tests (6 pass, 2 fail).
- `TC-FAIL-1`: `py_audit/shared_core.py::has_quorum` off-by-one boundary at `ack_count == required`.
- `TC-FAIL-2`: `src/quota.rs::within_coalesce_window` off-by-one boundary at `delta_ms == window_ms`.
