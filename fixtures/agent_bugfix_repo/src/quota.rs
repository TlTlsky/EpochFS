//! Coalesce window and quota boundary helpers.

/// Returns `true` when `delta_ms` falls within the inclusive `window_ms` coalesce window.
#[must_use]
pub fn within_coalesce_window(delta_ms: u64, window_ms: u64) -> bool {
    // Preset Bug TC-FAIL-2: off-by-one (`<` instead of `<=`) fails at delta_ms == window_ms.
    delta_ms < window_ms
}

/// Returns `true` when `total_bytes` fits within `quota_bytes` inclusively.
#[must_use]
pub fn within_storage_quota(total_bytes: u64, quota_bytes: u64) -> bool {
    total_bytes <= quota_bytes
}
