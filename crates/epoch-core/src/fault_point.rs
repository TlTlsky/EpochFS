//! Fault injection hooks gated exclusively on `EPOCH_FAULT_POINT` (`H-04`).

use std::cell::RefCell;

use crate::types::{EpochError, EpochResult};

/// Canonical environment variable name for deterministic fault injection (`H-04`).
pub const FAULT_ENV_VAR: &str = "EPOCH_FAULT_POINT";

/// Alias preserved for compatibility with M1 compile stubs.
pub const FAULT_POINT_ENV: &str = FAULT_ENV_VAR;

thread_local! {
    /// Per-thread override used by deterministic parallel unit tests to avoid racing
    /// on process-wide `std::env::set_var`.
    /// - `None`: no override; read `EPOCH_FAULT_POINT` from process environment.
    /// - `Some(None)`: override active fault points to empty (disabled for this thread).
    /// - `Some(Some(spec))`: override active fault points with `spec`.
    static THREAD_FAULT_OVERRIDE: RefCell<Option<Option<String>>> = const { RefCell::new(None) };
}

/// RAII guard restoring the previous thread-local fault-point override on drop.
#[derive(Debug)]
pub struct ScopedFaultPoint {
    prev: Option<Option<String>>,
}

impl ScopedFaultPoint {
    /// Enables one or more comma-separated fault points on the current thread until dropped.
    pub fn set(points: impl Into<String>) -> Self {
        let next = Some(Some(points.into()));
        let prev = THREAD_FAULT_OVERRIDE.with(|cell| cell.replace(next));
        Self { prev }
    }

    /// Disables all fault points on the current thread (masking `EPOCH_FAULT_POINT`) until dropped.
    pub fn clear() -> Self {
        let next = Some(None);
        let prev = THREAD_FAULT_OVERRIDE.with(|cell| cell.replace(next));
        Self { prev }
    }
}

impl Drop for ScopedFaultPoint {
    fn drop(&mut self) {
        let prev = self.prev.take();
        THREAD_FAULT_OVERRIDE.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

/// Runs `f` with the given fault point spec active on the current thread.
pub fn with_fault_point<T>(points: impl Into<String>, f: impl FnOnce() -> T) -> T {
    let _guard = ScopedFaultPoint::set(points);
    f()
}

fn matches_spec(spec: &str, point_name: &str) -> bool {
    if point_name.is_empty() {
        return false;
    }
    spec.split(',')
        .map(str::trim)
        .any(|entry| !entry.is_empty() && entry == point_name)
}

/// Checks whether `point_name` is active via thread-local override or `EPOCH_FAULT_POINT`.
pub fn check(point_name: &str) -> EpochResult<()> {
    let override_val = THREAD_FAULT_OVERRIDE.with(|cell| cell.borrow().clone());
    match override_val {
        Some(Some(spec)) => {
            if matches_spec(&spec, point_name) {
                tracing::warn!(
                    fault_point = point_name,
                    source = "thread_override",
                    "triggering configured EPOCH_FAULT_POINT"
                );
                return Err(EpochError::FaultInjected(point_name.to_owned()));
            }
            return Ok(());
        }
        Some(None) => return Ok(()),
        None => {}
    }

    if let Ok(active) = std::env::var(FAULT_ENV_VAR) {
        if matches_spec(&active, point_name) {
            tracing::warn!(
                fault_point = point_name,
                source = "env",
                "triggering configured EPOCH_FAULT_POINT"
            );
            return Err(EpochError::FaultInjected(point_name.to_owned()));
        }
    }

    Ok(())
}

/// Alias for `check` preserved for stub callers.
pub fn check_fault_point(point: &str) -> EpochResult<()> {
    check(point)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_env_var_name_is_canonical_h04() {
        assert_eq!(FAULT_ENV_VAR, "EPOCH_FAULT_POINT");
    }

    #[test]
    fn thread_local_override_supports_exact_and_comma_separated_points() {
        let _clear = ScopedFaultPoint::clear();
        assert!(check("wal_before_commit").is_ok());

        {
            let _g1 = ScopedFaultPoint::set("wal_before_commit");
            let err = check("wal_before_commit").unwrap_err();
            assert!(matches!(err, EpochError::FaultInjected(ref p) if p == "wal_before_commit"));
            assert!(check("wal_before_knowledge_invalidate").is_ok());
            assert!(check("wal_before").is_ok());

            {
                let _g2 =
                    ScopedFaultPoint::set("cas_before_rename, wal_before_knowledge_invalidate");
                assert!(check("cas_before_rename").is_err());
                assert!(check("wal_before_knowledge_invalidate").is_err());
                assert!(check("wal_before_commit").is_ok());
            }

            // Dropping inner guard restores outer override.
            assert!(check("wal_before_commit").is_err());
            assert!(check("cas_before_rename").is_ok());
        }

        // Dropping _g1 restores _clear.
        assert!(check("wal_before_commit").is_ok());
    }

    #[test]
    fn with_fault_point_helper_scopes_fault_cleanly() {
        let _clear = ScopedFaultPoint::clear();
        let res = with_fault_point("a, b", || check("b"));
        assert!(matches!(res, Err(EpochError::FaultInjected(ref p)) if p == "b"));
        assert!(check("b").is_ok());
    }
}
