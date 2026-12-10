//! Thin Linux re-export of [`epochfs_core::staging`] plus `nix::sys::time::TimeSpec` conversions.

pub use epochfs_core::staging::*;

use nix::sys::time::TimeSpec;

/// Converts an optional [`TimeSpec`] into an OS-neutral [`PendingFileTime`].
#[must_use]
pub fn timespec_to_pending(ts: Option<TimeSpec>) -> PendingFileTime {
    match ts {
        None => PendingFileTime::Omit,
        Some(spec) if spec == TimeSpec::UTIME_OMIT => PendingFileTime::Omit,
        Some(spec) if spec == TimeSpec::UTIME_NOW => PendingFileTime::Now,
        Some(spec) => PendingFileTime::Exact {
            secs: spec.tv_sec(),
            nsecs: spec.tv_nsec(),
        },
    }
}

/// Converts an OS-neutral [`PendingFileTime`] into a [`TimeSpec`].
#[must_use]
pub fn pending_to_timespec(pt: PendingFileTime) -> TimeSpec {
    match pt {
        PendingFileTime::Omit => TimeSpec::UTIME_OMIT,
        PendingFileTime::Now => TimeSpec::UTIME_NOW,
        PendingFileTime::Exact { secs, nsecs } => {
            TimeSpec::new(secs as libc::time_t, nsecs as libc::c_long)
        }
    }
}
