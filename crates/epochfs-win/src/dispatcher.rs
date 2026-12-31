//! WinFsp `FileSystemInterface`-shaped dispatcher (`WinFsDispatcher`) mapping Windows path-based
//! callbacks, share-mode checks (`FILE_SHARE_*`), and delete-pending semantics onto
//! [`epochfs_core::intercept::ViewSessionCore`].

use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use epochfs_core::intercept::{
    SetattrSpec, SharedInterceptRuntime, VfsAttr, VfsEntryKind, VfsErrno, ViewSessionCore, errno,
    open_flags,
};
use epochfs_core::model::RelPath;
use epochfs_core::platform::AttributedIdentity;
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::staging::PendingFileTime;

use crate::path::{
    NormalizedWinPath, WinPathError, WinPathOptions, fold_case, normalize_win_rel_path,
};

/// Portable Windows `NTSTATUS` code (`i32`, matching `windows_sys::Win32::Foundation::NTSTATUS`).
pub type NtStatus = i32;

/// Result alias for WinFsp-shaped dispatcher callbacks.
pub type WinResult<T> = std::result::Result<T, NtStatus>;

/// Standard NTSTATUS constants used by WinFsp filesystem callbacks.
pub mod ntstatus {
    use super::NtStatus;

    pub const STATUS_SUCCESS: NtStatus = 0;
    pub const STATUS_END_OF_FILE: NtStatus = 0xC000_0011_u32 as i32;
    pub const STATUS_INVALID_HANDLE: NtStatus = 0xC000_0008_u32 as i32;
    pub const STATUS_INVALID_PARAMETER: NtStatus = 0xC000_000D_u32 as i32;
    pub const STATUS_NOT_IMPLEMENTED: NtStatus = 0xC000_0002_u32 as i32;
    pub const STATUS_ACCESS_DENIED: NtStatus = 0xC000_0022_u32 as i32;
    pub const STATUS_OBJECT_NAME_INVALID: NtStatus = 0xC000_0033_u32 as i32;
    pub const STATUS_OBJECT_NAME_NOT_FOUND: NtStatus = 0xC000_0034_u32 as i32;
    pub const STATUS_OBJECT_NAME_COLLISION: NtStatus = 0xC000_0035_u32 as i32;
    pub const STATUS_OBJECT_PATH_NOT_FOUND: NtStatus = 0xC000_003A_u32 as i32;
    pub const STATUS_SHARING_VIOLATION: NtStatus = 0xC000_0043_u32 as i32;
    pub const STATUS_DELETE_PENDING: NtStatus = 0xC000_0056_u32 as i32;
    pub const STATUS_NOT_SUPPORTED: NtStatus = 0xC000_00BB_u32 as i32;
    pub const STATUS_FILE_IS_A_DIRECTORY: NtStatus = 0xC000_00BA_u32 as i32;
    pub const STATUS_NOT_A_DIRECTORY: NtStatus = 0xC000_0103_u32 as i32;
    pub const STATUS_DIRECTORY_NOT_EMPTY: NtStatus = 0xC000_0101_u32 as i32;
    pub const STATUS_CANNOT_DELETE: NtStatus = 0xC000_0121_u32 as i32;
    pub const STATUS_FILE_CLOSED: NtStatus = 0xC000_0128_u32 as i32;
    pub const STATUS_DISK_FULL: NtStatus = 0xC000_007F_u32 as i32;
    pub const STATUS_MEDIA_WRITE_PROTECTED: NtStatus = 0xC000_00A2_u32 as i32;
    pub const STATUS_IO_DEVICE_ERROR: NtStatus = 0xC000_0185_u32 as i32;
    pub const STATUS_RETRY: NtStatus = 0xC000_022D_u32 as i32;
}

/// Windows `FILE_SHARE_*` constants.
pub mod share_mode {
    pub const FILE_SHARE_NONE: u32 = 0x0000_0000;
    pub const FILE_SHARE_READ: u32 = 0x0000_0001;
    pub const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    pub const FILE_SHARE_DELETE: u32 = 0x0000_0004;
    pub const FILE_SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
}

/// Windows `ACCESS_MASK` flags relevant to share checks and open mode mapping.
pub mod access_mask {
    pub const FILE_READ_DATA: u32 = 0x0000_0001;
    pub const FILE_WRITE_DATA: u32 = 0x0000_0002;
    pub const FILE_APPEND_DATA: u32 = 0x0000_0004;
    pub const FILE_EXECUTE: u32 = 0x0000_0020;
    pub const FILE_READ_ATTRIBUTES: u32 = 0x0000_0080;
    pub const FILE_WRITE_ATTRIBUTES: u32 = 0x0000_0100;
    pub const DELETE: u32 = 0x0001_0000;
    pub const GENERIC_ALL: u32 = 0x1000_0000;
    pub const GENERIC_EXECUTE: u32 = 0x2000_0000;
    pub const GENERIC_WRITE: u32 = 0x4000_0000;
    pub const GENERIC_READ: u32 = 0x8000_0000;
}

/// Windows `CreateOptions` and `FileAttributes` constants.
pub mod create_options {
    pub const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
    pub const FILE_NON_DIRECTORY_FILE: u32 = 0x0000_0040;
    pub const FILE_DELETE_ON_CLOSE: u32 = 0x0000_1000;

    pub const FILE_ATTRIBUTE_READONLY: u32 = 0x0000_0001;
    pub const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0000_0010;
    pub const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x0000_0020;
    pub const FILE_ATTRIBUTE_NORMAL: u32 = 0x0000_0080;
    pub const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;

    pub const FSP_CLEANUP_DELETE: u32 = 0x0000_0001;
    pub const FSP_CLEANUP_SET_ALLOCATION_SIZE: u32 = 0x0000_0002;
}

/// Windows NT `CreateDisposition` values passed to `Create`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateDisposition {
    Supersede,
    Open,
    Create,
    OpenIf,
    Overwrite,
    OverwriteIf,
}

/// Caller identity context attached to a WinFsp request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WinCallerContext {
    pub pid: u32,
    pub uid: u32,
}

impl WinCallerContext {
    /// Creates a [`WinCallerContext`] for `pid` (with `uid = 0` on Windows).
    #[must_use]
    pub const fn new(pid: u32) -> Self {
        Self { pid, uid: 0 }
    }
}

/// Windows `FSP_FSCTL_FILE_INFO` equivalent returned by `Open`, `Create`, `GetFileInfo`,
/// `SetBasicInfo`, `SetFileSize`, and `ReadDirectory`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinFileInfo {
    pub file_attributes: u32,
    pub reparse_tag: u32,
    pub allocation_size: u64,
    pub file_size: u64,
    pub creation_time: u64,
    pub last_access_time: u64,
    pub last_write_time: u64,
    pub change_time: u64,
    pub index_number: u64,
}

/// Directory entry returned by [`WinFsDispatcher::read_directory`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinDirEntry {
    pub file_name: String,
    pub file_info: WinFileInfo,
}

/// Result returned by [`WinFsDispatcher::open`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinOpenResult {
    pub fh: u64,
    pub is_directory: bool,
    pub file_info: WinFileInfo,
}

/// Result returned by [`WinFsDispatcher::create`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WinCreateResult {
    pub fh: u64,
    pub is_directory: bool,
    pub opened_existing: bool,
    pub file_info: WinFileInfo,
}

/// Maps a [`VfsErrno`] from `epochfs-core` to a Windows [`NtStatus`].
#[must_use]
pub fn errno_to_ntstatus(err: VfsErrno) -> NtStatus {
    if err == 0 {
        return ntstatus::STATUS_SUCCESS;
    }
    if err == errno::ENOENT {
        ntstatus::STATUS_OBJECT_NAME_NOT_FOUND
    } else if err == errno::EEXIST {
        ntstatus::STATUS_OBJECT_NAME_COLLISION
    } else if err == errno::EACCES || err == errno::EPERM {
        ntstatus::STATUS_ACCESS_DENIED
    } else if err == errno::EISDIR {
        ntstatus::STATUS_FILE_IS_A_DIRECTORY
    } else if err == errno::ENOTDIR {
        ntstatus::STATUS_NOT_A_DIRECTORY
    } else if err == errno::ENOTEMPTY {
        ntstatus::STATUS_DIRECTORY_NOT_EMPTY
    } else if err == errno::EINVAL {
        ntstatus::STATUS_INVALID_PARAMETER
    } else if err == errno::EBADF {
        ntstatus::STATUS_INVALID_HANDLE
    } else if err == errno::ESTALE {
        ntstatus::STATUS_FILE_CLOSED
    } else if err == errno::ENOSYS || err == errno::EOPNOTSUPP {
        ntstatus::STATUS_NOT_SUPPORTED
    } else if err == errno::EROFS {
        ntstatus::STATUS_MEDIA_WRITE_PROTECTED
    } else if err == errno::ENOSPC || err == errno::EDQUOT {
        ntstatus::STATUS_DISK_FULL
    } else {
        ntstatus::STATUS_IO_DEVICE_ERROR
    }
}

fn path_err_to_ntstatus(err: WinPathError) -> NtStatus {
    match err {
        WinPathError::CaseCollision { .. } => ntstatus::STATUS_OBJECT_NAME_COLLISION,
        WinPathError::RootNotAllowed => ntstatus::STATUS_INVALID_PARAMETER,
        _ => ntstatus::STATUS_OBJECT_NAME_INVALID,
    }
}

const WINDOWS_EPOCH_DIFF_SECS: u64 = 11_644_473_600;

fn system_time_to_filetime(st: SystemTime) -> u64 {
    let dur = st.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO);
    let secs = dur.as_secs().saturating_add(WINDOWS_EPOCH_DIFF_SECS);
    secs.saturating_mul(10_000_000)
        .saturating_add(u64::from(dur.subsec_nanos()) / 100)
}

fn filetime_to_pending(ft: Option<u64>) -> PendingFileTime {
    match ft {
        None | Some(0) => PendingFileTime::Omit,
        Some(u64::MAX) => PendingFileTime::Now,
        Some(raw) => {
            let ticks_since_unix = raw.saturating_sub(WINDOWS_EPOCH_DIFF_SECS * 10_000_000);
            let secs = ticks_since_unix / 10_000_000;
            let nanos = ((ticks_since_unix % 10_000_000) * 100) as u32;
            PendingFileTime::from_system_time(UNIX_EPOCH + Duration::new(secs, nanos))
        }
    }
}

fn vfs_attr_to_win_info(attr: &VfsAttr) -> WinFileInfo {
    let mut attrs = match attr.kind {
        VfsEntryKind::Directory => create_options::FILE_ATTRIBUTE_DIRECTORY,
        VfsEntryKind::Symlink => create_options::FILE_ATTRIBUTE_REPARSE_POINT,
        _ => create_options::FILE_ATTRIBUTE_ARCHIVE,
    };
    if attr.kind != VfsEntryKind::Directory && (attr.perm & 0o200) == 0 {
        attrs |= create_options::FILE_ATTRIBUTE_READONLY;
    }
    let allocation_size = if attr.kind == VfsEntryKind::Directory {
        0
    } else {
        attr.size.div_ceil(4096) * 4096
    };
    WinFileInfo {
        file_attributes: attrs,
        reparse_tag: 0,
        allocation_size,
        file_size: if attr.kind == VfsEntryKind::Directory {
            0
        } else {
            attr.size
        },
        creation_time: system_time_to_filetime(attr.crtime),
        last_access_time: system_time_to_filetime(attr.atime),
        last_write_time: system_time_to_filetime(attr.mtime),
        change_time: system_time_to_filetime(attr.ctime),
        index_number: attr.ino,
    }
}

#[derive(Debug, Clone, Copy)]
struct AccessRequested {
    read: bool,
    write: bool,
    delete: bool,
    append_only: bool,
}

impl AccessRequested {
    fn from_mask(granted_access: u32) -> Self {
        let read = (granted_access
            & (access_mask::FILE_READ_DATA
                | access_mask::FILE_EXECUTE
                | access_mask::GENERIC_READ
                | access_mask::GENERIC_EXECUTE
                | access_mask::GENERIC_ALL))
            != 0;
        let write_data = (granted_access
            & (access_mask::FILE_WRITE_DATA
                | access_mask::GENERIC_WRITE
                | access_mask::GENERIC_ALL))
            != 0;
        let append = (granted_access & access_mask::FILE_APPEND_DATA) != 0;
        let write = write_data || append;
        let delete = (granted_access & access_mask::DELETE) != 0;
        Self {
            read,
            write,
            delete,
            append_only: append && !write_data,
        }
    }

    fn to_posix_flags(self, truncate: bool) -> i32 {
        let mut flags = match (self.read, self.write || truncate) {
            (true, true) => open_flags::O_RDWR,
            (false, true) => open_flags::O_WRONLY,
            _ => open_flags::O_RDONLY,
        };
        if self.append_only && !truncate {
            flags |= open_flags::O_APPEND;
        }
        if truncate {
            flags |= open_flags::O_TRUNC;
        }
        flags
    }
}

#[derive(Debug, Clone, Copy)]
struct SharePolicy {
    read: bool,
    write: bool,
    delete: bool,
}

impl SharePolicy {
    fn from_mask(mask: u32) -> Self {
        Self {
            read: (mask & share_mode::FILE_SHARE_READ) != 0,
            write: (mask & share_mode::FILE_SHARE_WRITE) != 0,
            delete: (mask & share_mode::FILE_SHARE_DELETE) != 0,
        }
    }
}

#[derive(Debug, Clone)]
struct LockHandleSlot {
    id: u64,
    view_id: String,
    access: AccessRequested,
    share: SharePolicy,
    file_delete_on_close: bool,
    /// Opener identity, recorded for `file_delete_on_close` slots.
    delete_identity: Option<AttributedIdentity>,
    dirty: bool,
}

#[derive(Debug, Default)]
struct PathLockEntry {
    handles: Vec<LockHandleSlot>,
    delete_pending: bool,
    /// Who made the entry delete-pending; `None` when not pending or not intercepted.
    delete_requester: Option<AttributedIdentity>,
}

/// Outcome of dropping one handle from the lock table.
#[derive(Debug, Default)]
struct ReleasedLock {
    is_last: bool,
    should_delete: bool,
    /// Requester to attribute the delete to; set only when `is_last && should_delete`.
    delete_requester: Option<AttributedIdentity>,
}

#[derive(Debug, Default)]
struct LockTableInner {
    by_case_key: HashMap<String, PathLockEntry>,
    id_to_key: HashMap<u64, String>,
    next_lock_id: u64,
}

fn key_in_tree(key: &str, prefix: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    key == prefix
        || (key.len() > prefix.len()
            && key.starts_with(prefix)
            && key.as_bytes()[prefix.len()] == b'/')
}

struct AcquireLockSpec<'a> {
    view_id: &'a str,
    case_key: &'a str,
    granted_access: u32,
    share_access: u32,
    file_delete_on_close: bool,
    dirty: bool,
    check_access_override: Option<u32>,
}

/// Thread-safe share-mode (`FILE_SHARE_*`) and delete-pending coordinator shareable across
/// multiple [`WinFsDispatcher`] views backed by the same workspace.
#[derive(Debug, Default)]
pub struct WinLockTable {
    inner: Mutex<LockTableInner>,
}

impl WinLockTable {
    /// Creates an empty [`WinLockTable`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if `case_key` is currently marked delete-pending.
    #[must_use]
    pub fn is_delete_pending(&self, case_key: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .by_case_key
            .get(case_key)
            .is_some_and(|e| e.delete_pending)
    }

    /// Returns `true` if `prefix` or any descendant path under `prefix/...` is marked delete-pending.
    #[must_use]
    pub fn is_tree_delete_pending(&self, prefix: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .by_case_key
            .iter()
            .any(|(k, e)| e.delete_pending && key_in_tree(k, prefix))
    }

    /// Returns `true` if `case_key` currently has any open handles.
    #[must_use]
    pub fn has_any_open(&self, case_key: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .by_case_key
            .get(case_key)
            .is_some_and(|e| !e.handles.is_empty())
    }

    /// Returns `true` if `prefix` or any descendant path under `prefix/...` currently has open handles.
    #[must_use]
    pub fn has_any_open_in_tree(&self, prefix: &str) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .by_case_key
            .iter()
            .any(|(k, e)| !e.handles.is_empty() && key_in_tree(k, prefix))
    }

    fn try_acquire(&self, spec: AcquireLockSpec<'_>) -> WinResult<u64> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .by_case_key
            .get(spec.case_key)
            .is_some_and(|e| e.delete_pending)
        {
            return Err(ntstatus::STATUS_DELETE_PENDING);
        }
        let check_req =
            AccessRequested::from_mask(spec.check_access_override.unwrap_or(spec.granted_access));
        let stored_req = AccessRequested::from_mask(spec.granted_access);
        let new_share = SharePolicy::from_mask(spec.share_access);

        if let Some(entry) = guard.by_case_key.get(spec.case_key) {
            for existing in &entry.handles {
                let conflict = (check_req.read && !existing.share.read)
                    || (check_req.write && !existing.share.write)
                    || (check_req.delete && !existing.share.delete)
                    || (existing.access.read && !new_share.read)
                    || (existing.access.write && !new_share.write)
                    || (existing.access.delete && !new_share.delete);
                if conflict {
                    return Err(ntstatus::STATUS_SHARING_VIOLATION);
                }
            }
        }

        guard.next_lock_id = guard.next_lock_id.wrapping_add(1).max(1);
        let lock_id = guard.next_lock_id;
        let entry = guard
            .by_case_key
            .entry(spec.case_key.to_string())
            .or_default();
        entry.handles.push(LockHandleSlot {
            id: lock_id,
            view_id: spec.view_id.to_string(),
            access: stored_req,
            share: new_share,
            file_delete_on_close: spec.file_delete_on_close,
            delete_identity: None,
            dirty: spec.dirty,
        });
        guard.id_to_key.insert(lock_id, spec.case_key.to_string());
        Ok(lock_id)
    }

    fn set_handle_dirty(&self, lock_id: u64, dirty: bool) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(case_key) = guard.id_to_key.get(&lock_id).cloned() else {
            return;
        };
        if let Some(entry) = guard.by_case_key.get_mut(&case_key)
            && let Some(slot) = entry.handles.iter_mut().find(|h| h.id == lock_id)
        {
            slot.dirty = dirty;
        }
    }

    /// Checks that `prefix` and all open handles in its subtree permit rename (`FILE_SHARE_DELETE`)
    /// and have no active `delete_pending` state.
    pub fn can_rename_tree(&self, prefix: &str) -> WinResult<()> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for (k, entry) in &guard.by_case_key {
            if key_in_tree(k, prefix) {
                if entry.delete_pending {
                    return Err(ntstatus::STATUS_DELETE_PENDING);
                }
                if entry.handles.iter().any(|h| !h.share.delete) {
                    return Err(ntstatus::STATUS_SHARING_VIOLATION);
                }
            }
        }
        Ok(())
    }

    /// Checks that `prefix` can be renamed by `caller_view_id`: enforces `delete_pending` and
    /// `FILE_SHARE_DELETE`, and when renaming a directory (or subtree with open descendants) also
    /// rejects cross-view open handles, open directory handles, and unflushed dirty handles with
    /// `STATUS_SHARING_VIOLATION` so no handle state or write session can be corrupted mid-rename.
    pub fn can_rename_tree_for_view(
        &self,
        prefix: &str,
        caller_view_id: &str,
        is_dir_rename: bool,
    ) -> WinResult<()> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for (k, entry) in &guard.by_case_key {
            if key_in_tree(k, prefix) {
                if entry.delete_pending {
                    return Err(ntstatus::STATUS_DELETE_PENDING);
                }
                let is_descendant = k != prefix;
                for h in &entry.handles {
                    if !h.share.delete {
                        return Err(ntstatus::STATUS_SHARING_VIOLATION);
                    }
                    if (is_dir_rename || is_descendant) && (h.view_id != caller_view_id || h.dirty)
                    {
                        return Err(ntstatus::STATUS_SHARING_VIOLATION);
                    }
                }
            }
        }
        Ok(())
    }

    fn can_delete_by_id(&self, lock_id: u64) -> WinResult<()> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(case_key) = guard.id_to_key.get(&lock_id) else {
            return Err(ntstatus::STATUS_INVALID_HANDLE);
        };
        if let Some(entry) = guard.by_case_key.get(case_key) {
            for h in &entry.handles {
                if h.id != lock_id && !h.share.delete {
                    return Err(ntstatus::STATUS_SHARING_VIOLATION);
                }
            }
        }
        Ok(())
    }

    /// Marks (`delete`) or clears delete-pending state through handle `lock_id`.
    ///
    /// The request that makes the entry pending owns the delete: repeated requests, including the
    /// `FspCleanupDelete` WinFsp raises on whichever handle is cleaned up last, keep the original
    /// requester. Clearing forgets it unless a delete-on-close handle keeps the entry pending.
    fn set_delete_pending_by_id(
        &self,
        lock_id: u64,
        delete: bool,
        requester: Option<AttributedIdentity>,
    ) -> WinResult<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(case_key) = guard.id_to_key.get(&lock_id).cloned() else {
            return Err(ntstatus::STATUS_INVALID_HANDLE);
        };
        let Some(entry) = guard.by_case_key.get_mut(&case_key) else {
            return Err(ntstatus::STATUS_INVALID_HANDLE);
        };
        if delete {
            for h in &entry.handles {
                if h.id != lock_id && !h.share.delete {
                    return Err(ntstatus::STATUS_SHARING_VIOLATION);
                }
            }
            if let Some(slot) = entry.handles.iter_mut().find(|h| h.id == lock_id)
                && slot.file_delete_on_close
                && slot.delete_identity.is_none()
            {
                slot.delete_identity.clone_from(&requester);
            }
            if !entry.delete_pending {
                entry.delete_pending = true;
                entry.delete_requester = requester;
            }
        } else {
            let doc_slot = entry.handles.iter().find(|h| h.file_delete_on_close);
            entry.delete_pending = doc_slot.is_some();
            entry.delete_requester = doc_slot.and_then(|h| h.delete_identity.clone());
        }
        Ok(())
    }

    fn release_handle_by_id(&self, lock_id: u64) -> ReleasedLock {
        let orphan = ReleasedLock {
            is_last: true,
            ..ReleasedLock::default()
        };
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(case_key) = guard.id_to_key.remove(&lock_id) else {
            return orphan;
        };
        let Some(entry) = guard.by_case_key.get_mut(&case_key) else {
            return orphan;
        };
        entry.handles.retain(|h| h.id != lock_id);
        let is_last = entry.handles.is_empty();
        let should_delete = entry.delete_pending;
        let delete_requester = if is_last {
            guard
                .by_case_key
                .remove(&case_key)
                .and_then(|e| e.delete_requester)
        } else {
            None
        };
        ReleasedLock {
            is_last,
            should_delete,
            delete_requester,
        }
    }

    /// Migrates lock entries and handle-ID mappings for `old_key` and all subtree keys
    /// `old_key/...` onto `new_key` / `new_key/...`.
    pub fn rename_tree(&self, old_key: &str, new_key: &str) {
        if old_key == new_key || old_key.is_empty() {
            return;
        }
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let matching_keys: Vec<String> = guard
            .by_case_key
            .keys()
            .filter(|k| key_in_tree(k, old_key))
            .cloned()
            .collect();
        let mut extracted = Vec::with_capacity(matching_keys.len());
        for k in matching_keys {
            if let Some(entry) = guard.by_case_key.remove(&k) {
                let mapped = if k == old_key {
                    new_key.to_string()
                } else {
                    format!("{new_key}{}", &k[old_key.len()..])
                };
                extracted.push((mapped, entry));
            }
        }
        for (mapped_key, old_entry) in extracted {
            for slot in &old_entry.handles {
                guard.id_to_key.insert(slot.id, mapped_key.clone());
            }
            let target = guard.by_case_key.entry(mapped_key).or_default();
            target.handles.extend(old_entry.handles);
            if !target.delete_pending {
                target.delete_requester = old_entry.delete_requester;
            }
            target.delete_pending |= old_entry.delete_pending;
        }
    }
}

#[derive(Debug, Clone)]
struct WinOpenHandleState {
    core_fh: u64,
    ino: u64,
    rel_path: RelPath,
    case_key: String,
    lock_id: u64,
    is_dir: bool,
    dirty: bool,
    #[cfg(windows)]
    posix_flags: i32,
    open_caller: WinCallerContext,
    /// A duplicate handle can be flushed by a different job. Keep the last data writer
    /// separate from the opener used to reopen the handle after a directory rename.
    last_writer: WinCallerContext,
    /// Opener identity, captured at open for handles able to request a delete.
    delete_identity: Option<AttributedIdentity>,
    pending_readonly: bool,
    // Attribute access without data writes maps to a read-only core descriptor.
    attributes_via_inode: bool,
}

/// WinFsp `FileSystemInterface`-shaped dispatcher wrapping [`ViewSessionCore`].
#[derive(Debug)]
pub struct WinFsDispatcher {
    core: ViewSessionCore,
    path_opts: WinPathOptions,
    locks: Arc<WinLockTable>,
    open_handles: HashMap<u64, WinOpenHandleState>,
    next_fh: u64,
}

impl WinFsDispatcher {
    /// Creates a passthrough [`WinFsDispatcher`] rooted at `lower_dir`.
    #[must_use]
    pub fn new(lower_dir: PathBuf) -> Self {
        Self {
            core: ViewSessionCore::new(lower_dir),
            path_opts: WinPathOptions::default(),
            locks: Arc::new(WinLockTable::new()),
            open_handles: HashMap::new(),
            next_fh: 0,
        }
    }

    /// Creates a write-intercepted [`WinFsDispatcher`] bound to `shared` under `view_id`.
    #[must_use]
    pub fn with_shared_runtime(
        shared: Arc<SharedInterceptRuntime>,
        view_id: impl Into<String>,
        path_opts: WinPathOptions,
        locks: Arc<WinLockTable>,
    ) -> Self {
        Self {
            core: ViewSessionCore::with_shared_runtime(shared, view_id),
            path_opts,
            locks,
            open_handles: HashMap::new(),
            next_fh: 0,
        }
    }

    fn alloc_win_fh(&mut self) -> u64 {
        self.next_fh = self.next_fh.wrapping_add(1).max(1);
        while self.open_handles.contains_key(&self.next_fh) {
            self.next_fh = self.next_fh.wrapping_add(1).max(1);
        }
        self.next_fh
    }

    /// Returns this view's identifier.
    #[must_use]
    pub fn view_id(&self) -> &str {
        self.core.view_id()
    }

    /// Returns the configured [`WinPathOptions`].
    #[must_use]
    pub fn path_options(&self) -> WinPathOptions {
        self.path_opts
    }

    /// Returns the shared [`WinLockTable`].
    #[must_use]
    pub fn locks(&self) -> &Arc<WinLockTable> {
        &self.locks
    }

    /// Borrows the underlying [`ViewSessionCore`].
    #[must_use]
    pub fn core(&self) -> &ViewSessionCore {
        &self.core
    }

    /// Mutably borrows the underlying [`ViewSessionCore`].
    pub fn core_mut(&mut self) -> &mut ViewSessionCore {
        &mut self.core
    }

    /// Resolves a single child under `parent_ino`.
    ///
    /// When `path_opts.case_insensitive` is enabled, canonicalizes to the on-disk casing first so
    /// differently-cased lookups (e.g. `Main.rs` vs `main.rs`) map to the same `SharedInodeTable`
    /// inode and preserve on-disk casing across `promote_staged` renames on NTFS.
    fn lookup_child_ino_and_name(
        &mut self,
        parent_ino: u64,
        segment: &str,
    ) -> WinResult<(u64, String)> {
        if !self.path_opts.case_insensitive {
            let attr = self
                .core
                .lookup_op(parent_ino, OsStr::new(segment))
                .map_err(errno_to_ntstatus)?;
            return Ok((attr.ino, segment.to_string()));
        }

        let target_lower = segment.to_lowercase();
        let entries = self
            .core
            .read_dir_entries(parent_ino)
            .map_err(errno_to_ntstatus)?;
        let mut ci_match: Option<String> = None;
        for entry in entries {
            let name_str = entry.name.to_string_lossy();
            if name_str == "." || name_str == ".." {
                continue;
            }
            if name_str == segment {
                let attr = self
                    .core
                    .lookup_op(parent_ino, &entry.name)
                    .map_err(errno_to_ntstatus)?;
                return Ok((attr.ino, name_str.into_owned()));
            }
            if ci_match.is_none() && name_str.to_lowercase() == target_lower {
                ci_match = Some(name_str.into_owned());
            }
        }
        if let Some(actual) = ci_match {
            let attr = self
                .core
                .lookup_op(parent_ino, OsStr::new(&actual))
                .map_err(errno_to_ntstatus)?;
            return Ok((attr.ino, actual));
        }
        Err(ntstatus::STATUS_OBJECT_NAME_NOT_FOUND)
    }

    fn release_ino_pin(&mut self, ino: u64) {
        if ino != ROOT_INODE_ID {
            self.core.forget_op(ino, 1);
        }
    }

    /// Resolves an existing path from `ROOT_INODE_ID`, returning `(ino, canonical_rel)`.
    ///
    /// Leaves a single `nlookup` pin on the returned non-root `ino`; intermediate directory pins
    /// are forgotten before returning.
    fn resolve_existing_path(&mut self, rel: &RelPath) -> WinResult<(u64, RelPath)> {
        if rel.is_root() {
            return Ok((ROOT_INODE_ID, RelPath::root()));
        }
        let segments: Vec<&str> = rel.as_str().split('/').collect();
        let mut cur_ino = ROOT_INODE_ID;
        let mut actual_segments = Vec::with_capacity(segments.len());
        for (idx, seg) in segments.iter().enumerate() {
            let res = self.lookup_child_ino_and_name(cur_ino, seg);
            self.release_ino_pin(cur_ino);
            match res {
                Ok((child_ino, actual_name)) => {
                    cur_ino = child_ino;
                    actual_segments.push(actual_name);
                }
                Err(ntstatus::STATUS_OBJECT_NAME_NOT_FOUND) if idx + 1 < segments.len() => {
                    return Err(ntstatus::STATUS_OBJECT_PATH_NOT_FOUND);
                }
                Err(status) => return Err(status),
            }
        }
        match RelPath::new(&actual_segments.join("/")) {
            Ok(actual_rel) => Ok((cur_ino, actual_rel)),
            Err(_) => {
                self.release_ino_pin(cur_ino);
                Err(ntstatus::STATUS_OBJECT_NAME_INVALID)
            }
        }
    }

    /// Resolves the parent directory inode and leaf name for a non-root `RelPath`.
    ///
    /// Leaves a single `nlookup` pin on a returned non-root parent inode; the caller must release
    /// it via [`Self::release_ino_pin`].
    fn resolve_parent_and_leaf(&mut self, rel: &RelPath) -> WinResult<(u64, String)> {
        if rel.is_root() {
            return Err(ntstatus::STATUS_INVALID_PARAMETER);
        }
        let mut segments: Vec<&str> = rel.as_str().split('/').collect();
        let leaf = segments.pop().ok_or(ntstatus::STATUS_INVALID_PARAMETER)?;
        let mut cur_ino = ROOT_INODE_ID;
        for seg in segments {
            let res = self.lookup_child_ino_and_name(cur_ino, seg);
            self.release_ino_pin(cur_ino);
            let (child_ino, _) = res.map_err(|s| {
                if s == ntstatus::STATUS_OBJECT_NAME_NOT_FOUND {
                    ntstatus::STATUS_OBJECT_PATH_NOT_FOUND
                } else {
                    s
                }
            })?;
            let attr = match self.core.getattr_op(0, child_ino, None) {
                Ok(attr) => attr,
                Err(e) => {
                    self.release_ino_pin(child_ino);
                    return Err(errno_to_ntstatus(e));
                }
            };
            if attr.kind != VfsEntryKind::Directory {
                self.release_ino_pin(child_ino);
                return Err(ntstatus::STATUS_OBJECT_PATH_NOT_FOUND);
            }
            cur_ino = child_ino;
        }
        Ok((cur_ino, leaf.to_string()))
    }

    fn live_rel_path_or(&self, ino: u64, fallback: &RelPath) -> RelPath {
        self.core
            .inodes
            .get_live_rel(ino)
            .and_then(|p| RelPath::new(&p.to_string_lossy().replace('\\', "/")).ok())
            .unwrap_or_else(|| fallback.clone())
    }

    fn canonical_child_rel(&self, parent_ino: u64, leaf: &str, fallback: &RelPath) -> RelPath {
        if parent_ino == ROOT_INODE_ID {
            return fallback.clone();
        }
        let Some(parent_rel) = self.core.inodes.get_live_rel(parent_ino) else {
            return fallback.clone();
        };
        let parent_str = parent_rel.to_string_lossy().replace('\\', "/");
        let trimmed = parent_str.trim_end_matches('/');
        let joined = if trimmed.is_empty() {
            leaf.to_string()
        } else {
            format!("{trimmed}/{leaf}")
        };
        RelPath::new(&joined).unwrap_or_else(|_| fallback.clone())
    }

    fn resolve_identity(&self, caller: WinCallerContext) -> Option<AttributedIdentity> {
        self.core
            .intercept
            .as_ref()
            .map(|ctx| ctx.resolve_caller(caller.pid, caller.uid))
    }

    /// Captures the opener's identity for a handle that may later request a delete.
    ///
    /// WinFsp reports the originating PID only for Create, Open and Rename, not for `SetDelete`,
    /// `Cleanup` or `Close`, and the opener may have exited by then. Handles without `DELETE`
    /// access cannot request a delete, so they skip the process probe.
    fn delete_identity_at_open(
        &self,
        caller: WinCallerContext,
        granted_access: u32,
        delete_on_close: bool,
    ) -> Option<AttributedIdentity> {
        (delete_on_close || AccessRequested::from_mask(granted_access).delete)
            .then(|| self.resolve_identity(caller))
            .flatten()
    }

    #[allow(clippy::too_many_arguments)]
    fn open_resolved_existing(
        &mut self,
        caller: WinCallerContext,
        ino: u64,
        actual_rel: RelPath,
        case_key: String,
        create_options: u32,
        granted_access: u32,
        share_access: u32,
        truncate: bool,
        share_check_access: Option<u32>,
    ) -> WinResult<WinOpenResult> {
        let attr = self
            .core
            .getattr_op(caller.pid, ino, None)
            .map_err(errno_to_ntstatus)?;
        let is_dir = attr.kind == VfsEntryKind::Directory;
        if is_dir && (create_options & create_options::FILE_NON_DIRECTORY_FILE) != 0 {
            return Err(ntstatus::STATUS_FILE_IS_A_DIRECTORY);
        }
        if !is_dir && (create_options & create_options::FILE_DIRECTORY_FILE) != 0 {
            return Err(ntstatus::STATUS_NOT_A_DIRECTORY);
        }
        if is_dir && truncate {
            return Err(ntstatus::STATUS_FILE_IS_A_DIRECTORY);
        }

        let delete_on_close = (create_options & create_options::FILE_DELETE_ON_CLOSE) != 0;
        if delete_on_close && !is_dir && (attr.perm & 0o200) == 0 {
            return Err(ntstatus::STATUS_CANNOT_DELETE);
        }
        let lock_id = self.locks.try_acquire(AcquireLockSpec {
            view_id: self.core.view_id(),
            case_key: &case_key,
            granted_access,
            share_access,
            file_delete_on_close: delete_on_close,
            dirty: truncate,
            check_access_override: share_check_access,
        })?;

        let posix_flags = if is_dir {
            open_flags::O_RDONLY
        } else {
            AccessRequested::from_mask(granted_access).to_posix_flags(truncate)
        };
        let fh_res = if is_dir {
            self.core.opendir_op(ino).map_err(errno_to_ntstatus)
        } else {
            self.core
                .open_existing(caller.pid, caller.uid, ino, posix_flags)
                .map(|(core_fh, _)| core_fh)
                .map_err(errno_to_ntstatus)
        };

        let core_fh = match fh_res {
            Ok(core_fh) => core_fh,
            Err(status) => {
                let _ = self.locks.release_handle_by_id(lock_id);
                return Err(status);
            }
        };

        let delete_identity = self.delete_identity_at_open(caller, granted_access, delete_on_close);
        if delete_on_close
            && let Err(status) =
                self.locks
                    .set_delete_pending_by_id(lock_id, true, delete_identity.clone())
        {
            if is_dir {
                self.core.releasedir_op(core_fh);
            } else {
                let _ = self.core.release_handle(caller.pid, caller.uid, core_fh);
            }
            let _ = self.locks.release_handle_by_id(lock_id);
            return Err(status);
        }

        let updated_attr = self
            .core
            .getattr_op(caller.pid, ino, (!is_dir).then_some(core_fh))
            .unwrap_or(attr);

        let fh = self.alloc_win_fh();
        self.open_handles.insert(
            fh,
            WinOpenHandleState {
                core_fh,
                ino,
                rel_path: actual_rel,
                case_key,
                lock_id,
                is_dir,
                dirty: truncate,
                attributes_via_inode: granted_access & access_mask::FILE_WRITE_ATTRIBUTES != 0
                    && (posix_flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY,
                #[cfg(windows)]
                posix_flags,
                open_caller: caller,
                last_writer: caller,
                delete_identity,
                pending_readonly: false,
            },
        );

        Ok(WinOpenResult {
            fh,
            is_directory: is_dir,
            file_info: vfs_attr_to_win_info(&updated_attr),
        })
    }

    /// WinFsp `Open` callback: opens an existing file or directory at `file_name`.
    pub fn open(
        &mut self,
        caller: WinCallerContext,
        file_name: &str,
        create_options: u32,
        granted_access: u32,
        share_access: u32,
    ) -> WinResult<WinOpenResult> {
        let norm = normalize_win_rel_path(file_name, true, self.path_opts)
            .map_err(path_err_to_ntstatus)?;
        if self.locks.is_delete_pending(&norm.case_key) {
            return Err(ntstatus::STATUS_DELETE_PENDING);
        }
        let (ino, actual_rel) = self.resolve_existing_path(&norm.rel_path)?;
        match self.open_resolved_existing(
            caller,
            ino,
            actual_rel,
            norm.case_key,
            create_options,
            granted_access,
            share_access,
            false,
            None,
        ) {
            Ok(res) => Ok(res),
            Err(status) => {
                self.release_ino_pin(ino);
                Err(status)
            }
        }
    }

    /// WinFsp `Create` callback supporting `CreateDisposition` and `CreateOptions`.
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        &mut self,
        caller: WinCallerContext,
        file_name: &str,
        create_disposition: CreateDisposition,
        create_options: u32,
        granted_access: u32,
        file_attributes: u32,
        share_access: u32,
    ) -> WinResult<WinCreateResult> {
        let allow_root = matches!(
            create_disposition,
            CreateDisposition::Open | CreateDisposition::OpenIf
        );
        let norm = normalize_win_rel_path(file_name, allow_root, self.path_opts)
            .map_err(path_err_to_ntstatus)?;
        if self.locks.is_delete_pending(&norm.case_key) {
            return Err(ntstatus::STATUS_DELETE_PENDING);
        }

        if norm.rel_path.is_root() {
            let res = self.open_resolved_existing(
                caller,
                ROOT_INODE_ID,
                RelPath::root(),
                norm.case_key,
                create_options,
                granted_access,
                share_access,
                false,
                None,
            )?;
            return Ok(WinCreateResult {
                fh: res.fh,
                is_directory: res.is_directory,
                opened_existing: true,
                file_info: res.file_info,
            });
        }

        match self.resolve_existing_path(&norm.rel_path) {
            Ok((ino, actual_rel)) => {
                let open_res = match create_disposition {
                    CreateDisposition::Create => Err(ntstatus::STATUS_OBJECT_NAME_COLLISION),
                    CreateDisposition::Open | CreateDisposition::OpenIf => self
                        .open_resolved_existing(
                            caller,
                            ino,
                            actual_rel,
                            norm.case_key,
                            create_options,
                            granted_access,
                            share_access,
                            false,
                            None,
                        ),
                    CreateDisposition::Overwrite
                    | CreateDisposition::OverwriteIf
                    | CreateDisposition::Supersede => self.open_resolved_existing(
                        caller,
                        ino,
                        actual_rel,
                        norm.case_key,
                        create_options,
                        granted_access,
                        share_access,
                        true,
                        Some(granted_access | access_mask::FILE_WRITE_DATA),
                    ),
                };
                match open_res {
                    Ok(res) => Ok(WinCreateResult {
                        fh: res.fh,
                        is_directory: res.is_directory,
                        opened_existing: true,
                        file_info: res.file_info,
                    }),
                    Err(status) => {
                        self.release_ino_pin(ino);
                        Err(status)
                    }
                }
            }
            Err(ntstatus::STATUS_OBJECT_NAME_NOT_FOUND) => {
                if matches!(
                    create_disposition,
                    CreateDisposition::Open | CreateDisposition::Overwrite
                ) {
                    return Err(ntstatus::STATUS_OBJECT_NAME_NOT_FOUND);
                }

                let (parent_ino, leaf) = self.resolve_parent_and_leaf(&norm.rel_path)?;
                let is_dir = (create_options & create_options::FILE_DIRECTORY_FILE) != 0;
                let delete_on_close = (create_options & create_options::FILE_DELETE_ON_CLOSE) != 0;
                let want_readonly =
                    !is_dir && (file_attributes & create_options::FILE_ATTRIBUTE_READONLY) != 0;
                if delete_on_close && want_readonly {
                    self.release_ino_pin(parent_ino);
                    return Err(ntstatus::STATUS_CANNOT_DELETE);
                }
                let lock_id = match self.locks.try_acquire(AcquireLockSpec {
                    view_id: self.core.view_id(),
                    case_key: &norm.case_key,
                    granted_access,
                    share_access,
                    file_delete_on_close: delete_on_close,
                    dirty: false,
                    check_access_override: None,
                }) {
                    Ok(id) => id,
                    Err(status) => {
                        self.release_ino_pin(parent_ino);
                        return Err(status);
                    }
                };
                let canonical_rel = self.canonical_child_rel(parent_ino, &leaf, &norm.rel_path);

                if is_dir {
                    let mkdir_res = self.core.mkdir_op(
                        caller.pid,
                        caller.uid,
                        parent_ino,
                        OsStr::new(&leaf),
                        0o755,
                        0,
                    );
                    self.release_ino_pin(parent_ino);
                    let attr = match mkdir_res {
                        Ok(attr) => attr,
                        Err(e) => {
                            let _ = self.locks.release_handle_by_id(lock_id);
                            return Err(errno_to_ntstatus(e));
                        }
                    };
                    let core_fh = match self.core.opendir_op(attr.ino) {
                        Ok(core_fh) => core_fh,
                        Err(e) => {
                            let _ = self.locks.release_handle_by_id(lock_id);
                            self.release_ino_pin(attr.ino);
                            return Err(errno_to_ntstatus(e));
                        }
                    };
                    let delete_identity =
                        self.delete_identity_at_open(caller, granted_access, delete_on_close);
                    if delete_on_close
                        && let Err(status) = self.locks.set_delete_pending_by_id(
                            lock_id,
                            true,
                            delete_identity.clone(),
                        )
                    {
                        self.core.releasedir_op(core_fh);
                        let _ = self.locks.release_handle_by_id(lock_id);
                        self.release_ino_pin(attr.ino);
                        return Err(status);
                    }
                    let fh = self.alloc_win_fh();
                    self.open_handles.insert(
                        fh,
                        WinOpenHandleState {
                            core_fh,
                            ino: attr.ino,
                            rel_path: canonical_rel,
                            case_key: norm.case_key,
                            lock_id,
                            is_dir: true,
                            dirty: false,
                            attributes_via_inode: false,
                            #[cfg(windows)]
                            posix_flags: open_flags::O_RDONLY,
                            open_caller: caller,
                            last_writer: caller,
                            delete_identity,
                            pending_readonly: false,
                        },
                    );
                    return Ok(WinCreateResult {
                        fh,
                        is_directory: true,
                        opened_existing: false,
                        file_info: vfs_attr_to_win_info(&attr),
                    });
                }

                let mode = if want_readonly { 0o444 } else { 0o644 };
                let acc = AccessRequested::from_mask(granted_access);
                let mut posix_flags = acc.to_posix_flags(false);
                if (posix_flags & open_flags::O_ACCMODE) == open_flags::O_RDONLY {
                    // Newly created file handles on Windows often specify write or attributes.
                    posix_flags = open_flags::O_RDWR;
                }
                let create_res = self.core.create_file(
                    caller.pid,
                    caller.uid,
                    parent_ino,
                    OsStr::new(&leaf),
                    mode,
                    0,
                    posix_flags,
                );
                self.release_ino_pin(parent_ino);
                let (mut attr, core_fh, _) = match create_res {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = self.locks.release_handle_by_id(lock_id);
                        return Err(errno_to_ntstatus(e));
                    }
                };
                if want_readonly
                    && (attr.perm & 0o200) != 0
                    && !acc.write
                    && let Ok(updated) = self.core.setattr_op(
                        caller.pid,
                        caller.uid,
                        attr.ino,
                        SetattrSpec {
                            mode: Some(0o444),
                            fh: None,
                            ..Default::default()
                        },
                    )
                {
                    attr = updated;
                }
                let pending_readonly = want_readonly && (attr.perm & 0o200) != 0;
                let delete_identity =
                    self.delete_identity_at_open(caller, granted_access, delete_on_close);
                if delete_on_close
                    && let Err(status) =
                        self.locks
                            .set_delete_pending_by_id(lock_id, true, delete_identity.clone())
                {
                    let _ = self.core.release_handle(caller.pid, caller.uid, core_fh);
                    let _ = self.locks.release_handle_by_id(lock_id);
                    self.release_ino_pin(attr.ino);
                    return Err(status);
                }

                let mut file_info = vfs_attr_to_win_info(&attr);
                if pending_readonly {
                    file_info.file_attributes |= create_options::FILE_ATTRIBUTE_READONLY;
                }
                let fh = self.alloc_win_fh();
                self.open_handles.insert(
                    fh,
                    WinOpenHandleState {
                        core_fh,
                        ino: attr.ino,
                        rel_path: canonical_rel,
                        case_key: norm.case_key,
                        lock_id,
                        is_dir: false,
                        dirty: false,
                        attributes_via_inode: false,
                        #[cfg(windows)]
                        posix_flags,
                        open_caller: caller,
                        last_writer: caller,
                        delete_identity,
                        pending_readonly,
                    },
                );
                Ok(WinCreateResult {
                    fh,
                    is_directory: false,
                    opened_existing: false,
                    file_info,
                })
            }
            Err(status) => Err(status),
        }
    }

    /// WinFsp `Read` callback: reads up to `length` bytes at `offset` from `fh`.
    pub fn read(&self, fh: u64, offset: u64, length: u32) -> WinResult<Vec<u8>> {
        let ctx = self
            .open_handles
            .get(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
        if ctx.is_dir {
            return Err(ntstatus::STATUS_FILE_IS_A_DIRECTORY);
        }
        let off = i64::try_from(offset).map_err(|_| ntstatus::STATUS_INVALID_PARAMETER)?;
        let data = self
            .core
            .read_handle(ctx.core_fh, off, length)
            .map_err(errno_to_ntstatus)?;
        if data.is_empty() && length > 0 {
            let attr = self
                .core
                .getattr_op(0, ctx.ino, Some(ctx.core_fh))
                .map_err(errno_to_ntstatus)?;
            if offset >= attr.size {
                return Err(ntstatus::STATUS_END_OF_FILE);
            }
        }
        Ok(data)
    }

    /// WinFsp `Write` callback supporting explicit offsets, `write_to_eof`, and `constrained_io`.
    pub fn write(
        &mut self,
        caller: WinCallerContext,
        fh: u64,
        offset: u64,
        data: &[u8],
        write_to_eof: bool,
        constrained_io: bool,
    ) -> WinResult<u32> {
        let ctx = self
            .open_handles
            .get_mut(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
        if ctx.is_dir {
            return Err(ntstatus::STATUS_FILE_IS_A_DIRECTORY);
        }

        // A positioned write is validated by write_handle. Only append and
        // constrained I/O need the current length. Preserve the metadata check
        // for empty writes, which bypass write_handle.
        let append = write_to_eof || offset == u64::MAX;
        let (effective_offset, slice) = if append || constrained_io || data.is_empty() {
            let size = self
                .core
                .getattr_op(caller.pid, ctx.ino, Some(ctx.core_fh))
                .map_err(errno_to_ntstatus)?
                .size;
            let start = if append { size } else { offset };
            let len = if constrained_io {
                let avail = usize::try_from(size.saturating_sub(start)).unwrap_or(usize::MAX);
                data.len().min(avail)
            } else {
                data.len()
            };
            if len == 0 {
                return Ok(0);
            }
            (start, &data[..len])
        } else {
            (offset, data)
        };

        let off =
            i64::try_from(effective_offset).map_err(|_| ntstatus::STATUS_INVALID_PARAMETER)?;
        let written = self
            .core
            .write_handle(caller.pid, ctx.core_fh, off, slice)
            .map_err(errno_to_ntstatus)?;
        if written > 0 {
            ctx.dirty = true;
            ctx.last_writer = caller;
            self.locks.set_handle_dirty(ctx.lock_id, true);
        }
        Ok(written)
    }

    /// WinFsp `Flush` is an explicit sync, including for a duplicated handle.
    pub fn flush(&mut self, caller: WinCallerContext, fh: u64) -> WinResult<()> {
        let ctx = self
            .open_handles
            .get_mut(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
        if ctx.is_dir {
            return Ok(());
        }
        let writer = if ctx.dirty { ctx.last_writer } else { caller };
        self.core
            .fsync_handle(writer.pid, writer.uid, ctx.core_fh, false)
            .map_err(errno_to_ntstatus)?;
        ctx.dirty = false;
        self.locks.set_handle_dirty(ctx.lock_id, false);
        Ok(())
    }

    /// WinFsp `GetFileInfo` callback.
    pub fn get_file_info(&self, caller: WinCallerContext, fh: u64) -> WinResult<WinFileInfo> {
        let ctx = self
            .open_handles
            .get(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
        let attr = self
            .core
            .getattr_op(caller.pid, ctx.ino, (!ctx.is_dir).then_some(ctx.core_fh))
            .map_err(errno_to_ntstatus)?;
        let mut info = vfs_attr_to_win_info(&attr);
        if ctx.pending_readonly {
            info.file_attributes |= create_options::FILE_ATTRIBUTE_READONLY;
        }
        Ok(info)
    }

    /// WinFsp `SetBasicInfo` callback: updates readonly attribute and `atime`/`mtime` timestamps.
    #[allow(clippy::too_many_arguments)]
    pub fn set_basic_info(
        &mut self,
        caller: WinCallerContext,
        fh: u64,
        file_attributes: Option<u32>,
        _creation_time: Option<u64>,
        last_access_time: Option<u64>,
        last_write_time: Option<u64>,
        _change_time: Option<u64>,
    ) -> WinResult<WinFileInfo> {
        let (ino, is_dir, core_fh, attributes_via_inode) = {
            let ctx = self
                .open_handles
                .get(&fh)
                .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
            (ctx.ino, ctx.is_dir, ctx.core_fh, ctx.attributes_via_inode)
        };
        let mode = file_attributes.and_then(|attrs| {
            if attrs == u32::MAX || is_dir {
                None
            } else if (attrs & create_options::FILE_ATTRIBUTE_READONLY) != 0 {
                Some(0o444)
            } else {
                Some(0o644)
            }
        });
        let spec = SetattrSpec {
            mode,
            uid: None,
            gid: None,
            size: None,
            atime: filetime_to_pending(last_access_time),
            mtime: filetime_to_pending(last_write_time),
            // Keep the handle read-only for data. The live-inode path opens
            // the backing file with just the attribute access needed for time updates.
            fh: (!is_dir && mode.is_none() && !attributes_via_inode).then_some(core_fh),
        };
        let attr = self
            .core
            .setattr_op(caller.pid, caller.uid, ino, spec)
            .map_err(errno_to_ntstatus)?;
        if mode.is_some() {
            for handle in self.open_handles.values_mut() {
                if handle.ino == ino {
                    handle.pending_readonly = false;
                }
            }
        }
        Ok(vfs_attr_to_win_info(&attr))
    }

    /// WinFsp `SetFileSize` callback supporting both EOF truncation/extension and allocation size.
    pub fn set_file_size(
        &mut self,
        caller: WinCallerContext,
        fh: u64,
        new_size: u64,
        set_allocation_size: bool,
    ) -> WinResult<WinFileInfo> {
        let (ino, core_fh) = {
            let ctx = self
                .open_handles
                .get(&fh)
                .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
            if ctx.is_dir {
                return Err(ntstatus::STATUS_FILE_IS_A_DIRECTORY);
            }
            (ctx.ino, ctx.core_fh)
        };

        if set_allocation_size {
            let cur_attr = self
                .core
                .getattr_op(caller.pid, ino, Some(core_fh))
                .map_err(errno_to_ntstatus)?;
            if new_size >= cur_attr.size {
                return Ok(vfs_attr_to_win_info(&cur_attr));
            }
        }

        let spec = SetattrSpec {
            size: Some(new_size),
            fh: Some(core_fh),
            ..Default::default()
        };
        let attr = self
            .core
            .setattr_op(caller.pid, caller.uid, ino, spec)
            .map_err(errno_to_ntstatus)?;
        if let Some(ctx) = self.open_handles.get_mut(&fh) {
            ctx.dirty = true;
            ctx.last_writer = caller;
            self.locks.set_handle_dirty(ctx.lock_id, true);
        }
        Ok(vfs_attr_to_win_info(&attr))
    }

    /// WinFsp `ReadDirectory` callback with optional resume `marker`.
    pub fn read_directory(
        &mut self,
        caller: WinCallerContext,
        fh: u64,
        marker: Option<&str>,
    ) -> WinResult<Vec<WinDirEntry>> {
        let (ino, is_root) = {
            let ctx = self
                .open_handles
                .get(&fh)
                .ok_or(ntstatus::STATUS_INVALID_HANDLE)?;
            if !ctx.is_dir {
                return Err(ntstatus::STATUS_NOT_A_DIRECTORY);
            }
            (ctx.ino, ctx.rel_path.is_root())
        };

        let raw_entries = self.core.read_dir_entries(ino).map_err(errno_to_ntstatus)?;
        let mut out = Vec::with_capacity(raw_entries.len());
        let mut past_marker = marker.is_none();

        for entry in raw_entries {
            let name = entry.name.to_string_lossy().into_owned();
            if is_root && (name == "." || name == "..") {
                continue;
            }
            if !past_marker {
                if marker == Some(name.as_str()) {
                    past_marker = true;
                }
                continue;
            }
            let attr = if name == "." || name == ".." {
                self.core
                    .getattr_op(caller.pid, entry.ino, None)
                    .unwrap_or(VfsAttr {
                        ino: entry.ino,
                        size: 0,
                        blocks: 0,
                        atime: UNIX_EPOCH,
                        mtime: UNIX_EPOCH,
                        ctime: UNIX_EPOCH,
                        crtime: UNIX_EPOCH,
                        kind: entry.kind,
                        perm: 0o755,
                        nlink: 1,
                        uid: 0,
                        gid: 0,
                        rdev: 0,
                        blksize: 4096,
                        flags: 0,
                    })
            } else {
                match self.core.lookup_op(ino, &entry.name) {
                    Ok(a) => {
                        self.core.forget_op(a.ino, 1);
                        a
                    }
                    Err(_) => continue,
                }
            };
            out.push(WinDirEntry {
                file_name: name,
                file_info: vfs_attr_to_win_info(&attr),
            });
        }
        Ok(out)
    }

    fn migrate_renamed_paths(
        &mut self,
        old_ino: u64,
        old_norm: &NormalizedWinPath,
        new_norm: &NormalizedWinPath,
    ) {
        self.locks
            .rename_tree(&old_norm.case_key, &new_norm.case_key);
        let updated_root_rel = self.live_rel_path_or(old_ino, &new_norm.rel_path);
        let old_seg_count = old_norm.components.len();
        let ci = self.path_opts.case_insensitive;
        let live_inodes = &self.core.inodes;
        for handle in self.open_handles.values_mut() {
            if handle.ino == old_ino || handle.case_key == old_norm.case_key {
                handle.rel_path = updated_root_rel.clone();
                handle.case_key = fold_case(handle.rel_path.as_str(), ci);
            } else if key_in_tree(&handle.case_key, &old_norm.case_key) {
                let fallback_rel = {
                    let tail: Vec<&str> = handle
                        .rel_path
                        .as_str()
                        .split('/')
                        .skip(old_seg_count)
                        .collect();
                    let joined = if tail.is_empty() {
                        updated_root_rel.as_str().to_string()
                    } else {
                        format!("{}/{}", updated_root_rel.as_str(), tail.join("/"))
                    };
                    RelPath::new(&joined).unwrap_or_else(|_| handle.rel_path.clone())
                };
                handle.rel_path = live_inodes
                    .get_live_rel(handle.ino)
                    .and_then(|p| RelPath::new(&p.to_string_lossy().replace('\\', "/")).ok())
                    .unwrap_or(fallback_rel);
                handle.case_key = fold_case(handle.rel_path.as_str(), ci);
            }
        }
    }

    /// WinFsp `Rename` callback supporting `ReplaceIfExists` and sharing-violation checks.
    pub fn rename(
        &mut self,
        caller: WinCallerContext,
        old_name: &str,
        new_name: &str,
        replace_if_exists: bool,
    ) -> WinResult<()> {
        let old_norm = normalize_win_rel_path(old_name, false, self.path_opts)
            .map_err(path_err_to_ntstatus)?;
        let new_norm = normalize_win_rel_path(new_name, false, self.path_opts)
            .map_err(path_err_to_ntstatus)?;

        if self.locks.is_tree_delete_pending(&old_norm.case_key)
            || self.locks.is_tree_delete_pending(&new_norm.case_key)
        {
            return Err(ntstatus::STATUS_DELETE_PENDING);
        }

        let (old_ino, old_actual_rel) = self.resolve_existing_path(&old_norm.rel_path)?;
        let old_is_dir = match self.core.getattr_op(caller.pid, old_ino, None) {
            Ok(attr) => attr.kind == VfsEntryKind::Directory,
            Err(e) => {
                self.release_ino_pin(old_ino);
                return Err(errno_to_ntstatus(e));
            }
        };
        self.release_ino_pin(old_ino);

        self.locks
            .can_rename_tree_for_view(&old_norm.case_key, self.core.view_id(), old_is_dir)?;
        if old_is_dir
            && self
                .open_handles
                .values()
                .any(|h| key_in_tree(&h.case_key, &old_norm.case_key) && h.dirty)
        {
            return Err(ntstatus::STATUS_SHARING_VIOLATION);
        }

        let (old_parent_ino, old_leaf) = self.resolve_parent_and_leaf(&old_actual_rel)?;
        let (new_parent_ino, new_leaf) = match self.resolve_parent_and_leaf(&new_norm.rel_path) {
            Ok(v) => v,
            Err(status) => {
                self.release_ino_pin(old_parent_ino);
                return Err(status);
            }
        };

        let case_only_same_file = self.path_opts.case_insensitive
            && old_norm.case_key == new_norm.case_key
            && old_actual_rel != new_norm.rel_path;

        let mut effective_new_leaf = new_leaf;
        if !case_only_same_file {
            match self.resolve_existing_path(&new_norm.rel_path) {
                Ok((dst_ino, dst_actual_rel)) => {
                    self.release_ino_pin(dst_ino);
                    if !replace_if_exists {
                        self.release_ino_pin(old_parent_ino);
                        self.release_ino_pin(new_parent_ino);
                        return Err(ntstatus::STATUS_OBJECT_NAME_COLLISION);
                    }
                    if self.locks.has_any_open_in_tree(&new_norm.case_key) {
                        self.release_ino_pin(old_parent_ino);
                        self.release_ino_pin(new_parent_ino);
                        return Err(ntstatus::STATUS_SHARING_VIOLATION);
                    }
                    if let Some(dst_leaf) = dst_actual_rel.as_str().rsplit('/').next()
                        && !dst_leaf.is_empty()
                    {
                        effective_new_leaf = dst_leaf.to_string();
                    }
                }
                Err(ntstatus::STATUS_OBJECT_NAME_NOT_FOUND) => {}
                Err(status) => {
                    self.release_ino_pin(old_parent_ino);
                    self.release_ino_pin(new_parent_ino);
                    return Err(status);
                }
            }
        }

        // On Windows NTFS, `MoveFileExW` on a parent directory fails if any descendant file still
        // holds a live kernel HANDLE in `lower_dir`, even when opened with `FILE_SHARE_DELETE`.
        // Pre-checks above already verified all subtree handles belong to this view, are non-dir,
        // and have `dirty == false`. Temporarily release them and reopen after `rename_op`, rolling
        // back `rename_op` and returning the error if any reopen fails.
        #[cfg(windows)]
        let suspended_descendants = {
            let mut list: Vec<(u64, u64, u64, i32, WinCallerContext)> = Vec::new();
            let candidates: Vec<(u64, u64, u64, u64, i32, WinCallerContext)> = self
                .open_handles
                .iter()
                .filter_map(|(&win_fh, h)| {
                    (!h.is_dir && h.ino != old_ino && key_in_tree(&h.case_key, &old_norm.case_key))
                        .then_some((
                            win_fh,
                            h.core_fh,
                            h.ino,
                            h.lock_id,
                            h.posix_flags & !open_flags::O_TRUNC,
                            h.open_caller,
                        ))
                })
                .collect();
            for (win_fh, core_fh, ino, lock_id, reopen_flags, open_caller) in candidates {
                if let Err(e) = self
                    .core
                    .release_handle(open_caller.pid, open_caller.uid, core_fh)
                {
                    let err_status = errno_to_ntstatus(e);
                    for (s_wfh, s_ino, s_lock_id, s_flags, s_caller) in list {
                        match self
                            .core
                            .open_existing(s_caller.pid, s_caller.uid, s_ino, s_flags)
                        {
                            Ok((restored_fh, _)) => {
                                if let Some(h) = self.open_handles.get_mut(&s_wfh) {
                                    h.core_fh = restored_fh;
                                }
                            }
                            Err(_) => {
                                self.open_handles.remove(&s_wfh);
                                let _ = self.locks.release_handle_by_id(s_lock_id);
                                self.release_ino_pin(s_ino);
                            }
                        }
                    }
                    self.release_ino_pin(old_parent_ino);
                    self.release_ino_pin(new_parent_ino);
                    return Err(err_status);
                }
                list.push((win_fh, ino, lock_id, reopen_flags, open_caller));
            }
            list
        };

        let rename_res = self
            .core
            .rename_op(
                caller.pid,
                caller.uid,
                old_parent_ino,
                OsStr::new(&old_leaf),
                new_parent_ino,
                OsStr::new(&effective_new_leaf),
                0,
            )
            .map_err(errno_to_ntstatus);

        if let Err(rename_err) = rename_res {
            #[cfg(windows)]
            for (win_fh, ino, lock_id, reopen_flags, open_caller) in suspended_descendants {
                match self
                    .core
                    .open_existing(open_caller.pid, open_caller.uid, ino, reopen_flags)
                {
                    Ok((restored_fh, _)) => {
                        if let Some(h) = self.open_handles.get_mut(&win_fh) {
                            h.core_fh = restored_fh;
                        }
                    }
                    Err(_) => {
                        self.open_handles.remove(&win_fh);
                        let _ = self.locks.release_handle_by_id(lock_id);
                        self.release_ino_pin(ino);
                    }
                }
            }
            self.release_ino_pin(old_parent_ino);
            self.release_ino_pin(new_parent_ino);
            return Err(rename_err);
        }

        #[cfg(windows)]
        {
            let mut reopened: Vec<(u64, u64, WinCallerContext)> =
                Vec::with_capacity(suspended_descendants.len());
            let mut reopen_err: Option<NtStatus> = None;
            for &(win_fh, ino, _lock_id, reopen_flags, open_caller) in &suspended_descendants {
                match self
                    .core
                    .open_existing(open_caller.pid, open_caller.uid, ino, reopen_flags)
                {
                    Ok((new_core_fh, _)) => {
                        if let Some(h) = self.open_handles.get_mut(&win_fh) {
                            h.core_fh = new_core_fh;
                        }
                        reopened.push((win_fh, new_core_fh, open_caller));
                    }
                    Err(e) => {
                        reopen_err = Some(errno_to_ntstatus(e));
                        break;
                    }
                }
            }
            if let Some(err_status) = reopen_err {
                for (_wfh, cfh, oc) in reopened {
                    let _ = self.core.release_handle(oc.pid, oc.uid, cfh);
                }
                let rolled_back = self
                    .core
                    .rename_op(
                        caller.pid,
                        caller.uid,
                        new_parent_ino,
                        OsStr::new(&effective_new_leaf),
                        old_parent_ino,
                        OsStr::new(&old_leaf),
                        0,
                    )
                    .is_ok();
                self.release_ino_pin(old_parent_ino);
                self.release_ino_pin(new_parent_ino);
                for (win_fh, ino, lock_id, reopen_flags, open_caller) in suspended_descendants {
                    match self.core.open_existing(
                        open_caller.pid,
                        open_caller.uid,
                        ino,
                        reopen_flags,
                    ) {
                        Ok((restored_fh, _)) => {
                            if let Some(h) = self.open_handles.get_mut(&win_fh) {
                                h.core_fh = restored_fh;
                            }
                        }
                        Err(_) => {
                            self.open_handles.remove(&win_fh);
                            let _ = self.locks.release_handle_by_id(lock_id);
                            self.release_ino_pin(ino);
                        }
                    }
                }
                if !rolled_back {
                    self.migrate_renamed_paths(old_ino, &old_norm, &new_norm);
                }
                return Err(err_status);
            }
        }

        self.release_ino_pin(old_parent_ino);
        self.release_ino_pin(new_parent_ino);

        self.migrate_renamed_paths(old_ino, &old_norm, &new_norm);
        Ok(())
    }

    /// WinFsp `CanDelete` callback: checks non-empty directory, readonly attribute, and `FILE_SHARE_DELETE`.
    pub fn can_delete(&mut self, caller: WinCallerContext, fh: u64) -> WinResult<()> {
        let ctx = self
            .open_handles
            .get(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?
            .clone();
        if ctx.rel_path.is_root() {
            return Err(ntstatus::STATUS_ACCESS_DENIED);
        }
        if ctx.is_dir {
            let entries = self
                .core
                .read_dir_entries(ctx.ino)
                .map_err(errno_to_ntstatus)?;
            if entries.iter().any(|e| e.name != "." && e.name != "..") {
                return Err(ntstatus::STATUS_DIRECTORY_NOT_EMPTY);
            }
        } else {
            if ctx.pending_readonly {
                return Err(ntstatus::STATUS_CANNOT_DELETE);
            }
            let attr = self
                .core
                .getattr_op(caller.pid, ctx.ino, Some(ctx.core_fh))
                .map_err(errno_to_ntstatus)?;
            if (attr.perm & 0o200) == 0 {
                return Err(ntstatus::STATUS_CANNOT_DELETE);
            }
        }
        self.locks.can_delete_by_id(ctx.lock_id)
    }

    /// WinFsp `SetDelete` callback: marks or clears delete-pending state on `fh`.
    ///
    /// The eventual unlink is attributed to the process and view that opened `fh`.
    pub fn set_delete(&mut self, fh: u64, delete_file: bool) -> WinResult<()> {
        let ctx = self
            .open_handles
            .get(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?
            .clone();
        if ctx.rel_path.is_root() && delete_file {
            return Err(ntstatus::STATUS_ACCESS_DENIED);
        }
        if delete_file {
            if ctx.is_dir {
                let entries = self
                    .core
                    .read_dir_entries(ctx.ino)
                    .map_err(errno_to_ntstatus)?;
                if entries.iter().any(|e| e.name != "." && e.name != "..") {
                    return Err(ntstatus::STATUS_DIRECTORY_NOT_EMPTY);
                }
            } else {
                if ctx.pending_readonly {
                    return Err(ntstatus::STATUS_CANNOT_DELETE);
                }
                let attr = self
                    .core
                    .getattr_op(0, ctx.ino, Some(ctx.core_fh))
                    .map_err(errno_to_ntstatus)?;
                if (attr.perm & 0o200) == 0 {
                    return Err(ntstatus::STATUS_CANNOT_DELETE);
                }
            }
        }
        let requester = if delete_file {
            ctx.delete_identity
                .or_else(|| self.resolve_identity(ctx.open_caller))
        } else {
            None
        };
        self.locks
            .set_delete_pending_by_id(ctx.lock_id, delete_file, requester)
    }

    fn perform_delete_unlink(
        &mut self,
        caller: WinCallerContext,
        rel_path: &RelPath,
        is_dir: bool,
        requester: Option<&AttributedIdentity>,
    ) -> WinResult<()> {
        let (parent_ino, leaf) = self.resolve_parent_and_leaf(rel_path)?;
        let res = self
            .core
            .remove_entry_op_as(
                caller.pid,
                caller.uid,
                parent_ino,
                OsStr::new(&leaf),
                is_dir,
                requester,
            )
            .map_err(errno_to_ntstatus);
        self.release_ino_pin(parent_ino);
        res
    }

    /// WinFsp `Cleanup` callback: handles `FspCleanupDelete` and flushes dirty writes while
    /// keeping the handle and share lock alive until `Close`.
    pub fn cleanup(&mut self, caller: WinCallerContext, fh: u64, flags: u32) -> WinResult<()> {
        let is_dir = self
            .open_handles
            .get(&fh)
            .ok_or(ntstatus::STATUS_INVALID_HANDLE)?
            .is_dir;

        if (flags & create_options::FSP_CLEANUP_DELETE) != 0 {
            self.set_delete(fh, true)?;
        }

        if !is_dir
            && let Some(ctx) = self.open_handles.get_mut(&fh)
            // The opener may flush a duplicate in core even after a different job wrote.
            // Keep the dirty lock until Flush or Close can seal as the actual writer.
            && (!ctx.dirty || ctx.last_writer == caller)
            && let Ok(true) = self
                .core
                .flush_handle_with_status(caller.pid, caller.uid, ctx.core_fh)
        {
            ctx.dirty = false;
            self.locks.set_handle_dirty(ctx.lock_id, false);
        }
        Ok(())
    }

    /// WinFsp `Close` callback: releases core handles, lock-table slots, `nlookup` pins, and
    /// unlinks the file when the last handle closes with delete-pending active, attributing the
    /// unlink to the delete's requester rather than to `caller`.
    pub fn close(&mut self, caller: WinCallerContext, fh: u64) -> WinResult<()> {
        let Some(ctx) = self.open_handles.remove(&fh) else {
            return Err(ntstatus::STATUS_INVALID_HANDLE);
        };
        let core_res = if ctx.is_dir {
            self.core.releasedir_op(ctx.core_fh);
            Ok(())
        } else {
            let writer = if ctx.dirty { ctx.last_writer } else { caller };
            self.core
                .release_handle(writer.pid, writer.uid, ctx.core_fh)
                .map_err(errno_to_ntstatus)
        };
        let live_rel = self.live_rel_path_or(ctx.ino, &ctx.rel_path);
        let released = self.locks.release_handle_by_id(ctx.lock_id);
        if core_res.is_ok() && !ctx.is_dir && ctx.pending_readonly && !released.should_delete {
            let _ = self.core.setattr_op(
                caller.pid,
                caller.uid,
                ctx.ino,
                SetattrSpec {
                    mode: Some(0o444),
                    fh: None,
                    ..Default::default()
                },
            );
        }
        let unlink_res = if released.is_last && released.should_delete {
            self.perform_delete_unlink(
                caller,
                &live_rel,
                ctx.is_dir,
                released.delete_requester.as_ref(),
            )
        } else {
            Ok(())
        };
        self.release_ino_pin(ctx.ino);
        core_res?;
        unlink_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attribution::{
        FakeProcessEntry, FakeProcessInspector, WinAttributionProbe, WinJobRegistration,
        WinJobRegistry,
    };
    use epochfs_core::cas::CasStore;
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::intercept::InterceptConfig;
    use epochfs_core::model::{ActorId, BranchId, EvidenceSource, OpKind, SessionId, TrustLevel};
    use epochfs_core::runtime::{ViewKind, ViewRegistration};
    use epochfs_core::version::HistoryFilter;
    use epochfs_core::wal_meta::{Journal, MetaDb};
    use std::collections::HashSet;

    const JOB_A: usize = 0xA;
    const JOB_B: usize = 0xB;

    fn setup_test_runtime() -> (
        tempfile::TempDir,
        PathBuf,
        PathBuf,
        Arc<SharedInterceptRuntime>,
        Arc<WinLockTable>,
    ) {
        let (dir, lower_dir, state_dir, shared, locks, _inspector) =
            setup_test_runtime_with_inspector();
        (dir, lower_dir, state_dir, shared, locks)
    }

    #[allow(clippy::type_complexity)]
    fn setup_test_runtime_with_inspector() -> (
        tempfile::TempDir,
        PathBuf,
        PathBuf,
        Arc<SharedInterceptRuntime>,
        Arc<WinLockTable>,
        Arc<FakeProcessInspector>,
    ) {
        let dir = tempfile::TempDir::new().unwrap();
        let lower_dir = dir.path().join("lower");
        let state_dir = dir.path().join("state");
        std::fs::create_dir_all(&lower_dir).unwrap();

        let (mut journal, _) = Journal::open(&state_dir).unwrap();
        let cas = CasStore::open(&state_dir, Default::default()).unwrap();
        let router = PathRouter::load(&lower_dir).unwrap();
        let branch_id = BranchId::new("main");
        journal
            .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch_id)
            .unwrap();

        let inspector = Arc::new(FakeProcessInspector::new());
        inspector.insert(
            1001,
            FakeProcessEntry {
                ppid: 100,
                image_path: Some(PathBuf::from(r"C:\Program Files\Git\cmd\git.exe")),
                exe_name: Some("git.exe".into()),
                job_handles: HashSet::new(),
            },
        );
        let jobs = Arc::new(WinJobRegistry::new());
        jobs.register(WinJobRegistration::synthetic(
            JOB_A,
            2001,
            ActorId::new("agent:job-a"),
            SessionId::new("s-job-a"),
        ));
        jobs.register(WinJobRegistration::synthetic(
            JOB_B,
            2002,
            ActorId::new("agent:job-b"),
            SessionId::new("s-job-b"),
        ));
        for (pid, exe, job) in [(2001, "del-a.exe", JOB_A), (2002, "hold-b.exe", JOB_B)] {
            inspector.insert(
                pid,
                FakeProcessEntry {
                    ppid: 100,
                    image_path: None,
                    exe_name: Some(exe.into()),
                    job_handles: HashSet::from([job]),
                },
            );
        }
        let probe = Arc::new(WinAttributionProbe::new(Arc::clone(&inspector), jobs));
        probe.register_view(ViewRegistration {
            view_id: "view-shared".into(),
            mount_point: PathBuf::from(r"W:\"),
            kind: ViewKind::PrimaryShared,
            default_actor: ActorId::new("user:local"),
            default_session: SessionId::new("local"),
        });
        probe.register_view(ViewRegistration {
            view_id: "view-a".into(),
            mount_point: PathBuf::from(r"X:\"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:a"),
            default_session: SessionId::new("s-a"),
        });
        probe.register_view(ViewRegistration {
            view_id: "view-b".into(),
            mount_point: PathBuf::from(r"Y:\"),
            kind: ViewKind::IsolatedSession,
            default_actor: ActorId::new("agent:b"),
            default_session: SessionId::new("s-b"),
        });

        let shared = SharedInterceptRuntime::new(
            lower_dir.clone(),
            journal,
            cas,
            InterceptConfig {
                state_dir: state_dir.clone(),
                branch_id,
                coalesce_window: Duration::ZERO,
            },
            probe,
        )
        .unwrap();

        (
            dir,
            lower_dir,
            state_dir,
            shared,
            Arc::new(WinLockTable::new()),
            inspector,
        )
    }

    #[test]
    fn dispatcher_create_read_write_rename_readdir_and_core_history() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut disp_a = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            WinPathOptions::default(),
            Arc::clone(&locks),
        );
        let mut disp_b = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-b",
            WinPathOptions::default(),
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        // Create directory and file via view-a
        let dir_res = disp_a
            .create(
                caller,
                r"\src",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        assert!(dir_res.is_directory);
        disp_a.close(caller, dir_res.fh).unwrap();

        let file_res = disp_a
            .create(
                caller,
                r"\src\Main.rs",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        assert!(!file_res.opened_existing);

        assert_eq!(
            disp_a
                .write(caller, file_res.fh, 0, b"fn main() {", false, false)
                .unwrap(),
            11
        );
        // write_to_eof appends
        assert_eq!(
            disp_a
                .write(caller, file_res.fh, 0, b"}\n", true, false)
                .unwrap(),
            2
        );
        // constrained_io cannot extend beyond EOF (cur_size = 13)
        assert_eq!(
            disp_a
                .write(caller, file_res.fh, 11, b"EXTRA_BYTES", false, true)
                .unwrap(),
            2
        );
        disp_a.flush(caller, file_res.fh).unwrap();
        let info = disp_a.get_file_info(caller, file_res.fh).unwrap();
        assert_eq!(info.file_size, 13);
        assert_eq!(disp_a.read(file_res.fh, 0, 64).unwrap(), b"fn main() {EX");
        assert_eq!(
            disp_a.read(file_res.fh, 13, 8).unwrap_err(),
            ntstatus::STATUS_END_OF_FILE
        );
        disp_a.cleanup(caller, file_res.fh, 0).unwrap();
        disp_a.close(caller, file_res.fh).unwrap();

        // Case-insensitive lookup via view-b on "\SRC\main.rs"
        let open_b = disp_b
            .open(
                caller,
                r"\SRC\main.rs",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
            )
            .unwrap();
        assert_eq!(disp_b.read(open_b.fh, 0, 64).unwrap(), b"fn main() {EX");
        let resized = disp_b.set_file_size(caller, open_b.fh, 9, false).unwrap();
        assert_eq!(resized.file_size, 9);
        disp_b.close(caller, open_b.fh).unwrap();

        // ReadDirectory + Rename
        let root_dir = disp_a
            .open(
                caller,
                r"\src",
                create_options::FILE_DIRECTORY_FILE,
                access_mask::FILE_READ_DATA,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let entries = disp_a.read_directory(caller, root_dir.fh, None).unwrap();
        assert!(entries.iter().any(|e| e.file_name == "Main.rs"));
        disp_a.close(caller, root_dir.fh).unwrap();

        disp_b
            .rename(caller, r"\src\Main.rs", r"\src\lib.rs", false)
            .unwrap();
        assert!(lower_dir.join("src/lib.rs").is_file());

        drop(disp_a);
        drop(disp_b);
        shared.shutdown();

        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 50,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::Mkdir && e.session_id.as_str() == "s-a")
        );
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::Write && e.session_id.as_str() == "s-a")
        );
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::Write && e.session_id.as_str() == "s-b")
        );
        assert!(
            events
                .iter()
                .any(|e| e.op == OpKind::Rename && e.session_id.as_str() == "s-b")
        );
    }

    #[test]
    fn dispatcher_enforces_share_mode_and_delete_pending() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            WinPathOptions::default(),
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let h1 = disp
            .create(
                caller,
                r"\locked.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_READ,
            )
            .unwrap();

        // Conflicting write open must fail with STATUS_SHARING_VIOLATION
        let err = disp
            .open(
                caller,
                r"\locked.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_WRITE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err();
        assert_eq!(err, ntstatus::STATUS_SHARING_VIOLATION);

        // Read-only open succeeds when its share mask permits h1's active write access.
        let h_read = disp
            .open(
                caller,
                r"\locked.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::FILE_READ_DATA,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
            )
            .unwrap();
        // Cannot set delete while h1 does not share DELETE
        assert_eq!(
            disp.can_delete(caller, h_read.fh).unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        disp.close(caller, h_read.fh).unwrap();
        disp.close(caller, h1.fh).unwrap();

        // Reopen with FILE_SHARE_DELETE and exercise delete-pending
        let h2 = disp
            .open(
                caller,
                r"\locked.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let h3 = disp
            .open(
                caller,
                r"\locked.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();

        disp.can_delete(caller, h2.fh).unwrap();
        disp.set_delete(h2.fh, true).unwrap();

        // New opens while delete-pending must return STATUS_DELETE_PENDING
        let dp_err = disp
            .open(
                caller,
                r"\locked.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err();
        assert_eq!(dp_err, ntstatus::STATUS_DELETE_PENDING);

        // Close h2 first: file still exists until last handle h3 closes
        disp.cleanup(caller, h2.fh, create_options::FSP_CLEANUP_DELETE)
            .unwrap();
        disp.close(caller, h2.fh).unwrap();
        assert!(lower_dir.join("locked.txt").exists());

        // Close h3 -> file is unlinked
        disp.cleanup(caller, h3.fh, 0).unwrap();
        disp.close(caller, h3.fh).unwrap();
        assert!(!lower_dir.join("locked.txt").exists());

        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_nlookup_pins_released_after_close_and_unlink() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            WinPathOptions {
                case_insensitive: true,
            },
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let sub = disp
            .create(
                caller,
                r"\Sub",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let sub_ino = disp.open_handles.get(&sub.fh).unwrap().ino;
        disp.cleanup(caller, sub.fh, 0).unwrap();
        disp.close(caller, sub.fh).unwrap();
        assert_eq!(disp.core().inodes.pin_count(sub_ino), 0);

        let nested = disp
            .create(
                caller,
                r"\sub\Nested",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let nested_ino = disp.open_handles.get(&nested.fh).unwrap().ino;
        disp.cleanup(caller, nested.fh, 0).unwrap();
        disp.close(caller, nested.fh).unwrap();
        assert_eq!(disp.core().inodes.pin_count(nested_ino), 0);
        assert_eq!(disp.core().inodes.pin_count(sub_ino), 0);

        let file = disp
            .create(
                caller,
                r"\sub\nested\File.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        let file_ino = disp.open_handles.get(&file.fh).unwrap().ino;
        disp.write(caller, file.fh, 0, b"abc", false, false)
            .unwrap();
        disp.cleanup(caller, file.fh, 0).unwrap();
        disp.close(caller, file.fh).unwrap();
        assert_eq!(disp.core().inodes.pin_count(file_ino), 0);
        assert_eq!(disp.core().inodes.pin_count(sub_ino), 0);
        assert_eq!(disp.core().inodes.pin_count(nested_ino), 0);

        let opened = disp
            .open(
                caller,
                r"\SUB\NESTED\file.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        // Intermediate directory pins must not leak during path traversal; file holds 1 lookup
        // pin plus 1 active-handle pin while open.
        assert_eq!(disp.core().inodes.pin_count(sub_ino), 0);
        assert_eq!(disp.core().inodes.pin_count(nested_ino), 0);
        assert_eq!(disp.core().inodes.pin_count(file_ino), 2);

        disp.cleanup(caller, opened.fh, create_options::FSP_CLEANUP_DELETE)
            .unwrap();
        // Cleanup keeps the handle and pin intact until close.
        assert!(
            lower_dir
                .join("Sub")
                .join("Nested")
                .join("File.txt")
                .exists()
        );
        assert_eq!(disp.core().inodes.pin_count(file_ino), 2);
        disp.close(caller, opened.fh).unwrap();
        assert!(
            !lower_dir
                .join("Sub")
                .join("Nested")
                .join("File.txt")
                .exists()
        );
        assert_eq!(disp.core().inodes.pin_count(file_ino), 0);
        assert!(disp.core().inodes.get_rel(file_ino).is_none());

        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_two_handle_cancel_delete_pending_and_create_delete_on_close() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            WinPathOptions::default(),
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let h1 = disp
            .create(
                caller,
                r"\keep.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE | access_mask::DELETE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp.write(caller, h1.fh, 0, b"initial", false, false)
            .unwrap();

        let h2 = disp
            .open(
                caller,
                r"\keep.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();

        disp.set_delete(h1.fh, true).unwrap();
        disp.cleanup(caller, h1.fh, create_options::FSP_CLEANUP_DELETE)
            .unwrap();
        // While delete-pending is active, new opens fail with STATUS_DELETE_PENDING.
        assert_eq!(
            disp.open(
                caller,
                r"\keep.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err(),
            ntstatus::STATUS_DELETE_PENDING
        );

        // Second handle cancels delete-pending before handles close.
        disp.set_delete(h2.fh, false).unwrap();
        let h3 = disp
            .open(
                caller,
                r"\keep.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp.cleanup(caller, h3.fh, 0).unwrap();
        disp.close(caller, h3.fh).unwrap();
        disp.close(caller, h1.fh).unwrap();
        disp.cleanup(caller, h2.fh, 0).unwrap();
        disp.close(caller, h2.fh).unwrap();
        assert!(lower_dir.join("keep.txt").exists());

        // OverwriteIf with GENERIC_READ only checks write shareability during open without
        // retaining write access in the lock slot.
        let ov = disp
            .create(
                caller,
                r"\keep.txt",
                CreateDisposition::OverwriteIf,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
            )
            .unwrap();
        assert_eq!(ov.file_info.file_size, 0);
        assert_eq!(
            disp.read(ov.fh, 0, 16).unwrap_err(),
            ntstatus::STATUS_END_OF_FILE
        );
        let ro_no_share_write = disp
            .open(
                caller,
                r"\keep.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_READ,
            )
            .unwrap();
        disp.cleanup(caller, ro_no_share_write.fh, 0).unwrap();
        disp.close(caller, ro_no_share_write.fh).unwrap();
        disp.cleanup(caller, ov.fh, 0).unwrap();
        disp.close(caller, ov.fh).unwrap();

        // FILE_DELETE_ON_CLOSE on newly created file enforces STATUS_DELETE_PENDING until close.
        let eph = disp
            .create(
                caller,
                r"\ephemeral.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE | create_options::FILE_DELETE_ON_CLOSE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE | access_mask::DELETE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        assert_eq!(
            disp.open(
                caller,
                r"\ephemeral.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err(),
            ntstatus::STATUS_DELETE_PENDING
        );
        disp.cleanup(caller, eph.fh, 0).unwrap();
        disp.close(caller, eph.fh).unwrap();
        assert!(!lower_dir.join("ephemeral.txt").exists());

        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_cross_view_rename_updates_locks_checks_share_and_preserves_target_case() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let opts = WinPathOptions {
            case_insensitive: true,
        };
        let mut disp_a = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            opts,
            Arc::clone(&locks),
        );
        let mut disp_b = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-b",
            opts,
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let dst = disp_a
            .create(
                caller,
                r"\CaseDst.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a
            .write(caller, dst.fh, 0, b"old-dst", false, false)
            .unwrap();
        disp_a.cleanup(caller, dst.fh, 0).unwrap();
        disp_a.close(caller, dst.fh).unwrap();

        let src = disp_a
            .create(
                caller,
                r"\src.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a
            .write(caller, src.fh, 0, b"from-src", false, false)
            .unwrap();

        // Existing differently-cased destination rejects rename when replace_if_exists is false.
        assert_eq!(
            disp_b
                .rename(caller, r"\src.txt", r"\casedst.txt", false)
                .unwrap_err(),
            ntstatus::STATUS_OBJECT_NAME_COLLISION
        );

        // Replacing via lowercase destination name overwrites CaseDst.txt across views.
        disp_b
            .rename(caller, r"\src.txt", r"\casedst.txt", true)
            .unwrap();
        assert!(!locks.has_any_open("src.txt"));
        assert!(locks.has_any_open("casedst.txt"));
        assert_eq!(disp_a.read(src.fh, 0, 32).unwrap(), b"from-src");
        disp_a.cleanup(caller, src.fh, 0).unwrap();
        disp_a.close(caller, src.fh).unwrap();
        assert!(!locks.has_any_open("casedst.txt"));
        assert!(!lower_dir.join("src.txt").exists());
        assert_eq!(
            std::fs::read(lower_dir.join("CaseDst.txt")).unwrap(),
            b"from-src"
        );

        // Rename fails with STATUS_SHARING_VIOLATION if open handle lacks FILE_SHARE_DELETE.
        let locked = disp_a
            .create(
                caller,
                r"\locked_rename.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
            )
            .unwrap();
        assert_eq!(
            disp_b
                .rename(caller, r"\locked_rename.txt", r"\moved.txt", false)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        disp_a.cleanup(caller, locked.fh, 0).unwrap();
        disp_a.close(caller, locked.fh).unwrap();

        drop(disp_a);
        drop(disp_b);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_directory_rename_enforces_and_migrates_subtree_locks_and_handles() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let opts = WinPathOptions {
            case_insensitive: true,
        };
        let mut disp_a = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            opts,
            Arc::clone(&locks),
        );
        let mut disp_b = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-b",
            opts,
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let dir_a = disp_a
            .create(
                caller,
                r"\DirA",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a.close(caller, dir_a.fh).unwrap();

        // 1. Child opened WITHOUT FILE_SHARE_DELETE blocks parent directory rename.
        let child_no_share_del = disp_a
            .create(
                caller,
                r"\DirA\child.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_WRITE,
            )
            .unwrap();
        disp_a
            .write(
                caller,
                child_no_share_del.fh,
                0,
                b"subtree-data",
                false,
                false,
            )
            .unwrap();
        assert_eq!(
            disp_a
                .rename(caller, r"\DirA", r"\DirB", false)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        assert_eq!(
            disp_b
                .rename(caller, r"\DirA", r"\DirB", false)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        disp_a.cleanup(caller, child_no_share_del.fh, 0).unwrap();
        disp_a.close(caller, child_no_share_del.fh).unwrap();

        // 2. Child opened WITH FILE_SHARE_DELETE (sharing read + delete, NOT write) allows parent
        // rename \DirA -> \DirB, migrates subtree lock keys & open_handles, preserves sharing
        // constraints at \DirB\child.txt, and unlinks DirB/child.txt on delete-pending close.
        let child_open = disp_a
            .open(
                caller,
                r"\DirA\child.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_READ | share_mode::FILE_SHARE_DELETE,
            )
            .unwrap();

        disp_a.rename(caller, r"\DirA", r"\DirB", false).unwrap();
        assert!(!locks.has_any_open_in_tree("dira"));
        assert!(locks.has_any_open_in_tree("dirb"));
        assert!(locks.has_any_open("dirb/child.txt"));
        assert_eq!(
            disp_a
                .open_handles
                .get(&child_open.fh)
                .unwrap()
                .rel_path
                .as_str(),
            "DirB/child.txt"
        );
        assert_eq!(
            disp_a.open_handles.get(&child_open.fh).unwrap().case_key,
            "dirb/child.txt"
        );

        // Conflicting write open on \DirB\child.txt must still return STATUS_SHARING_VIOLATION.
        assert_eq!(
            disp_b
                .open(
                    caller,
                    r"\DirB\child.txt",
                    create_options::FILE_NON_DIRECTORY_FILE,
                    access_mask::GENERIC_WRITE,
                    share_mode::FILE_SHARE_ALL,
                )
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );

        // Replacing \DirB via replace_if_exists while \DirB\child.txt is open must also fail.
        let other_dir = disp_b
            .create(
                caller,
                r"\OtherDir",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_b.close(caller, other_dir.fh).unwrap();
        assert_eq!(
            disp_b
                .rename(caller, r"\OtherDir", r"\DirB", true)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );

        // set_delete(true) + close on the migrated handle removes lower_dir/DirB/child.txt.
        disp_a.set_delete(child_open.fh, true).unwrap();
        assert_eq!(
            disp_b
                .open(
                    caller,
                    r"\dirb\CHILD.TXT",
                    create_options::FILE_NON_DIRECTORY_FILE,
                    access_mask::GENERIC_READ,
                    share_mode::FILE_SHARE_ALL,
                )
                .unwrap_err(),
            ntstatus::STATUS_DELETE_PENDING
        );
        disp_a
            .cleanup(caller, child_open.fh, create_options::FSP_CLEANUP_DELETE)
            .unwrap();
        disp_a.close(caller, child_open.fh).unwrap();
        assert!(!lower_dir.join("DirB").join("child.txt").exists());

        drop(disp_a);
        drop(disp_b);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_offset_writes_keep_holes_and_respect_handle_errors() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-a");
        let caller = WinCallerContext::new(1001);
        let name = r"\offset.txt";
        seed(&mut disp, name, false);
        let read = open_as(&mut disp, caller.pid, name, 0, access_mask::GENERIC_READ);
        assert_eq!(
            disp.write(caller, read, 0, b"blocked", false, false),
            Err(ntstatus::STATUS_INVALID_HANDLE)
        );
        assert!(!disp.open_handles[&read].dirty);
        disp.close(caller, read).unwrap();

        let fh = open_as(&mut disp, caller.pid, name, 0, access_mask::GENERIC_WRITE);
        assert_eq!(
            disp.write(caller, fh, u64::MAX - 1, b"!", false, false),
            Err(ntstatus::STATUS_INVALID_PARAMETER)
        );
        assert_eq!(disp.write(caller, fh, 4, b"abc", false, false), Ok(3));
        assert_eq!(disp.write(caller, fh, 6, b"YZ", false, true), Ok(1));
        assert_eq!(disp.write(caller, fh, u64::MAX, b"+", false, false), Ok(1));
        finish(&mut disp, caller.pid, fh, 0);
        assert_eq!(
            disp.write(caller, fh, 0, b"!", false, false),
            Err(ntstatus::STATUS_INVALID_HANDLE)
        );
        drop(disp);
        shared.shutdown();
        assert_eq!(
            std::fs::read(lower_dir.join("offset.txt")).unwrap(),
            b"x\0\0\0abY+"
        );
    }

    #[test]
    fn dispatcher_flush_seals_a_duplicate_handle_for_the_writer() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-shared");
        let path = lower_dir.join("duplicate.txt");
        std::fs::write(&path, b"old").unwrap();
        let fh = open_as(
            &mut disp,
            2001,
            r"\duplicate.txt",
            0,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
        );
        let writer = WinCallerContext::new(2001);
        let other = WinCallerContext::new(2002);
        disp.write(writer, fh, 0, b"new", false, false).unwrap();

        // A close-time flush may be skipped. Both dirty flags must still block a rename.
        disp.cleanup(other, fh, 0).unwrap();
        let ctx = &disp.open_handles[&fh];
        assert!(ctx.dirty);
        assert_eq!(
            locks.can_rename_tree_for_view(&ctx.case_key, "view-shared", true),
            Err(ntstatus::STATUS_SHARING_VIOLATION)
        );

        // An explicit flush must publish the bytes, even from a different job.
        disp.flush(other, fh).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        let ctx = &disp.open_handles[&fh];
        assert!(!ctx.dirty);
        locks
            .can_rename_tree_for_view(&ctx.case_key, "view-shared", true)
            .unwrap();
        disp.close(other, fh).unwrap();
        drop(disp);
        shared.shutdown();
        assert_eq!(
            sole_session(&state_dir, OpKind::Write, "duplicate.txt"),
            "s-job-a"
        );
    }

    #[test]
    fn dispatcher_cleanup_by_opener_preserves_the_duplicate_writer() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-shared");
        let opener = WinCallerContext::new(2001);
        let writer = WinCallerContext::new(2002);
        let path = lower_dir.join("handover.txt");
        std::fs::write(&path, b"old").unwrap();
        let fh = open_as(
            &mut disp,
            opener.pid,
            r"\handover.txt",
            0,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
        );
        disp.write(writer, fh, 0, b"new", false, false).unwrap();
        disp.cleanup(opener, fh, 0).unwrap();
        let ctx = &disp.open_handles[&fh];
        assert!(ctx.dirty);
        assert_eq!(
            locks.can_rename_tree_for_view(&ctx.case_key, "view-shared", true),
            Err(ntstatus::STATUS_SHARING_VIOLATION)
        );
        disp.close(opener, fh).unwrap();
        drop(disp);
        shared.shutdown();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert_eq!(
            sole_session(&state_dir, OpKind::Write, "handover.txt"),
            "s-job-b"
        );
    }

    #[test]
    fn dispatcher_readonly_must_preserve_the_duplicate_writer() {
        let (_dir, lower, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-shared");
        let opener = WinCallerContext::new(2001);
        let writer = WinCallerContext::new(2002);
        let path = lower.join("dup_attr.txt");
        std::fs::write(&path, b"old").unwrap();
        let fh = open_as(
            &mut disp,
            opener.pid,
            r"\dup_attr.txt",
            0,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
        );
        disp.write(writer, fh, 0, b"new", false, false).unwrap();
        disp.set_basic_info(
            opener,
            fh,
            Some(create_options::FILE_ATTRIBUTE_READONLY),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        disp.close(opener, fh).unwrap();
        drop(disp);
        shared.shutdown();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert_eq!(
            sole_session(&state_dir, OpKind::Write, "dup_attr.txt"),
            "s-job-b"
        );
        assert_eq!(
            sole_session(&state_dir, OpKind::Chmod, "dup_attr.txt"),
            "s-job-a"
        );
    }

    #[test]
    fn dispatcher_time_only_updates_the_committed_file() {
        let (_dir, lower, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-a");
        let caller = WinCallerContext::new(1001);
        let rw = access_mask::GENERIC_READ | access_mask::GENERIC_WRITE;
        for (idx, (access, flush)) in [
            (rw, true),
            (rw, false),
            (access_mask::FILE_WRITE_ATTRIBUTES, false),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("time{idx}.txt");
            let path = lower.join(&name);
            std::fs::write(&path, b"old").unwrap();
            let fh = open_as(&mut disp, caller.pid, &format!(r"\{name}"), 0, access);
            if flush {
                disp.write(caller, fh, 0, b"new", false, false).unwrap();
                disp.flush(caller, fh).unwrap();
            }
            let modified = 133_000_000_000_000_000;
            disp.set_basic_info(caller, fh, None, None, None, Some(modified), None)
                .unwrap();
            disp.close(caller, fh).unwrap();
            assert_eq!(
                system_time_to_filetime(std::fs::metadata(&path).unwrap().modified().unwrap()),
                modified
            );
        }
        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_detached_time_update_leaves_the_replacement_alone() {
        let (_dir, lower, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-a");
        let caller = WinCallerContext::new(1001);
        let path = lower.join("detach.txt");
        std::fs::write(&path, b"old").unwrap();
        let fh = open_as(
            &mut disp,
            caller.pid,
            r"\detach.txt",
            0,
            access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
        );
        assert_eq!(shared.detach_overlapping_handles(&[]), 1);
        let before = std::fs::metadata(&path).unwrap().modified().unwrap();
        assert!(
            disp.set_basic_info(
                caller,
                fh,
                None,
                None,
                None,
                Some(133_000_000_000_000_000),
                None
            )
            .is_err()
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
            before
        );
        let _ = disp.close(caller, fh);
        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_sibling_seal_keeps_the_data_writer() {
        let (_dir, lower, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-shared");
        let a = WinCallerContext::new(2001);
        let b = WinCallerContext::new(2002);
        let path = lower.join("pair.txt");
        std::fs::write(&path, b"old").unwrap();
        let access = access_mask::GENERIC_READ | access_mask::GENERIC_WRITE;
        let fh = open_as(&mut disp, a.pid, r"\pair.txt", 0, access);
        let other = open_as(&mut disp, a.pid, r"\pair.txt", 0, access);
        disp.write(b, fh, 0, b"new", false, false).unwrap();
        disp.flush(a, other).unwrap();
        disp.close(a, other).unwrap();
        disp.close(a, fh).unwrap();
        drop(disp);
        shared.shutdown();
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
        assert_eq!(
            sole_session(&state_dir, OpKind::Write, "pair.txt"),
            "s-job-b"
        );
    }

    #[test]
    fn dispatcher_sibling_seal_keeps_the_truncating_job() {
        let (_dir, lower, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-shared");
        let a = WinCallerContext::new(2001);
        let b = WinCallerContext::new(2002);
        let path = lower.join("size.txt");
        std::fs::write(&path, b"old").unwrap();
        let access = access_mask::GENERIC_READ | access_mask::GENERIC_WRITE;
        let fh = open_as(&mut disp, a.pid, r"\size.txt", 0, access);
        let other = open_as(&mut disp, a.pid, r"\size.txt", 0, access);
        disp.write(a, fh, 0, b"new", false, false).unwrap();
        disp.set_file_size(b, fh, 2, false).unwrap();
        disp.flush(a, other).unwrap();
        disp.close(a, other).unwrap();
        disp.close(a, fh).unwrap();
        drop(disp);
        shared.shutdown();
        assert_eq!(std::fs::read(&path).unwrap(), b"ne");
        assert_eq!(
            sole_session(&state_dir, OpKind::Write, "size.txt"),
            "s-job-b"
        );
    }

    #[test]
    fn dispatcher_sets_readonly_and_write_time_together() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-a");
        let caller = WinCallerContext::new(1001);
        let modified = 133_000_000_000_000_000;
        for (name, flush_first) in [("clean.txt", true), ("dirty.txt", false)] {
            let f = disp
                .create(
                    caller,
                    &format!(r"\{name}"),
                    CreateDisposition::Create,
                    create_options::FILE_NON_DIRECTORY_FILE,
                    access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                    create_options::FILE_ATTRIBUTE_NORMAL,
                    share_mode::FILE_SHARE_ALL,
                )
                .unwrap();
            disp.write(caller, f.fh, 0, b"content", false, false)
                .unwrap();
            if flush_first {
                disp.flush(caller, f.fh).unwrap();
            }
            let info = disp
                .set_basic_info(
                    caller,
                    f.fh,
                    Some(create_options::FILE_ATTRIBUTE_READONLY),
                    None,
                    None,
                    Some(modified),
                    None,
                )
                .unwrap();
            assert_ne!(
                info.file_attributes & create_options::FILE_ATTRIBUTE_READONLY,
                0
            );
            assert_eq!(info.last_write_time, modified);
            disp.close(caller, f.fh).unwrap();
            let path = lower_dir.join(name);
            let meta = std::fs::metadata(&path).unwrap();
            assert!(meta.permissions().readonly());
            assert_eq!(system_time_to_filetime(meta.modified().unwrap()), modified);
            assert_eq!(std::fs::read(&path).unwrap(), b"content");
        }
        drop(disp);
        shared.shutdown();
        for name in ["clean.txt", "dirty.txt"] {
            assert_eq!(sole_session(&state_dir, OpKind::Chmod, name), "s-a");
        }
    }

    #[test]
    fn dispatcher_readonly_file_returns_status_cannot_delete() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let mut disp = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            WinPathOptions::default(),
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let f = disp
            .create(
                caller,
                r"\readonly.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE | access_mask::DELETE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp.write(caller, f.fh, 0, b"protected", false, false)
            .unwrap();
        let info = disp
            .set_basic_info(
                caller,
                f.fh,
                Some(create_options::FILE_ATTRIBUTE_READONLY),
                None,
                None,
                None,
                None,
            )
            .unwrap();
        assert_ne!(
            info.file_attributes & create_options::FILE_ATTRIBUTE_READONLY,
            0
        );

        assert_eq!(
            disp.can_delete(caller, f.fh).unwrap_err(),
            ntstatus::STATUS_CANNOT_DELETE
        );
        assert_eq!(
            disp.set_delete(f.fh, true).unwrap_err(),
            ntstatus::STATUS_CANNOT_DELETE
        );
        assert_eq!(
            disp.cleanup(caller, f.fh, create_options::FSP_CLEANUP_DELETE)
                .unwrap_err(),
            ntstatus::STATUS_CANNOT_DELETE
        );

        // Opening an existing readonly file with FILE_DELETE_ON_CLOSE also returns STATUS_CANNOT_DELETE.
        assert_eq!(
            disp.open(
                caller,
                r"\readonly.txt",
                create_options::FILE_NON_DIRECTORY_FILE | create_options::FILE_DELETE_ON_CLOSE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap_err(),
            ntstatus::STATUS_CANNOT_DELETE
        );

        // Clearing FILE_ATTRIBUTE_READONLY allows deletion.
        let cleared = disp
            .set_basic_info(
                caller,
                f.fh,
                Some(create_options::FILE_ATTRIBUTE_NORMAL),
                None,
                None,
                None,
                None,
            )
            .unwrap();
        assert_eq!(
            cleared.file_attributes & create_options::FILE_ATTRIBUTE_READONLY,
            0
        );
        disp.can_delete(caller, f.fh).unwrap();
        disp.set_delete(f.fh, true).unwrap();
        disp.cleanup(caller, f.fh, create_options::FSP_CLEANUP_DELETE)
            .unwrap();
        disp.close(caller, f.fh).unwrap();
        assert!(!lower_dir.join("readonly.txt").exists());

        drop(disp);
        shared.shutdown();
    }

    #[test]
    fn dispatcher_directory_rename_rejects_cross_view_and_unflushed_dirty_subtree_handles() {
        let (_dir, lower_dir, _state_dir, shared, locks) = setup_test_runtime();
        let opts = WinPathOptions {
            case_insensitive: true,
        };
        let mut disp_a = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-a",
            opts,
            Arc::clone(&locks),
        );
        let mut disp_b = WinFsDispatcher::with_shared_runtime(
            Arc::clone(&shared),
            "view-b",
            opts,
            Arc::clone(&locks),
        );
        let caller = WinCallerContext::new(1001);

        let dir_a = disp_a
            .create(
                caller,
                r"\DirA",
                CreateDisposition::Create,
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_DIRECTORY,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a.close(caller, dir_a.fh).unwrap();

        let created = disp_a
            .create(
                caller,
                r"\DirA\child.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                create_options::FILE_ATTRIBUTE_NORMAL,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a
            .write(caller, created.fh, 0, b"unflushed-payload", false, false)
            .unwrap();

        // 1. Same-view unflushed dirty child handle rejects parent directory rename before
        // prematurely sealing the write session.
        assert_eq!(
            disp_a
                .rename(caller, r"\DirA", r"\DirB", false)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        disp_a.flush(caller, created.fh).unwrap();
        disp_a.cleanup(caller, created.fh, 0).unwrap();
        disp_a.close(caller, created.fh).unwrap();

        // 2. Cross-view open child handle in view-b (even WITH FILE_SHARE_DELETE) deterministically
        // rejects view-a renaming \DirA -> \DirB with STATUS_SHARING_VIOLATION.
        let cross_h = disp_b
            .open(
                caller,
                r"\DirA\child.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        assert_eq!(
            disp_a
                .rename(caller, r"\DirA", r"\DirB", false)
                .unwrap_err(),
            ntstatus::STATUS_SHARING_VIOLATION
        );
        assert!(lower_dir.join("DirA").join("child.txt").is_file());

        // 3. Once view-b closes the handle, view-a renames \DirA -> \DirB cleanly and view-b can
        // open \DirB\child.txt and read the intact payload.
        disp_b.cleanup(caller, cross_h.fh, 0).unwrap();
        disp_b.close(caller, cross_h.fh).unwrap();
        disp_a.rename(caller, r"\DirA", r"\DirB", false).unwrap();

        let reopened_b = disp_b
            .open(
                caller,
                r"\DirB\child.txt",
                create_options::FILE_NON_DIRECTORY_FILE,
                access_mask::GENERIC_READ,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        assert_eq!(
            disp_b.read(reopened_b.fh, 0, 64).unwrap(),
            b"unflushed-payload"
        );
        disp_b.cleanup(caller, reopened_b.fh, 0).unwrap();
        disp_b.close(caller, reopened_b.fh).unwrap();

        // 4. Same-view open directory handle with FILE_SHARE_ALL (standard WinFsp/Win32 rename
        // pattern) allows renaming \DirB -> \DirC while open and keeps read_directory working.
        let open_dir_h = disp_a
            .open(
                caller,
                r"\DirB",
                create_options::FILE_DIRECTORY_FILE,
                access_mask::GENERIC_READ | access_mask::DELETE,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        disp_a.rename(caller, r"\DirB", r"\DirC", false).unwrap();
        let entries = disp_a.read_directory(caller, open_dir_h.fh, None).unwrap();
        assert!(entries.iter().any(|e| e.file_name == "child.txt"));
        disp_a.cleanup(caller, open_dir_h.fh, 0).unwrap();
        disp_a.close(caller, open_dir_h.fh).unwrap();
        assert!(lower_dir.join("DirC").join("child.txt").is_file());

        drop(disp_a);
        drop(disp_b);
        shared.shutdown();
    }

    const DEL_ACCESS: u32 = access_mask::GENERIC_READ | access_mask::DELETE;

    fn view(
        shared: &Arc<SharedInterceptRuntime>,
        locks: &Arc<WinLockTable>,
        view_id: &str,
    ) -> WinFsDispatcher {
        WinFsDispatcher::with_shared_runtime(
            Arc::clone(shared),
            view_id,
            WinPathOptions::default(),
            Arc::clone(locks),
        )
    }

    /// Creates `name` through `disp` and closes it, leaving no open handle behind.
    fn seed(disp: &mut WinFsDispatcher, name: &str, is_dir: bool) {
        let caller = WinCallerContext::new(1001);
        let created = disp
            .create(
                caller,
                name,
                CreateDisposition::Create,
                if is_dir {
                    create_options::FILE_DIRECTORY_FILE
                } else {
                    create_options::FILE_NON_DIRECTORY_FILE
                },
                access_mask::GENERIC_READ | access_mask::GENERIC_WRITE,
                0,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        if !is_dir {
            disp.write(caller, created.fh, 0, b"x", false, false)
                .unwrap();
        }
        disp.cleanup(caller, created.fh, 0).unwrap();
        disp.close(caller, created.fh).unwrap();
    }

    fn open_as(disp: &mut WinFsDispatcher, pid: u32, name: &str, options: u32, access: u32) -> u64 {
        disp.open(
            WinCallerContext::new(pid),
            name,
            options,
            access,
            share_mode::FILE_SHARE_ALL,
        )
        .unwrap()
        .fh
    }

    fn finish(disp: &mut WinFsDispatcher, pid: u32, fh: u64, cleanup_flags: u32) {
        let caller = WinCallerContext::new(pid);
        disp.cleanup(caller, fh, cleanup_flags).unwrap();
        disp.close(caller, fh).unwrap();
    }

    /// Returns `(session_id, trust_level, evidence, tool_name)` of the only `op` event on `path`.
    fn sole_event(
        state_dir: &std::path::Path,
        op: OpKind,
        path: &str,
    ) -> (String, TrustLevel, EvidenceSource, String) {
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events: Vec<_> = db
            .query_history(&HistoryFilter {
                limit: 200,
                ..HistoryFilter::default()
            })
            .unwrap()
            .into_iter()
            .filter(|e| e.op == op && e.rel_path.as_str() == path)
            .collect();
        assert_eq!(events.len(), 1, "{op:?} {path}: {events:?}");
        let e = &events[0];
        (
            e.session_id.as_str().to_string(),
            e.trust_level,
            e.evidence,
            e.tool.tool_name.clone(),
        )
    }

    fn sole_session(state_dir: &std::path::Path, op: OpKind, path: &str) -> String {
        sole_event(state_dir, op, path).0
    }

    /// E07: whichever handle closes last, the delete belongs to the view that requested it.
    #[test]
    fn delete_is_attributed_to_requester_for_every_close_order() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut a = view(&shared, &locks, "view-a");
        let mut b = view(&shared, &locks, "view-b");

        let mut expected = Vec::new();
        for is_dir in [false, true] {
            for a_requests in [true, false] {
                for requester_closes_last in [true, false] {
                    let name = format!("f-{is_dir}-{a_requests}-{requester_closes_last}");
                    let win_name = format!(r"\{name}");
                    seed(&mut a, &win_name, is_dir);
                    let (req, other) = if a_requests {
                        (&mut a, &mut b)
                    } else {
                        (&mut b, &mut a)
                    };
                    let req_fh = open_as(req, 1001, &win_name, 0, DEL_ACCESS);
                    let other_fh = open_as(other, 1001, &win_name, 0, access_mask::GENERIC_READ);
                    req.set_delete(req_fh, true).unwrap();
                    // WinFsp raises `FspCleanupDelete` on the *last* cleanup of the file node,
                    // which may well be the bystander's handle.
                    let del = create_options::FSP_CLEANUP_DELETE;
                    if requester_closes_last {
                        finish(other, 1001, other_fh, 0);
                        assert!(lower_dir.join(&name).exists());
                        finish(req, 1001, req_fh, del);
                    } else {
                        finish(req, 1001, req_fh, 0);
                        assert!(lower_dir.join(&name).exists());
                        finish(other, 1001, other_fh, del);
                    }
                    assert!(!lower_dir.join(&name).exists());
                    let op = if is_dir {
                        OpKind::Rmdir
                    } else {
                        OpKind::Unlink
                    };
                    expected.push((op, name, if a_requests { "s-a" } else { "s-b" }));
                }
            }
        }

        drop((a, b));
        shared.shutdown();
        for (op, name, session) in expected {
            assert_eq!(sole_session(&state_dir, op, &name), session, "{name}");
        }
    }

    #[test]
    fn delete_on_close_is_attributed_to_its_opener() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut a = view(&shared, &locks, "view-a");
        let mut b = view(&shared, &locks, "view-b");
        let doc = create_options::FILE_DELETE_ON_CLOSE;

        // Bystander view-b closes last.
        seed(&mut b, r"\last-b.txt", false);
        let b_fh = open_as(&mut b, 1001, r"\last-b.txt", 0, access_mask::GENERIC_READ);
        let a_fh = open_as(&mut a, 1001, r"\last-b.txt", doc, DEL_ACCESS);
        finish(&mut a, 1001, a_fh, 0);
        finish(&mut b, 1001, b_fh, create_options::FSP_CLEANUP_DELETE);

        // Clearing the disposition does not cancel delete-on-close, nor change its owner, even
        // when a later explicit request came from the other view.
        seed(&mut b, r"\kept-doc.txt", false);
        let b_fh = open_as(&mut b, 1001, r"\kept-doc.txt", 0, DEL_ACCESS);
        let a_fh = open_as(&mut a, 1001, r"\kept-doc.txt", doc, DEL_ACCESS);
        b.set_delete(b_fh, true).unwrap();
        b.set_delete(b_fh, false).unwrap();
        finish(&mut a, 1001, a_fh, 0);
        finish(&mut b, 1001, b_fh, 0);

        // Newly created delete-on-close file with a single handle.
        let created = a
            .create(
                WinCallerContext::new(1001),
                r"\temp.txt",
                CreateDisposition::Create,
                create_options::FILE_NON_DIRECTORY_FILE | doc,
                DEL_ACCESS | access_mask::GENERIC_WRITE,
                0,
                share_mode::FILE_SHARE_ALL,
            )
            .unwrap();
        a.flush(WinCallerContext::new(1001), created.fh).unwrap();
        finish(&mut a, 1001, created.fh, 0);
        assert_eq!(std::fs::read_dir(&lower_dir).unwrap().count(), 0);

        drop((a, b));
        shared.shutdown();
        for name in ["last-b.txt", "kept-doc.txt"] {
            assert_eq!(sole_session(&state_dir, OpKind::Unlink, name), "s-a");
        }
    }

    #[test]
    fn cancelled_delete_forgets_requester_and_rerequest_wins() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut a = view(&shared, &locks, "view-a");
        let mut b = view(&shared, &locks, "view-b");

        // A requests, B cancels, B requests again, A closes last: B owns the delete.
        seed(&mut a, r"\again.txt", false);
        let a_fh = open_as(&mut a, 1001, r"\again.txt", 0, DEL_ACCESS);
        let b_fh = open_as(&mut b, 1001, r"\again.txt", 0, DEL_ACCESS);
        a.set_delete(a_fh, true).unwrap();
        b.set_delete(b_fh, false).unwrap();
        b.set_delete(b_fh, true).unwrap();
        finish(&mut b, 1001, b_fh, 0);
        finish(&mut a, 1001, a_fh, 0);

        // Both request without cancelling: the request that made the file pending keeps it.
        seed(&mut a, r"\both.txt", false);
        let a_fh = open_as(&mut a, 1001, r"\both.txt", 0, DEL_ACCESS);
        let b_fh = open_as(&mut b, 1001, r"\both.txt", 0, DEL_ACCESS);
        a.set_delete(a_fh, true).unwrap();
        b.set_delete(b_fh, true).unwrap();
        finish(&mut a, 1001, a_fh, 0);
        finish(&mut b, 1001, b_fh, 0);

        // A cancelled request with no follow-up deletes nothing.
        seed(&mut a, r"\keep.txt", false);
        let a_fh = open_as(&mut a, 1001, r"\keep.txt", 0, DEL_ACCESS);
        let b_fh = open_as(&mut b, 1001, r"\keep.txt", 0, DEL_ACCESS);
        a.set_delete(a_fh, true).unwrap();
        assert!(locks.is_delete_pending("keep.txt"));
        b.set_delete(b_fh, false).unwrap();
        assert!(!locks.is_delete_pending("keep.txt"));
        finish(&mut a, 1001, a_fh, 0);
        finish(&mut b, 1001, b_fh, 0);
        assert_eq!(std::fs::read(lower_dir.join("keep.txt")).unwrap(), b"x");

        drop((a, b));
        shared.shutdown();
        assert_eq!(sole_session(&state_dir, OpKind::Unlink, "again.txt"), "s-b");
        assert_eq!(sole_session(&state_dir, OpKind::Unlink, "both.txt"), "s-a");
    }

    #[test]
    fn third_view_can_rearm_a_cancelled_delete_and_owns_the_event() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut a = view(&shared, &locks, "view-a");
        let mut b = view(&shared, &locks, "view-b");
        let mut c = view(&shared, &locks, "view-shared");
        let name = r"\rearm.txt";
        seed(&mut a, name, false);
        let first = open_as(&mut a, 1001, name, 0, DEL_ACCESS);
        let other = open_as(&mut b, 1001, name, 0, DEL_ACCESS);
        a.set_delete(first, true).unwrap();
        b.set_delete(other, false).unwrap();
        let third = open_as(&mut c, 2001, name, 0, DEL_ACCESS);
        c.set_delete(third, true).unwrap();
        finish(&mut c, 2001, third, 0);
        finish(&mut a, 1001, first, 0);
        assert!(lower_dir.join("rearm.txt").exists());
        finish(&mut b, 1001, other, create_options::FSP_CLEANUP_DELETE);
        assert!(!lower_dir.join("rearm.txt").exists());
        drop((a, b, c));
        shared.shutdown();
        assert_eq!(
            sole_session(&state_dir, OpKind::Unlink, "rearm.txt"),
            "s-job-a"
        );
    }

    #[test]
    fn deferred_rmdir_rechecks_emptiness_at_last_close() {
        let (_dir, lower_dir, state_dir, shared, locks) = setup_test_runtime();
        let mut disp = view(&shared, &locks, "view-a");
        let caller = WinCallerContext::new(1001);
        let name = r"\pending";
        let dir = create_options::FILE_DIRECTORY_FILE;
        seed(&mut disp, name, true);
        let fh = open_as(&mut disp, 1001, name, dir, DEL_ACCESS);
        disp.set_delete(fh, true).unwrap();
        disp.cleanup(caller, fh, 0).unwrap();
        let child = lower_dir.join("pending/child.txt");
        std::fs::write(&child, b"x").unwrap();
        assert_eq!(
            disp.close(caller, fh),
            Err(ntstatus::STATUS_DIRECTORY_NOT_EMPTY)
        );
        assert_eq!(std::fs::read(&child).unwrap(), b"x");

        // A failed deferred deletion must release the pending state and leave no rmdir event.
        let next = open_as(&mut disp, 1001, name, dir, DEL_ACCESS);
        assert_eq!(
            disp.can_delete(caller, next),
            Err(ntstatus::STATUS_DIRECTORY_NOT_EMPTY)
        );
        assert_eq!(
            disp.set_delete(next, true),
            Err(ntstatus::STATUS_DIRECTORY_NOT_EMPTY)
        );
        finish(&mut disp, 1001, next, 0);
        drop(disp);
        shared.shutdown();
        let db = MetaDb::open_read_only(state_dir.join("meta.db")).unwrap();
        let events = db
            .query_history(&HistoryFilter {
                limit: 200,
                ..HistoryFilter::default()
            })
            .unwrap();
        assert!(!events.iter().any(|e| e.op == OpKind::Rmdir));
    }

    /// On a shared view the requesting process has typically exited by the time a bystander drops
    /// the last handle, so its identity cannot be probed at `Close`.
    #[test]
    fn shared_view_delete_keeps_identity_of_exited_requester() {
        let (_dir, lower_dir, state_dir, shared, locks, inspector) =
            setup_test_runtime_with_inspector();
        let mut disp = view(&shared, &locks, "view-shared");

        for (name, options) in [
            ("explicit.txt", 0),
            ("doc.txt", create_options::FILE_DELETE_ON_CLOSE),
            // Default-bypassed path: recorded as a bypass summary instead of an `Unlink`.
            ("node_modules/dep.js", 0),
        ] {
            let win_name = format!(r"\{}", name.replace('/', r"\"));
            // Seeded on disk so the only event per path is the delete.
            std::fs::create_dir_all(lower_dir.join(name).parent().unwrap()).unwrap();
            std::fs::write(lower_dir.join(name), b"x").unwrap();
            inspector.insert(
                2001,
                FakeProcessEntry {
                    ppid: 100,
                    image_path: None,
                    exe_name: Some("del-a.exe".into()),
                    job_handles: HashSet::from([JOB_A]),
                },
            );
            let b_fh = open_as(&mut disp, 2002, &win_name, 0, access_mask::GENERIC_READ);
            let a_fh = open_as(&mut disp, 2001, &win_name, options, DEL_ACCESS);
            if options == 0 {
                disp.set_delete(a_fh, true).unwrap();
            }
            finish(&mut disp, 2001, a_fh, 0);
            inspector.remove(2001);
            finish(&mut disp, 2002, b_fh, create_options::FSP_CLEANUP_DELETE);
            assert!(!lower_dir.join(name).exists());
        }

        drop(disp);
        shared.shutdown();
        for name in ["explicit.txt", "doc.txt"] {
            assert_eq!(
                sole_event(&state_dir, OpKind::Unlink, name),
                (
                    "s-job-a".to_string(),
                    TrustLevel::L3,
                    EvidenceSource::CgroupScope,
                    "del-a".to_string()
                ),
                "{name}"
            );
        }
        assert_eq!(
            sole_session(&state_dir, OpKind::BypassWrite, "node_modules"),
            "s-job-a"
        );
    }
}
