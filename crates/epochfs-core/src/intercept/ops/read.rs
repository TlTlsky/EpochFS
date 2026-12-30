//! Handle reads and ReadSet recording for tracked files.

use std::sync::atomic::Ordering;

use crate::coalesce::DraftEvent;
use crate::intercept::ViewInterceptContext;
use crate::intercept::backing::{VfsErrno, errno, io_errno, read_up_to_at_into};
use crate::intercept::handles::{HandleEntry, HandleKind, TrackedWritableState, ViewSessionCore};
use crate::model::{
    ConcurrencyEventMeta, ContentHash, EventMeta, FileState, InodeId, OpKind, RelPath,
};
use crate::platform::AttributedIdentity;

#[allow(clippy::too_many_arguments)]
pub(super) fn record_tracked_readonly_read(
    ctx: &ViewInterceptContext,
    ino: u64,
    rel_path: &RelPath,
    committed_state: &FileState,
    open_identity: &AttributedIdentity,
    active_cross_writers: &[crate::model::InFlightHandleInfo],
    recorded_read_gen: u64,
) -> std::result::Result<u64, VfsErrno> {
    let Some(hash) = committed_state.content_hash else {
        return Ok(recorded_read_gen);
    };
    let cur_gen = ctx.shared.concurrency.readset_generation();
    if recorded_read_gen == cur_gen {
        return Ok(cur_gen);
    }
    let (already_recorded, checked_gen) = ctx.shared.concurrency.check_readset_recorded(
        &open_identity.session_id,
        &ctx.shared.branch_id,
        rel_path,
        hash,
    );
    let need_readset = !already_recorded;
    let need_read_ev = !active_cross_writers.is_empty()
        && !ctx.shared.concurrency.is_concurrent_read_event_emitted(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
        );
    if need_readset {
        ctx.on_external_access_with_identity(rel_path, open_identity)?;
    }
    let settled_gen = if need_read_ev {
        let seq = ctx
            .shared
            .engine
            .with_journal_mut(false, |journal| {
                let emit_read_ev = !ctx.shared.concurrency.is_concurrent_read_event_emitted(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    rel_path,
                    hash,
                );
                if emit_read_ev {
                    let ev = DraftEvent::from_identity(
                        open_identity,
                        OpKind::Read,
                        ctx.shared.branch_id.clone(),
                        rel_path.clone(),
                        InodeId(ino),
                        committed_state.clone(),
                        committed_state.clone(),
                    )
                    .with_meta(EventMeta {
                        coalesced_count: 1,
                        audit_reason: Some("concurrent_active_writer".to_string()),
                        concurrency: Some(ConcurrencyEventMeta {
                            concurrent_active_writer: true,
                            active_writers: active_cross_writers.to_vec(),
                            ..Default::default()
                        }),
                        ..EventMeta::default()
                    })
                    .into_workspace_event();
                    let receipt = journal.commit(vec![ev])?;
                    ctx.shared.concurrency.mark_concurrent_read_event_emitted(
                        &open_identity.session_id,
                        &ctx.shared.branch_id,
                        rel_path,
                        hash,
                    );
                    Ok(receipt.seqs[0])
                } else {
                    Ok(journal
                        .db()
                        .max_seq_for_branch(&ctx.shared.branch_id)?
                        .unwrap_or(0))
                }
            })
            .map_err(|_| errno::EIO)?;
        if need_readset {
            ctx.shared.engine.record_pending_readset(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                rel_path,
                hash,
                seq,
                &open_identity.actor_id,
                &open_identity.tool.tool_name,
                open_identity.trust_level,
            );
            ctx.shared.concurrency.mark_readset_recorded(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                rel_path,
                hash,
            )
        } else {
            checked_gen
        }
    } else if need_readset {
        let seq = ctx.shared.engine.current_branch_seq(&ctx.shared.branch_id);
        ctx.shared.engine.record_pending_readset(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
            seq,
            &open_identity.actor_id,
            &open_identity.tool.tool_name,
            open_identity.trust_level,
        );
        ctx.shared.concurrency.mark_readset_recorded(
            &open_identity.session_id,
            &ctx.shared.branch_id,
            rel_path,
            hash,
        )
    } else {
        checked_gen
    };
    Ok(settled_gen)
}

type PendingReadSetRecord = (AttributedIdentity, RelPath, ContentHash);

impl ViewSessionCore {
    fn read_tracked_writable_into(
        &self,
        tw: &TrackedWritableState,
        offset: u64,
        size: u32,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<(usize, Option<PendingReadSetRecord>), VfsErrno> {
        if tw.is_detached() {
            return Err(errno::ESTALE);
        }
        if let Some(ref st) = tw.staged {
            let bytes = st.read_at(offset, size).map_err(|e| io_errno(&e))?;
            let n = bytes.len();
            if buf.len() < n {
                buf.resize(n, 0);
            }
            buf[..n].copy_from_slice(&bytes);
            return Ok((n, None));
        }
        let Some(ref file) = tw.lower_file else {
            return Err(errno::EBADF);
        };
        let n = read_up_to_at_into(file, offset, size, buf)?;
        // Best-effort ReadSet capture on O_RDWR handles: O_RDWR is not opened with
        // `FOPEN_DIRECT_IO` (reply_flags=0), so the kernel page cache may serve
        // subsequent reads without invoking `read_handle`.
        let pending_readset = if !tw.dirty_flag.load(Ordering::Acquire)
            && !tw.had_trunc
            && tw.base_exists
            && !tw.opened_rel_path.is_root()
            && let Some(hash) = tw.base_hash
            && let Some(ctx) = self.intercept.as_ref()
            && !ctx.shared.concurrency.is_readset_recorded(
                &tw.open_identity.session_id,
                &ctx.shared.branch_id,
                &tw.opened_rel_path,
                hash,
            ) {
            Some((tw.open_identity.clone(), tw.opened_rel_path.clone(), hash))
        } else {
            None
        };
        Ok((n, pending_readset))
    }

    fn finish_tracked_writable_read(
        &self,
        n: usize,
        pending_readset: Option<PendingReadSetRecord>,
    ) -> std::result::Result<usize, VfsErrno> {
        if let Some((open_identity, opened_rel_path, hash)) = pending_readset
            && let Some(ctx) = self.intercept.as_ref()
        {
            let (already, _) = ctx.shared.concurrency.check_readset_recorded(
                &open_identity.session_id,
                &ctx.shared.branch_id,
                &opened_rel_path,
                hash,
            );
            if !already {
                ctx.on_external_access_with_identity(&opened_rel_path, &open_identity)?;
                let seq = ctx.shared.engine.current_branch_seq(&ctx.shared.branch_id);
                ctx.shared.engine.record_pending_readset(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    &opened_rel_path,
                    hash,
                    seq,
                    &open_identity.actor_id,
                    &open_identity.tool.tool_name,
                    open_identity.trust_level,
                );
                ctx.shared.concurrency.mark_readset_recorded(
                    &open_identity.session_id,
                    &ctx.shared.branch_id,
                    &opened_rel_path,
                    hash,
                );
            }
        }
        Ok(n)
    }

    /// Reads up to `size` bytes at `offset` from open handle `fh` into caller-owned `buf`,
    /// reusing `buf`'s capacity across calls and returning the byte count read (`&buf[..n]`).
    pub fn read_handle_into(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
        buf: &mut Vec<u8>,
    ) -> std::result::Result<usize, VfsErrno> {
        if offset < 0 {
            return Err(errno::EINVAL);
        }
        if let Some((co_fh, ref co_h)) = self.handles.checked_out
            && co_fh == fh
            && let HandleKind::TrackedWritable(tw) = &co_h.kind
        {
            let (n, pending) = self.read_tracked_writable_into(tw, offset as u64, size, buf)?;
            return self.finish_tracked_writable_read(n, pending);
        }
        let handle = match self.handles.get_entry(fh) {
            Some(HandleEntry::SharedWritable { slot, .. }) => {
                let (n, pending) = {
                    let guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                    let tw = guard.as_deref().ok_or(errno::EBADF)?;
                    self.read_tracked_writable_into(tw, offset as u64, size, buf)?
                };
                return self.finish_tracked_writable_read(n, pending);
            }
            Some(HandleEntry::Local(h)) => h,
            None => return Err(errno::EBADF),
        };
        match &handle.kind {
            HandleKind::TrackedWritable(tw) => {
                let (n, pending) = self.read_tracked_writable_into(tw, offset as u64, size, buf)?;
                self.finish_tracked_writable_read(n, pending)
            }
            HandleKind::Passthrough { file, .. } => {
                if let Some(ctx) = self.intercept.as_ref()
                    && let Some(vbytes) = ctx.shared.virtual_git_passthrough_bytes(fh)
                {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= vbytes.len() {
                        return Ok(0);
                    }
                    let end = start.saturating_add(size as usize).min(vbytes.len());
                    let slice = &vbytes[start..end];
                    if buf.len() < slice.len() {
                        buf.resize(slice.len(), 0);
                    }
                    buf[..slice.len()].copy_from_slice(slice);
                    return Ok(slice.len());
                }
                read_up_to_at_into(file, offset as u64, size, buf)
            }
            HandleKind::Bypassed { file, .. } => read_up_to_at_into(file, offset as u64, size, buf),
            HandleKind::TrackedReadOnly {
                file,
                rel_path,
                committed_state,
                open_identity,
                active_cross_writers,
                recorded_read_gen,
                inline_bytes,
            } => {
                let prev_gen = recorded_read_gen.load(Ordering::Acquire);
                let cur_gen = self
                    .intercept
                    .as_ref()
                    .map_or(prev_gen, |ctx| ctx.shared.concurrency.readset_generation());
                let n = if let Some(bytes) = inline_bytes.as_deref()
                    && prev_gen == cur_gen
                {
                    let start = usize::try_from(offset).unwrap_or(usize::MAX);
                    if start >= bytes.len() {
                        0
                    } else {
                        let end = start.saturating_add(size as usize).min(bytes.len());
                        let slice = &bytes[start..end];
                        if buf.len() < slice.len() {
                            buf.resize(slice.len(), 0);
                        }
                        buf[..slice.len()].copy_from_slice(slice);
                        slice.len()
                    }
                } else {
                    read_up_to_at_into(file, offset as u64, size, buf)?
                };
                if let Some(ctx) = self.intercept.as_ref()
                    && prev_gen != cur_gen
                {
                    let settled_gen = record_tracked_readonly_read(
                        ctx,
                        handle.ino,
                        rel_path,
                        committed_state,
                        open_identity,
                        active_cross_writers,
                        prev_gen,
                    )?;
                    if settled_gen > prev_gen {
                        recorded_read_gen.fetch_max(settled_gen, Ordering::Release);
                    }
                }
                Ok(n)
            }
        }
    }

    /// Reads up to `size` bytes at `offset` from open handle `fh`.
    pub fn read_handle(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
    ) -> std::result::Result<Vec<u8>, VfsErrno> {
        let mut buf = Vec::new();
        let n = self.read_handle_into(fh, offset, size, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Returns the committed content hash bound to an open `TrackedReadOnly` handle, if any.
    #[must_use]
    pub fn handle_content_hash(&self, fh: u64) -> Option<ContentHash> {
        match self.handles.get_entry(fh)? {
            HandleEntry::Local(h) => match &h.kind {
                HandleKind::TrackedReadOnly {
                    committed_state, ..
                } => committed_state.content_hash,
                _ => None,
            },
            HandleEntry::SharedWritable { .. } => None,
        }
    }
}
