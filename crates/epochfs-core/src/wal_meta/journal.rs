//! Day 2 (§5.3.1, §5.6.1): Durable WAL -> SQLite journal pipeline with crash replay on open.

use std::path::Path;

use serde::Serialize;

use crate::fsutil;
use crate::model::{EpochError, Result, Seq, TxId, WorkspaceEvent};
use crate::wal_meta::frame::{FrameKind, TailState, WalWriter, decode_event, encode_event};
use crate::wal_meta::sqlite::MetaDb;

const DIR_MODE: u32 = 0o700;

/// Summary produced when opening a [`Journal`] and replaying any un-materialized committed WAL txs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JournalOpenReport {
    pub wal_frames: usize,
    pub wal_valid_len: u64,
    pub torn_tail_repaired: bool,
    pub replayed_txs: usize,
    pub incomplete_txs: Vec<TxId>,
    pub invalid_txs: Vec<TxId>,
}

/// Coordinates durable `Prepare -> Payload* -> Commit -> fsync` WAL writes with SQLite indexing.
pub struct Journal {
    wal: WalWriter,
    db: MetaDb,
    next_seq: Seq,
}

impl Journal {
    /// Opens `<state_dir>/wal/wal.log` and `<state_dir>/meta.db`, replaying committed WAL txs.
    pub fn open(state_dir: impl AsRef<Path>) -> Result<(Self, JournalOpenReport)> {
        let state_dir = state_dir.as_ref();
        fsutil::ensure_private_dir(state_dir, DIR_MODE)?;

        let (wal, scan_report) = WalWriter::open(state_dir.join("wal").join("wal.log"))?;
        let mut db = MetaDb::open(state_dir.join("meta.db"))?;
        let replayed_txs = db.apply_committed(&scan_report)?;

        let mut max_seq = db.max_seq()?;
        for (_tx_id, payloads) in scan_report.committed_tx_payloads() {
            for payload in payloads {
                let ev = decode_event(payload)
                    .map_err(|e| EpochError::Storage(format!("corrupt WAL event payload: {e}")))?;
                max_seq = Some(max_seq.map_or(ev.seq, |m| m.max(ev.seq)));
            }
        }
        let next_seq = match max_seq {
            Some(m) => m
                .checked_add(1)
                .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))?,
            None => 1,
        };

        let report = JournalOpenReport {
            wal_frames: scan_report.frames.len(),
            wal_valid_len: scan_report.valid_len,
            torn_tail_repaired: matches!(scan_report.tail, TailState::Torn { .. }),
            replayed_txs,
            incomplete_txs: scan_report.incomplete_txs,
            invalid_txs: scan_report.invalid_txs,
        };

        Ok((Self { wal, db, next_seq }, report))
    }

    /// Assigns `tx_id` and consecutive `seq`s, persists to WAL + `fsync`, then materializes to SQLite.
    pub fn commit(&mut self, mut events: Vec<WorkspaceEvent>) -> Result<(TxId, Vec<Seq>)> {
        if events.is_empty() {
            return Err(EpochError::InvalidArgument(
                "cannot commit empty event batch".into(),
            ));
        }
        let new_next_seq = self
            .next_seq
            .checked_add(events.len() as u64)
            .ok_or_else(|| EpochError::Storage("event sequence overflow".into()))?;

        let tx_id = self.wal.next_tx_id()?;
        let mut seqs = Vec::with_capacity(events.len());
        let mut payloads = Vec::with_capacity(events.len());
        for (idx, ev) in events.iter_mut().enumerate() {
            let seq = self.next_seq + idx as u64;
            ev.seq = seq;
            ev.tx_id = tx_id;
            seqs.push(seq);
            payloads.push(encode_event(ev)?);
        }

        self.wal.append(FrameKind::Prepare, tx_id, &[])?;
        for payload in &payloads {
            self.wal.append(FrameKind::Payload, tx_id, payload)?;
        }
        self.wal.append(FrameKind::Commit, tx_id, &[])?;
        self.wal.sync()?;

        self.db.insert_tx(tx_id, &events)?;
        self.next_seq = new_next_seq;
        Ok((tx_id, seqs))
    }

    /// Returns a reference to the materialized [`MetaDb`].
    #[must_use]
    pub fn db(&self) -> &MetaDb {
        &self.db
    }

    /// Returns the next event `Seq` that will be assigned by [`Journal::commit`].
    #[must_use]
    pub const fn next_seq(&self) -> Seq {
        self.next_seq
    }
}
