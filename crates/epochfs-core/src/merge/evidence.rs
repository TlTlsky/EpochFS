//! ReadSet records that bear on a merge. They are evidence shown to the user and never decide
//! anything, because most stale reads are harmless.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::model::{
    ActorId, BranchId, OpKind, ReadSources, ReadsetCoverage, RelPath, Result, SessionId,
};
use crate::readset::read_evidence;
use crate::wal_meta::MetaDb;

use super::history::{History, events_between};
use super::lineage::{Leg, Version};
use super::tree::{Sides, Tree};

/// Session ID that all Claude Code processes share when they were not started by `epochfs run`.
const SHARED_SESSION: &str = "claude-code-shared";

/// A session that changed one side read a version of a file that the other side has since changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StaleRead {
    /// Side on which the session worked.
    pub branch: BranchId,
    pub session_id: SessionId,
    pub actor_id: ActorId,
    /// The file, named as in the merge base.
    pub path: RelPath,
    /// 0 if the time is not known.
    pub first_read_ns: i64,
    pub sources: ReadSources,
    /// The session ID stands for several agents that cannot be told apart.
    pub shared_session: bool,
}

pub(super) struct Evidence {
    pub(super) stale_reads: Vec<StaleRead>,
    pub(super) coverage: ReadsetCoverage,
}

pub(super) fn collect(
    db: &MetaDb,
    history: &History,
    base: &Version,
    source: &Version,
    target: &Version,
    sides: Sides<'_>,
) -> Result<Evidence> {
    let mut stale_reads = Vec::new();
    let mut coverage = ReadsetCoverage::Complete;
    for (reader, other, other_renames) in [
        (source, sides.target, sides.target_renames),
        (target, sides.source, sides.source_renames),
    ] {
        let writers = sessions_that_wrote(db, history, base, reader)?;
        let changed = changed_files(sides.base, other, other_renames);
        let evidence = read_evidence(db, None, &reader.branch)?;
        coverage = worse(coverage, evidence.coverage);
        let mut found = BTreeMap::new();
        for entry in evidence.entries {
            let read_base = changed.get(&entry.rel_path) == Some(&Some(entry.content_hash));
            if !read_base || !writers.contains(&entry.session_id) {
                continue;
            }
            let read = StaleRead {
                branch: reader.branch.clone(),
                shared_session: entry.session_id.as_str() == SHARED_SESSION,
                session_id: entry.session_id,
                actor_id: entry.actor_id,
                path: entry.rel_path,
                first_read_ns: entry.first_read_ns,
                sources: entry.sources,
            };
            // The same content may have been read before and after the fork.
            found
                .entry((read.path.clone(), read.session_id.clone()))
                .and_modify(|known: &mut StaleRead| {
                    known.sources = known.sources.union(read.sources);
                    known.first_read_ns = known.first_read_ns.min(read.first_read_ns);
                })
                .or_insert(read);
        }
        stale_reads.extend(found.into_values());
    }
    Ok(Evidence {
        stale_reads,
        coverage,
    })
}

type Changed = BTreeMap<RelPath, Option<crate::model::ContentHash>>;

/// Files of the base whose content the side changed or dropped, with the base content.
fn changed_files(base: &Tree, side: &Tree, renames: &super::tree::Renames) -> Changed {
    base.iter()
        .filter(|(path, item)| {
            let now = side.get(renames.get(*path).unwrap_or(path));
            item.content_hash.is_some()
                && now.is_none_or(|now| now.content_hash != item.content_hash)
        })
        .map(|(path, item)| (path.clone(), item.content_hash))
        .collect()
}

fn sessions_that_wrote(
    db: &MetaDb,
    history: &History,
    base: &Version,
    side: &Version,
) -> Result<BTreeSet<SessionId>> {
    let mut sessions = BTreeSet::new();
    for leg in history.lineage.route(base, side)? {
        let Leg::Events {
            branch,
            after,
            through,
        } = leg
        else {
            continue;
        };
        for ev in events_between(db, &branch, after, through)? {
            let wrote = !matches!(
                ev.op,
                OpKind::Read | OpKind::Checkpoint | OpKind::Fork | OpKind::GitTransition
            );
            if wrote {
                sessions.insert(ev.session_id);
            }
        }
    }
    Ok(sessions)
}

const fn worse(a: ReadsetCoverage, b: ReadsetCoverage) -> ReadsetCoverage {
    use ReadsetCoverage::{Complete, Incomplete, Unknown};
    match (a, b) {
        (Unknown, _) | (_, Unknown) => Unknown,
        (Incomplete, _) | (_, Incomplete) => Incomplete,
        (Complete, Complete) => Complete,
    }
}
