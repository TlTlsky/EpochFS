//! Which versions a branch contains, and the merge base of two versions.
//!
//! The timeline of a branch is cut into segments. A new segment starts at the event that forks the
//! branch, restores it as a whole, or merges another branch into it; those events also say what the
//! new segment descends from. Inside a segment, every version contains the ones before it. The
//! version just before a whole restore is *not* contained in the restored branch, which is why
//! merging again after undoing a merge brings the changes back.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::model::{BranchId, EpochError, Result, Seq};

const ROOT_BRANCH: &str = "main";

/// State of `branch` after event `seq`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Version {
    pub branch: BranchId,
    pub seq: Seq,
}

/// An event that changes what a branch descends from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Turn {
    Fork {
        parent: Version,
    },
    /// The whole branch was restored to `to` and no path was skipped. A partial restore is an
    /// ordinary edit; see [`Lineage::add_partial_restore`].
    Restore {
        to: Version,
    },
    Merge {
        source: Version,
    },
}

/// Side of a recorded merge through which a path is followed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeParent {
    Source,
    Target,
}

/// Part of the way from an older version to a newer one, see [`Lineage::route`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Leg {
    /// The events of `branch` with `after < seq <= through`.
    Events {
        branch: BranchId,
        after: Seq,
        through: Seq,
    },
    /// The merge event `at`, entered from one of its two parents.
    Merge { at: Version, from: MergeParent },
}

/// The result of [`Lineage::merge_base`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeBase {
    pub base: Version,
    /// The target already contains the source version.
    pub up_to_date: bool,
    /// Versions the target once had and dropped by a restore, but which the source still contains.
    /// Merging would bring those changes back.
    pub withdrawn: Vec<Version>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BaseError {
    /// Several common ancestors, none of which contains the others.
    CrissCross(Vec<Version>),
    Unrelated,
}

#[derive(Debug, Clone)]
struct Segment {
    start: Seq,
    /// `None` only for the first segment of `main`.
    turn: Option<Turn>,
}

type SegmentId<'a> = (&'a BranchId, usize);
/// Per segment, the last version of it that is contained.
type Contained<'a> = BTreeMap<SegmentId<'a>, Seq>;

/// The structural events of all branches.
#[derive(Debug, Clone)]
pub struct Lineage {
    branches: BTreeMap<BranchId, Vec<Segment>>,
    partial_restores: Vec<Version>,
}

impl Default for Lineage {
    fn default() -> Self {
        let first = Segment {
            start: 0,
            turn: None,
        };
        Self {
            branches: BTreeMap::from([(BranchId::new(ROOT_BRANCH), vec![first])]),
            partial_restores: Vec::new(),
        }
    }
}

impl Lineage {
    /// Records event `at`. Events must be added in ascending `seq` order.
    pub fn add(&mut self, at: Version, turn: Turn) -> Result<()> {
        let bad = |why: String| Err(EpochError::Storage(format!("branch history: {why}")));
        let refers_to = match &turn {
            Turn::Fork { parent } => parent,
            Turn::Restore { to } => to,
            Turn::Merge { source } => source,
        };
        if refers_to.seq >= at.seq {
            return bad(format!(
                "event {} refers to later event {}",
                at.seq, refers_to.seq
            ));
        }
        self.locate(refers_to)?;
        let known = self.branches.get(&at.branch).and_then(|s| s.last());
        match (&turn, known) {
            (Turn::Fork { .. }, None) => {}
            (Turn::Fork { .. }, Some(_)) => {
                return bad(format!("branch '{}' is forked twice", at.branch));
            }
            (_, None) => return bad(format!("branch '{}' has no fork event", at.branch)),
            (_, Some(last)) if last.start >= at.seq => {
                return bad(format!("event {} is out of order", at.seq));
            }
            _ => {}
        }
        self.branches.entry(at.branch).or_default().push(Segment {
            start: at.seq,
            turn: Some(turn),
        });
        Ok(())
    }

    /// Records a restore of some paths only, or one that skipped content it could not get.
    pub fn add_partial_restore(&mut self, at: Version) {
        self.partial_restores.push(at);
    }

    /// Partial restores of the target since a merge brought `base` into it. Paths they undid are
    /// not changed again by merging the same source once more, so the user has to know of them.
    /// Empty if `base` did not come from an earlier merge.
    pub fn partial_restores_since_merge(
        &self,
        base: &Version,
        target: &Version,
    ) -> Result<Vec<&Version>> {
        if self.contains(&self.contained(target, false)?, base)? {
            return Ok(Vec::new());
        }
        let in_target = self.contained(target, true)?;
        let mut found = Vec::new();
        for at in &self.partial_restores {
            if at.seq > base.seq && self.contains(&in_target, at)? {
                found.push(at);
            }
        }
        Ok(found)
    }

    /// Finds the latest version that both sides contain.
    pub fn merge_base(
        &self,
        source: &Version,
        target: &Version,
    ) -> Result<std::result::Result<MergeBase, BaseError>> {
        let in_source = self.contained(source, true)?;
        let in_target = self.contained(target, true)?;
        let common: Vec<Version> = in_source
            .iter()
            .filter_map(|(id, s)| {
                let seq = *s.min(in_target.get(id)?);
                Some(Version {
                    branch: id.0.clone(),
                    seq,
                })
            })
            .collect();
        let mut latest = Vec::new();
        for candidate in &common {
            let mut superseded = false;
            for other in common.iter().filter(|other| *other != candidate) {
                if self.contains(&self.contained(other, true)?, candidate)? {
                    superseded = true;
                    break;
                }
            }
            if !superseded {
                latest.push(candidate.clone());
            }
        }
        if latest.len() > 1 {
            return Ok(Err(BaseError::CrissCross(latest)));
        }
        let Some(base) = latest.pop() else {
            return Ok(Err(BaseError::Unrelated));
        };
        Ok(Ok(MergeBase {
            base,
            up_to_date: self.contains(&in_target, source)?,
            withdrawn: self.withdrawn(&in_source, &in_target, target)?,
        }))
    }

    /// Everything that `target` contained at some time, other than through a merge, that it no
    /// longer contains although the source does. An undone merge does not count: asking for the
    /// same merge again says that its changes are wanted.
    fn withdrawn(
        &self,
        in_source: &Contained<'_>,
        in_target: &Contained<'_>,
        target: &Version,
    ) -> Result<Vec<Version>> {
        let segments = self.segments(&target.branch)?;
        let mut once: Contained<'_> = BTreeMap::new();
        for (n, segment) in segments.iter().enumerate() {
            let end = segments
                .get(n + 1)
                .map_or(target.seq, |next| next.start - 1);
            if segment.start > target.seq {
                break;
            }
            let version = Version {
                branch: target.branch.clone(),
                seq: end.min(target.seq),
            };
            for (id, seq) in self.contained(&version, false)? {
                let slot = once.entry(id).or_insert(seq);
                *slot = seq.max(*slot);
            }
        }
        Ok(once
            .into_iter()
            .filter_map(|(id, once)| {
                let both = once.min(*in_source.get(&id)?);
                let still_there = in_target.get(&id).is_some_and(|now| *now >= both);
                (!still_there).then(|| Version {
                    branch: id.0.clone(),
                    seq: both,
                })
            })
            .collect())
    }

    /// The way from `from` to `to`, oldest leg first. `from` must be contained in `to`.
    pub fn route(&self, from: &Version, to: &Version) -> Result<Vec<Leg>> {
        let (origin, from_seq) = self.locate(from)?;
        let mut legs = Vec::new();
        let mut here = to.clone();
        loop {
            let ((branch, n), seq) = self.locate(&here)?;
            if (branch, n) == origin && from_seq <= seq {
                legs.push(Leg::Events {
                    branch: branch.clone(),
                    after: from_seq,
                    through: seq,
                });
                legs.reverse();
                return Ok(legs);
            }
            let segment = &self.segments(branch)?[n];
            legs.push(Leg::Events {
                branch: branch.clone(),
                after: segment.start,
                through: seq,
            });
            here = match &segment.turn {
                None => {
                    return Err(EpochError::InvalidArgument(format!(
                        "'{}@seq:{}' does not descend from '{}@seq:{}'",
                        to.branch, to.seq, from.branch, from.seq
                    )));
                }
                Some(Turn::Fork { parent: next } | Turn::Restore { to: next }) => next.clone(),
                Some(Turn::Merge { source }) => {
                    let before = Version {
                        branch: branch.clone(),
                        seq: segment.start - 1,
                    };
                    let direct = self.contains(&self.contained(&before, true)?, from)?;
                    legs.push(Leg::Merge {
                        at: Version {
                            branch: branch.clone(),
                            seq: segment.start,
                        },
                        from: if direct {
                            MergeParent::Target
                        } else {
                            MergeParent::Source
                        },
                    });
                    if direct { before } else { source.clone() }
                }
            };
        }
    }

    fn segments(&self, branch: &BranchId) -> Result<&[Segment]> {
        self.branches
            .get(branch)
            .map(Vec::as_slice)
            .ok_or_else(|| EpochError::NotFound(format!("branch '{branch}' not found")))
    }

    /// The segment `version` lies in. Versions before the fork of a branch are its parent's.
    fn locate<'a>(&'a self, version: &Version) -> Result<(SegmentId<'a>, Seq)> {
        let (mut branch, mut seq) = (&version.branch, version.seq);
        loop {
            let segments = self.segments(branch)?;
            let after = segments.partition_point(|s| s.start <= seq);
            if after > 0 {
                let (branch, _) = self
                    .branches
                    .get_key_value(branch)
                    .expect("segments() found it");
                return Ok(((branch, after - 1), seq));
            }
            let Some(Turn::Fork { parent }) = &segments[0].turn else {
                return Err(EpochError::Storage(format!(
                    "branch '{branch}' has no fork event"
                )));
            };
            seq = seq.min(parent.seq);
            branch = &parent.branch;
        }
    }

    fn contained(&self, version: &Version, through_merges: bool) -> Result<Contained<'_>> {
        let mut found: Contained<'_> = BTreeMap::new();
        let mut todo = vec![version.clone()];
        while let Some(version) = todo.pop() {
            let (id, seq) = self.locate(&version)?;
            if let Some(known) = found.get_mut(&id) {
                // The ancestors of the segment are known already.
                *known = seq.max(*known);
                continue;
            }
            found.insert(id, seq);
            let segment = &self.segments(id.0)?[id.1];
            match &segment.turn {
                None => {}
                Some(Turn::Fork { parent: next } | Turn::Restore { to: next }) => {
                    todo.push(next.clone());
                }
                Some(Turn::Merge { source }) => {
                    todo.push(Version {
                        branch: id.0.clone(),
                        seq: segment.start - 1,
                    });
                    if through_merges {
                        todo.push(source.clone());
                    }
                }
            }
        }
        Ok(found)
    }

    fn contains(&self, set: &Contained<'_>, version: &Version) -> Result<bool> {
        let (id, seq) = self.locate(version)?;
        Ok(set.get(&id).is_some_and(|last| *last >= seq))
    }
}
