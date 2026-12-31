//! Merging one branch into another.
//!
//! This directory holds the part that only computes: which version is the merge base
//! ([`lineage`]), where files moved ([`renames`]), and the three-way merge of trees ([`tree`]) and
//! of text ([`text`]). `docs/merge.md` is the specification.

pub mod alerts;
pub mod attributes;
pub mod commit;
mod evidence;
mod history;
pub(crate) mod line_diff;
pub mod lineage;
pub mod plan;
pub mod renames;
pub mod run;
pub mod source_code;
pub mod text;
pub mod tree;
pub mod trial;

/// Version of the merge rules, recorded with every merge.
pub const STRATEGY_VERSION: u32 = 1;
