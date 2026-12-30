//! Merging one branch into another.
//!
//! This directory holds the part that only computes: which version is the merge base
//! ([`lineage`]), where files moved ([`renames`]), and the three-way merge of trees ([`tree`]) and
//! of text ([`text`]). `docs/merge.md` is the specification.

pub mod alerts;
mod attributes;
pub mod commit;
mod evidence;
mod history;
mod line_diff;
pub mod lineage;
#[cfg(test)]
mod lineage_tests;
pub mod plan;
pub mod run;
pub mod trial;
#[cfg(test)]
mod random_tests;
pub mod renames;
#[cfg(test)]
mod replay_tests;
#[cfg(test)]
mod rules_tests;
mod source_code;
pub mod text;
#[cfg(test)]
mod text_tests;
pub mod tree;
#[cfg(test)]
mod tree_tests;

/// Version of the merge rules, recorded with every merge.
pub const STRATEGY_VERSION: u32 = 1;
