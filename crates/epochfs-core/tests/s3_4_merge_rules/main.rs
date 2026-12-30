//! The computing part of `epochfs merge`, partly compared with Git.
//!
//! A test binary of its own: these tests start `git` thousands of times, and a child
//! holds copies of all open file descriptors until it calls `exec`. In the unit test
//! binary that made workspace locks of other tests look taken.

mod lineage_tests;
mod random_tests;
mod replay_tests;
mod rules_tests;
mod text_tests;
mod tree_tests;
