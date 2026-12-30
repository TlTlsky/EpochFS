//! Where the files of the merge base went on one side, taken from recorded `Rename` events.

use std::collections::BTreeMap;

use crate::model::RelPath;

use super::tree::Tree;

/// The effect of one event on the identity of paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathStep {
    /// `from`, with everything below it, replaced `to`.
    Rename {
        from: RelPath,
        to: RelPath,
    },
    Exchange {
        a: RelPath,
        b: RelPath,
    },
    /// Whatever is at `path` from now on is not what was there before.
    Remove {
        path: RelPath,
    },
    /// A recorded merge moved these paths, all at the same time.
    Moves(Vec<(RelPath, RelPath)>),
}

/// Follows the paths of `base` through `steps` and returns `old path -> new path`.
///
/// Only a path that is gone from its old place, at a place that `base` did not use, counts as
/// renamed. Saving a file by writing a temporary one and renaming it over the original does not.
#[must_use]
pub fn track_renames<'a>(
    base: &Tree,
    steps: impl IntoIterator<Item = &'a PathStep>,
    end: &Tree,
) -> BTreeMap<RelPath, RelPath> {
    // Current path -> path in `base`.
    let mut origins: BTreeMap<RelPath, RelPath> =
        base.keys().map(|p| (p.clone(), p.clone())).collect();
    for step in steps {
        match step {
            PathStep::Rename { from, to } => {
                let moved = take_subtree(&mut origins, from);
                if from != to {
                    take_subtree(&mut origins, to);
                }
                put_subtree(&mut origins, to, moved);
            }
            PathStep::Exchange { a, b } => {
                let at_a = take_subtree(&mut origins, a);
                let at_b = take_subtree(&mut origins, b);
                put_subtree(&mut origins, b, at_a);
                put_subtree(&mut origins, a, at_b);
            }
            PathStep::Remove { path } => {
                origins.remove(path);
            }
            PathStep::Moves(moves) => {
                let taken: Vec<_> = moves.iter().map(|(from, _)| origins.remove(from)).collect();
                for ((_, to), origin) in moves.iter().zip(taken) {
                    match origin {
                        Some(origin) => origins.insert(to.clone(), origin),
                        None => origins.remove(to),
                    };
                }
            }
        }
    }
    origins
        .into_iter()
        .filter(|(now, origin)| {
            now != origin
                && end.contains_key(now)
                && !end.contains_key(origin)
                && !base.contains_key(now)
        })
        .map(|(now, origin)| (origin, now))
        .collect()
}

/// Removes `root` and everything below it; the keys returned are relative to `root`.
fn take_subtree(
    origins: &mut BTreeMap<RelPath, RelPath>,
    root: &RelPath,
) -> Vec<(Option<String>, RelPath)> {
    let mut taken = Vec::new();
    if let Some(origin) = origins.remove(root) {
        taken.push((None, origin));
    }
    let prefix = format!("{root}/");
    let below: Vec<RelPath> = origins
        .range(root.clone()..)
        // `root-x` sorts between `root` and `root/x`.
        .take_while(|(path, _)| path.as_str().starts_with(root.as_str()))
        .filter(|(path, _)| path.as_str().starts_with(&prefix))
        .map(|(path, _)| path.clone())
        .collect();
    for path in below {
        let rest = path.as_str()[prefix.len()..].to_owned();
        if let Some(origin) = origins.remove(&path) {
            taken.push((Some(rest), origin));
        }
    }
    taken
}

fn put_subtree(
    origins: &mut BTreeMap<RelPath, RelPath>,
    root: &RelPath,
    items: Vec<(Option<String>, RelPath)>,
) {
    for (rest, origin) in items {
        let path = match rest {
            None => root.clone(),
            Some(rest) => {
                RelPath::new(&format!("{root}/{rest}")).expect("joins two normalized paths")
            }
        };
        origins.insert(path, origin);
    }
}
