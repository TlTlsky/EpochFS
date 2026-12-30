//! Name alerts: one side removed a name from a file, and code the other side wrote uses it.
//!
//! This is a hint for the reader and never blocks a merge. It cannot see a function that kept its
//! name and changed its behaviour; only tests can. The rule was tuned on Python and Rust code; for
//! other languages [`NameAlert::language_unverified`] is set.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::model::{FileKind, RelPath, TreeItemSnapshot};

use super::line_diff::{Interner, diff, split_lines};
use super::source_code::{Language, identifiers, language_of};
use super::tree::{Content, MAX_TEXT_BYTES, Renames, Sides, Tree, is_binary};

/// Reading stops here when looking for other uses of a removed name.
const ELSEWHERE_BUDGET_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NameAlert {
    pub name: String,
    /// `true` if the source removed the name and the target uses it, `false` the other way round.
    pub removed_by_source: bool,
    /// File, named as in the merge base, that no longer has the name.
    pub removed_in: RelPath,
    /// File of the other side with new or changed lines that use the name.
    pub used_in: RelPath,
    /// Those lines, counted from 1.
    pub lines: Vec<usize>,
    /// Whether the name still occurs in other code of the side that removed it, so that it may only
    /// have moved. `None` if there was too much code to look through.
    pub still_elsewhere: Option<bool>,
    pub language_unverified: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct AlertReport {
    pub alerts: Vec<NameAlert>,
    /// Changed code files that could not be read, so names in them were not checked.
    pub not_checked: Vec<RelPath>,
}

/// Names that a side removed: name -> files, as named in the base.
type Removed = BTreeMap<String, BTreeSet<RelPath>>;
/// Names in new or changed lines: file -> name -> line numbers.
type Used = BTreeMap<RelPath, BTreeMap<String, Vec<usize>>>;

/// Checks both directions: names that the source removed, and names that the target removed.
#[must_use]
pub fn name_alerts(sides: Sides<'_>, content: &dyn Content) -> AlertReport {
    let mut report = AlertReport::default();
    let mut skipped = BTreeSet::new();
    let mut read = |path: &RelPath, item: &TreeItemSnapshot| {
        let data = read_code(content, item);
        if data.is_none() {
            skipped.insert(path.clone());
        }
        data.flatten()
    };
    let source = changes(sides.base, sides.source, sides.source_renames, &mut read);
    let target = changes(sides.base, sides.target, sides.target_renames, &mut read);
    for (removed_by_source, removed, used, tree) in [
        (true, &source.0, &target.1, sides.source),
        (false, &target.0, &source.1, sides.target),
    ] {
        let first = report.alerts.len();
        for (used_in, names) in used {
            for (name, lines) in names {
                for removed_in in removed.get(name).into_iter().flatten() {
                    let unverified = |path| language_of(path).is_none_or(|l| !l.verified);
                    report.alerts.push(NameAlert {
                        name: name.clone(),
                        removed_by_source,
                        removed_in: removed_in.clone(),
                        used_in: used_in.clone(),
                        lines: lines.clone(),
                        still_elsewhere: None,
                        language_unverified: unverified(removed_in) || unverified(used_in),
                    });
                }
            }
        }
        look_elsewhere(&mut report.alerts[first..], tree, content);
    }
    report.not_checked = skipped.into_iter().collect();
    report
}

/// `None` if the content cannot be had, `Some(None)` if it is not text worth looking at.
fn read_code(content: &dyn Content, item: &TreeItemSnapshot) -> Option<Option<String>> {
    if item.size > MAX_TEXT_BYTES {
        return Some(None);
    }
    let data = content.read(&item.content_hash?).ok()?;
    Some((!is_binary(&data)).then(|| String::from_utf8_lossy(&data).into_owned()))
}

fn changes(
    base: &Tree,
    side: &Tree,
    renames: &Renames,
    read: &mut dyn FnMut(&RelPath, &TreeItemSnapshot) -> Option<String>,
) -> (Removed, Used) {
    let mut removed = Removed::new();
    let mut used = Used::new();
    let mut from_base = BTreeSet::new();
    let code = |path: &RelPath, item: &TreeItemSnapshot| {
        (item.kind == FileKind::File)
            .then(|| language_of(path))
            .flatten()
    };
    for (path, item) in base {
        let now = side.get_key_value(renames.get(path).unwrap_or(path));
        if let Some((now, _)) = now {
            from_base.insert(now);
        }
        let Some(language) = code(path, item) else {
            continue;
        };
        if now.is_some_and(|(_, now)| now.content_hash == item.content_hash) {
            continue;
        }
        let Some(before) = read(path, item).map(|text| language.without_comments(&text)) else {
            continue;
        };
        let after = match now.filter(|(now, item)| code(now, item).is_some()) {
            None => None,
            Some((now, item)) => match read(now, item) {
                Some(text) => Some((now, language.without_comments(&text))),
                None => continue,
            },
        };
        let mut gone: BTreeSet<&str> = identifiers(&before).collect();
        if let Some((now, after)) = &after {
            for name in identifiers(after) {
                gone.remove(name);
            }
            let names = names_in_changed_lines(&before, after, language);
            if !names.is_empty() {
                used.insert((*now).clone(), names);
            }
        }
        for name in gone {
            if !language.is_keyword(name) {
                removed
                    .entry(name.to_owned())
                    .or_default()
                    .insert(path.clone());
            }
        }
    }
    for (path, item) in side.iter().filter(|(path, _)| !from_base.contains(path)) {
        let Some(language) = code(path, item) else {
            continue;
        };
        if let Some(text) = read(path, item) {
            let names = names_in_changed_lines("", &language.without_comments(&text), language);
            used.insert(path.clone(), names);
        }
    }
    (removed, used)
}

fn names_in_changed_lines(
    before: &str,
    after: &str,
    language: &Language,
) -> BTreeMap<String, Vec<usize>> {
    let before = split_lines(before.as_bytes());
    let after_lines = split_lines(after.as_bytes());
    let mut interner = Interner::default();
    let (old, new) = (interner.intern(&before), interner.intern(&after_lines));
    let mut names: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for line in diff(&old, &new).into_iter().flat_map(|hunk| hunk.new) {
        let text = String::from_utf8_lossy(after_lines[line]);
        let unique: BTreeSet<&str> = identifiers(&text)
            .filter(|name| !language.is_keyword(name))
            .collect();
        for name in unique {
            names.entry(name.to_owned()).or_default().push(line + 1);
        }
    }
    names
}

fn look_elsewhere(alerts: &mut [NameAlert], tree: &Tree, content: &dyn Content) {
    let mut missing: BTreeSet<String> = alerts.iter().map(|a| a.name.clone()).collect();
    if missing.is_empty() {
        return;
    }
    let mut budget = ELSEWHERE_BUDGET_BYTES;
    let mut complete = true;
    for (path, item) in tree {
        let Some(language) = language_of(path).filter(|_| item.kind == FileKind::File) else {
            continue;
        };
        if missing.is_empty() {
            break;
        }
        if item.size > budget {
            complete = false;
            break;
        }
        budget -= item.size;
        match read_code(content, item) {
            None => complete = false,
            Some(None) => {}
            Some(Some(text)) => {
                for name in identifiers(&language.without_comments(&text)) {
                    missing.remove(name);
                }
            }
        }
    }
    for alert in alerts {
        alert.still_elsewhere = if missing.contains(&alert.name) {
            complete.then_some(false)
        } else {
            Some(true)
        };
    }
}
