//! Three-way merge of directory trees.
//!
//! Entries of the three trees are first paired up, following renames, into [`Row`]s: one entry of
//! the base with what became of it on each side, or one path that was added. Every row is decided
//! on its own, name, kind, mode and content separately. What only shows once all rows are placed
//! (two entries at one path, a file with entries below it, emptied directories) is checked last.
//!
//! Nothing here reads or changes a workspace. Content is requested through [`Content`].

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::coalesce::{PathRoute, PathRouter};
use crate::model::{
    ContentHash, FileKind, MergeMove, MergeResolution, RelPath, TreeDeltaEntry, TreeItemSnapshot,
};

use super::attributes::{AttributesFile, Driver, merge_driver};
use super::text::{Labels, OnOverlap, TextConflict, merge_text};

/// Files larger than this are not merged as text.
pub const MAX_TEXT_BYTES: u64 = 8 * 1024 * 1024;
/// A NUL within this prefix makes a file binary.
const BINARY_PROBE_BYTES: usize = 8000;
const IGNORE_FILE: &str = ".epochfsignore";
const ATTRIBUTES_FILE: &str = ".gitattributes";
/// Generated files for which a clean text merge does not say much.
const LOCK_FILES: &[&str] = &[
    "Cargo.lock",
    "Gemfile.lock",
    "Pipfile.lock",
    "composer.lock",
    "go.sum",
    "package-lock.json",
    "pnpm-lock.yaml",
    "poetry.lock",
    "uv.lock",
    "yarn.lock",
];

pub type Tree = BTreeMap<RelPath, TreeItemSnapshot>;
/// Path in the base -> path on one side, for entries that were renamed.
pub type Renames = BTreeMap<RelPath, RelPath>;

/// Access to file contents by hash. Errors say why the content cannot be had.
pub trait Content {
    fn read(&self, hash: &ContentHash) -> Result<Vec<u8>, String>;
    /// Whether the content can be had, without reading it into memory.
    fn check(&self, hash: &ContentHash) -> Result<(), String>;
}

/// The versions to merge.
#[derive(Debug, Clone, Copy)]
pub struct Sides<'a> {
    pub base: &'a Tree,
    pub source: &'a Tree,
    pub target: &'a Tree,
    pub source_renames: &'a Renames,
    pub target_renames: &'a Renames,
}

impl<'a> Sides<'a> {
    /// What each tree has at `path` itself, without following renames.
    fn row_at(&self, path: &RelPath) -> Row<'a> {
        Row {
            base: self.base.get_key_value(path),
            source: self.source.get_key_value(path),
            target: self.target.get_key_value(path),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct MergeOptions {
    /// Merge these files with [`OnOverlap::KeepBoth`].
    pub union_paths: BTreeSet<RelPath>,
    pub resolutions: BTreeMap<RelPath, Resolution>,
    /// Whether build directories and the like are ignored in this workspace.
    pub bypass_enabled: bool,
}

/// The user's decision for one conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolution {
    pub choice: Choice,
    /// [`Conflict::token`] of the conflict the decision was made for. If the inputs have changed
    /// since, the decision is not applied. `None` applies to any conflict at the path.
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Choice {
    Source,
    Target,
    Base,
    Content(Vec<u8>),
}

impl Choice {
    const fn name(&self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Target => "target",
            Self::Base => "base",
            Self::Content(_) => "file",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConflictKind {
    /// Both sides changed the same lines.
    Text {
        /// Both only inserted lines at every such place, as in a changelog; see `--union`.
        only_insertions: bool,
    },
    /// Both sides changed a file that is not merged as text.
    Binary,
    /// One side deleted the entry, the other one changed or renamed it.
    DeletedAndChanged {
        deleted_by_source: bool,
    },
    BothAdded,
    /// A file, directory or symlink became something else, and the other side changed it too.
    Type,
    Mode,
    SymlinkTarget,
    /// Both sides renamed the entry, to different names.
    BothRenamed,
    /// Two different entries end up at this path.
    SamePath,
    /// This is not a directory in the result, but there are entries below it.
    NotADirectory,
    ContentUnavailable {
        reason: String,
    },
    /// The versions of `.epochfsignore` disagree on whether this path is ignored.
    IgnoreRules,
    /// Both sides are valid JSON, but the merged text is not.
    InvalidJson,
}

impl ConflictKind {
    /// Whether choosing one version of the entry can settle the conflict.
    #[must_use]
    pub const fn can_be_resolved_by_choice(&self) -> bool {
        !matches!(
            self,
            Self::SamePath | Self::NotADirectory | Self::IgnoreRules
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Entry {
    pub path: RelPath,
    #[serde(flatten)]
    pub item: TreeItemSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Conflict {
    /// Where the target has the entry; if it does not, where the source or the base has it.
    pub path: RelPath,
    #[serde(flatten)]
    pub kind: ConflictKind,
    pub base: Option<Entry>,
    pub source: Option<Entry>,
    pub target: Option<Entry>,
    /// Identifies the three inputs, see [`Resolution::token`].
    pub token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Notice {
    /// One side renamed the directory; an entry that the other side added stays in the old one.
    LeftInOldDirectory {
        path: RelPath,
        old_dir: RelPath,
        new_dir: RelPath,
    },
    /// Both sides changed a generated lock file. It should be generated again.
    RegenerateLockFile { path: RelPath },
    /// `.gitattributes` names a merge driver that EpochFS does not have; merged as text.
    UnknownMergeDriver { path: RelPath, driver: String },
    /// The decision was made for other versions of the file and was not applied.
    StaleResolution { path: RelPath },
    /// There is no conflict at this path that a decision could settle.
    UnusedResolution { path: RelPath },
}

/// The outcome of [`merge_trees`]. Usable only if there are no conflicts.
#[derive(Debug, Clone, Default)]
pub struct TreeMerge {
    pub result: Tree,
    /// Changes `target -> result`, ordered by path.
    pub deltas: Vec<TreeDeltaEntry>,
    pub moves: Vec<MergeMove>,
    /// Contents that exist on neither side and have to be stored before the merge is committed.
    pub new_contents: BTreeMap<ContentHash, Vec<u8>>,
    pub text_merged: Vec<RelPath>,
    pub resolved: Vec<MergeResolution>,
    pub conflicts: Vec<Conflict>,
    pub notices: Vec<Notice>,
}

/// What became of one entry on each side.
#[derive(Debug, Clone, Copy, Default)]
struct Row<'a> {
    base: Found<'a>,
    source: Found<'a>,
    target: Found<'a>,
}

impl Row<'_> {
    fn path(&self) -> Option<&RelPath> {
        Some(self.target.or(self.source).or(self.base)?.0)
    }

    fn token(&self) -> String {
        let inputs = [self.base, self.source, self.target];
        let json = serde_json::to_vec(&inputs).expect("paths and hashes serialize");
        ContentHash::of(&json).to_hex()[..16].to_owned()
    }

    fn conflict(&self, path: &RelPath, kind: ConflictKind) -> Conflict {
        let entry = |side: Option<(&RelPath, &TreeItemSnapshot)>| {
            side.map(|(path, item)| Entry {
                path: path.clone(),
                item: item.clone(),
            })
        };
        Conflict {
            path: path.clone(),
            kind,
            base: entry(self.base),
            source: entry(self.source),
            target: entry(self.target),
            token: self.token(),
        }
    }
}

/// Merges the changes `base -> source` into `target`.
#[must_use]
pub fn merge_trees(sides: Sides<'_>, content: &dyn Content, options: &MergeOptions) -> TreeMerge {
    let rows = pair_up(sides);
    let mut merge = Merger {
        sides,
        content,
        options,
        unused: options.resolutions.keys().collect(),
        attributes: BTreeMap::new(),
        out: TreeMerge::default(),
    };
    for row in &rows {
        merge.place(row);
    }
    merge.keep_needed_directories();
    merge.note_old_directories();
    merge.out.deltas = deltas(sides.target, &merge.out.result);
    merge.check_ignore_rules();
    merge.check_contents_available();
    merge.finish()
}

type Found<'a> = Option<(&'a RelPath, &'a TreeItemSnapshot)>;

fn pair_up(sides: Sides<'_>) -> Vec<Row<'_>> {
    fn follow<'a>(path: &RelPath, renames: &Renames, tree: &'a Tree) -> Found<'a> {
        tree.get_key_value(renames.get(path).unwrap_or(path))
    }
    fn added<'a>(path: &RelPath, known: &BTreeSet<&RelPath>, tree: &'a Tree) -> Found<'a> {
        tree.get_key_value(path)
            .filter(|(path, _)| !known.contains(path))
    }
    let mut rows: Vec<Row<'_>> = sides
        .base
        .iter()
        .map(|(path, item)| Row {
            base: Some((path, item)),
            source: follow(path, sides.source_renames, sides.source),
            target: follow(path, sides.target_renames, sides.target),
        })
        .collect();
    let in_source: BTreeSet<&RelPath> = rows.iter().filter_map(|r| Some(r.source?.0)).collect();
    let in_target: BTreeSet<&RelPath> = rows.iter().filter_map(|r| Some(r.target?.0)).collect();
    let paths: BTreeSet<&RelPath> = sides.source.keys().chain(sides.target.keys()).collect();
    rows.extend(
        paths
            .into_iter()
            .map(|path| Row {
                base: None,
                source: added(path, &in_source, sides.source),
                target: added(path, &in_target, sides.target),
            })
            .filter(|row| row.source.is_some() || row.target.is_some()),
    );
    rows
}

/// Whether two entries are the same apart from their path. Unknown content equals nothing.
fn same_item(a: &TreeItemSnapshot, b: &TreeItemSnapshot) -> bool {
    a.kind == b.kind && same_mode(a, b) && same_content(a, b)
}

fn same_mode(a: &TreeItemSnapshot, b: &TreeItemSnapshot) -> bool {
    a.mode == b.mode || (a.kind == FileKind::Symlink && b.kind == FileKind::Symlink)
}

fn same_content(a: &TreeItemSnapshot, b: &TreeItemSnapshot) -> bool {
    a.kind == FileKind::Dir || (a.content_hash.is_some() && a.content_hash == b.content_hash)
}

/// The three-way rule for one property: a change wins over no change. `None` if both changed it.
fn pick<T: PartialEq>(base: T, source: T, target: T) -> Option<T> {
    if source == target || source == base {
        Some(target)
    } else if target == base {
        Some(source)
    } else {
        None
    }
}

/// What a row turns into. With conflicts, `entry` only stands in for the missing decision.
struct Decision {
    entry: Option<(RelPath, TreeItemSnapshot)>,
    conflicts: Vec<ConflictKind>,
    text_merged: bool,
}

impl Decision {
    fn clean(entry: Found<'_>) -> Self {
        Self {
            entry: entry.map(|(path, item)| (path.clone(), item.clone())),
            conflicts: Vec::new(),
            text_merged: false,
        }
    }

    fn conflict(kind: ConflictKind, stand_in: Found<'_>) -> Self {
        Self {
            conflicts: vec![kind],
            ..Self::clean(stand_in)
        }
    }
}

struct Merger<'a> {
    sides: Sides<'a>,
    content: &'a dyn Content,
    options: &'a MergeOptions,
    unused: BTreeSet<&'a RelPath>,
    /// `.gitattributes` files of the target that were read, by directory.
    attributes: BTreeMap<String, Option<Vec<u8>>>,
    out: TreeMerge,
}

impl Merger<'_> {
    fn place(&mut self, row: &Row<'_>) {
        let Some(row_path) = row.path() else { return };
        let mut decision = self.decide(row);
        if !decision.conflicts.is_empty() {
            decision = self.apply_resolution(row, row_path, decision);
        }
        for kind in decision.conflicts {
            self.out.conflicts.push(row.conflict(row_path, kind));
        }
        let Some((path, item)) = decision.entry else {
            return;
        };
        if decision.text_merged {
            self.out.text_merged.push(path.clone());
        }
        let source_path = row.source.map(|(p, _)| p);
        let target_path = row.target.map(|(p, _)| p);
        if [source_path, target_path]
            .iter()
            .any(|p| p.is_some_and(|p| *p != path))
        {
            self.out.moves.push(MergeMove {
                source_path: source_path.cloned(),
                target_path: target_path.cloned(),
                result_path: path.clone(),
            });
        }
        match self.out.result.get(&path) {
            None => {
                self.out.result.insert(path, item);
            }
            // Directories have no identity, so two of them simply become one.
            Some(other) if other.kind == FileKind::Dir && same_item(other, &item) => {}
            Some(_) => {
                let conflict = row.conflict(&path, ConflictKind::SamePath);
                self.out.conflicts.push(conflict);
            }
        }
    }

    fn decide(&mut self, row: &Row<'_>) -> Decision {
        let unchanged = |side: Found<'_>| match (row.base, side) {
            (Some((base_path, base)), Some((path, item))) => {
                base_path == path && same_item(base, item)
            }
            _ => false,
        };
        match (row.base, row.source, row.target) {
            (None, side, None) | (None, None, side) => Decision::clean(side),
            (Some(_), None, None) => Decision::clean(None),
            (Some(_), None, target) if unchanged(target) => Decision::clean(None),
            (Some(_), source, None) if unchanged(source) => Decision::clean(None),
            (Some(_), None, target) => Decision::conflict(
                ConflictKind::DeletedAndChanged {
                    deleted_by_source: true,
                },
                target,
            ),
            (Some(_), Some(_), None) => Decision::conflict(
                ConflictKind::DeletedAndChanged {
                    deleted_by_source: false,
                },
                None,
            ),
            (None, Some((path, source)), Some((_, target))) => {
                self.both_added(row, path, source, target)
            }
            (Some(base), Some(source), Some(target)) => self.both_have(base, source, target),
        }
    }

    fn both_added(
        &mut self,
        row: &Row<'_>,
        path: &RelPath,
        source: &TreeItemSnapshot,
        target: &TreeItemSnapshot,
    ) -> Decision {
        if same_item(source, target) {
            return Decision::clean(row.target);
        }
        if source.kind == target.kind && same_content(source, target) {
            return Decision::conflict(ConflictKind::Mode, row.target);
        }
        let both_files = source.kind == FileKind::File && target.kind == FileKind::File;
        if both_files && source.mode == target.mode {
            let driver = match self.driver(path) {
                Ok(driver) => driver,
                Err(kind) => return Decision::conflict(kind, row.target),
            };
            if driver == Driver::Union {
                return match self.merge_files(path, &driver, None, source, target) {
                    Ok(item) => Decision {
                        text_merged: true,
                        ..Decision::clean(Some((path, &item)))
                    },
                    Err(kind) => Decision::conflict(kind, row.target),
                };
            }
        }
        Decision::conflict(ConflictKind::BothAdded, row.target)
    }

    fn both_have(
        &mut self,
        (base_path, base): (&RelPath, &TreeItemSnapshot),
        (source_path, source): (&RelPath, &TreeItemSnapshot),
        (target_path, target): (&RelPath, &TreeItemSnapshot),
    ) -> Decision {
        let mut conflicts = Vec::new();
        let path = pick(base_path, source_path, target_path).unwrap_or_else(|| {
            conflicts.push(ConflictKind::BothRenamed);
            target_path
        });
        if source.kind != base.kind || target.kind != base.kind {
            let item = if same_item(source, base) || same_item(source, target) {
                target
            } else if same_item(target, base) {
                source
            } else {
                conflicts.push(ConflictKind::Type);
                target
            };
            return Decision {
                conflicts,
                ..Decision::clean(Some((path, item)))
            };
        }
        let mut item = target.clone();
        if !same_mode(source, target) {
            match pick(base.mode, source.mode, target.mode) {
                Some(mode) => item.mode = mode,
                None => conflicts.push(ConflictKind::Mode),
            }
        }
        let mut text_merged = false;
        if same_content(source, target) || same_content(source, base) {
            // The target has the wanted content.
        } else if same_content(target, base) {
            (item.content_hash, item.size) = (source.content_hash, source.size);
        } else if base.kind == FileKind::Symlink {
            conflicts.push(ConflictKind::SymlinkTarget);
        } else {
            let merged = self
                .driver(target_path)
                .and_then(|d| self.merge_files(target_path, &d, Some(base), source, target));
            match merged {
                Ok(merged) => {
                    (item.content_hash, item.size) = (merged.content_hash, merged.size);
                    text_merged = true;
                }
                Err(kind) => conflicts.push(kind),
            }
        }
        Decision {
            entry: Some((path.clone(), item)),
            conflicts,
            text_merged,
        }
    }

    /// Merges two different contents of the file at `path`; the mode of the result is `target`'s.
    fn merge_files(
        &mut self,
        path: &RelPath,
        driver: &Driver,
        base: Option<&TreeItemSnapshot>,
        source: &TreeItemSnapshot,
        target: &TreeItemSnapshot,
    ) -> Result<TreeItemSnapshot, ConflictKind> {
        let on_overlap = match driver {
            Driver::Binary => return Err(ConflictKind::Binary),
            Driver::Union => OnOverlap::KeepBoth,
            Driver::Text | Driver::Unknown(_) => OnOverlap::Conflict,
        };
        if [Some(source), Some(target), base]
            .iter()
            .flatten()
            .any(|item| item.size > MAX_TEXT_BYTES)
        {
            return Err(ConflictKind::Binary);
        }
        let read = |name: &str, item: &TreeItemSnapshot| {
            item.content_hash
                .ok_or_else(|| "its content was not recorded".to_owned())
                .and_then(|hash| self.content.read(&hash))
                .map_err(|why| ConflictKind::ContentUnavailable {
                    reason: format!("{name} version: {why}"),
                })
        };
        let base = base.map_or(Ok(Vec::new()), |base| read("base", base))?;
        let theirs = read("source", source)?;
        let ours = read("target", target)?;
        if [&base, &theirs, &ours].into_iter().any(|c| is_binary(c)) {
            return Err(ConflictKind::Binary);
        }
        let labels = Labels {
            source: "source",
            target: "target",
        };
        let merged = merge_text(&base, &theirs, &ours, on_overlap, labels);
        if !merged.conflicts.is_empty() {
            return Err(ConflictKind::Text {
                only_insertions: merged
                    .conflicts
                    .iter()
                    .all(|c: &TextConflict| c.only_insertions),
            });
        }
        let is_json = |data: &[u8]| serde_json::from_slice::<serde::de::IgnoredAny>(data).is_ok();
        if path.as_str().ends_with(".json")
            && !is_json(&merged.merged)
            && is_json(&theirs)
            && is_json(&ours)
        {
            return Err(ConflictKind::InvalidJson);
        }

        if LOCK_FILES.contains(&file_name(path)) {
            self.out
                .notices
                .push(Notice::RegenerateLockFile { path: path.clone() });
        }
        if let Driver::Unknown(driver) = driver {
            self.out.notices.push(Notice::UnknownMergeDriver {
                path: path.clone(),
                driver: driver.clone(),
            });
        }
        let mut item = target.clone();
        self.set_content(&mut item, merged.merged);
        Ok(item)
    }

    fn set_content(&mut self, item: &mut TreeItemSnapshot, data: Vec<u8>) {
        let hash = ContentHash::of(&data);
        item.content_hash = Some(hash);
        item.size = data.len() as u64;
        self.out.new_contents.insert(hash, data);
    }

    /// Looks up how to merge `path`. Only the target's `.gitattributes` count, so that the branch
    /// being merged cannot relax the rules for its own merge.
    fn driver(&mut self, path: &RelPath) -> Result<Driver, ConflictKind> {
        if self.options.union_paths.contains(path) {
            return Ok(Driver::Union);
        }
        let mut files = Vec::new();
        for dir in std::iter::once("").chain(ancestors(path)) {
            if !self.attributes.contains_key(dir) {
                let at = join(dir, ATTRIBUTES_FILE);
                let hash = self
                    .sides
                    .target
                    .get(&at)
                    .filter(|item| item.kind == FileKind::File)
                    .map(|item| item.content_hash);
                let content = match hash {
                    None => None,
                    Some(hash) => Some(
                        hash.ok_or_else(|| "its content was not recorded".to_owned())
                            .and_then(|hash| self.content.read(&hash))
                            .map_err(|why| ConflictKind::ContentUnavailable {
                                reason: format!("merge rules in {at}: {why}"),
                            })?,
                    ),
                };
                self.attributes.insert(dir.to_owned(), content);
            }
            if let Some(content) = &self.attributes[dir] {
                files.push(AttributesFile {
                    dir: dir.to_owned(),
                    content: content.clone(),
                });
            }
        }
        Ok(merge_driver(&files, path))
    }

    fn apply_resolution(&mut self, row: &Row<'_>, path: &RelPath, decision: Decision) -> Decision {
        let Some(resolution) = self.options.resolutions.get(path) else {
            return decision;
        };
        self.unused.remove(path);
        if resolution
            .token
            .as_ref()
            .is_some_and(|token| *token != row.token())
        {
            self.out
                .notices
                .push(Notice::StaleResolution { path: path.clone() });
            return decision;
        }
        // If only the content is in question, keep the merged name and mode.
        let only_content = decision.conflicts.iter().all(|kind| {
            matches!(
                kind,
                ConflictKind::Text { .. }
                    | ConflictKind::Binary
                    | ConflictKind::SymlinkTarget
                    | ConflictKind::InvalidJson
                    | ConflictKind::ContentUnavailable { .. }
            )
        });
        let chosen = match &resolution.choice {
            Choice::Source => row.source,
            Choice::Target => row.target,
            Choice::Base => row.base,
            Choice::Content(_) => row.target.or(row.source).or(row.base),
        };
        let mut entry = match (decision.entry, chosen) {
            (Some((path, mut item)), Some((_, chosen))) if only_content => {
                (item.content_hash, item.size) = (chosen.content_hash, chosen.size);
                Some((path, item))
            }
            (_, chosen) => chosen.map(|(path, item)| (path.clone(), item.clone())),
        };
        if let (Choice::Content(data), Some((_, item))) = (&resolution.choice, &mut entry) {
            if item.kind != FileKind::File {
                item.kind = FileKind::File;
                item.mode = 0o644;
            }
            self.set_content(item, data.clone());
        }
        self.out.resolved.push(MergeResolution {
            rel_path: path.clone(),
            choice: resolution.choice.name().to_owned(),
        });
        Decision {
            entry,
            conflicts: Vec::new(),
            text_merged: false,
        }
    }

    /// Restores directories that one side removed but in which the result has entries, and reports
    /// entries below something that is not a directory.
    fn keep_needed_directories(&mut self) {
        let mut needed: BTreeSet<RelPath> = BTreeSet::new();
        for path in self.out.result.keys() {
            for dir in ancestors(path) {
                needed.insert(RelPath::new(dir).expect("prefix of a normalized path"));
            }
        }
        let Sides {
            base,
            source,
            target,
            ..
        } = self.sides;
        for dir in needed {
            match self.out.result.get(&dir) {
                Some(item) if item.kind == FileKind::Dir => {}
                // Choosing the directory may already be up to the user.
                Some(_) if self.out.conflicts.iter().any(|c| c.path == dir) => {}
                Some(_) => {
                    let row = self.sides.row_at(&dir);
                    let conflict = row.conflict(&dir, ConflictKind::NotADirectory);
                    self.out.conflicts.push(conflict);
                }
                None => {
                    let known = [target, source, base]
                        .into_iter()
                        .filter_map(|tree| tree.get(&dir))
                        .find(|item| item.kind == FileKind::Dir);
                    if let Some(item) = known {
                        self.out.result.insert(dir, item.clone());
                    }
                }
            }
        }
    }

    fn note_old_directories(&mut self) {
        let sides = [
            (self.sides.source_renames, self.sides.target),
            (self.sides.target_renames, self.sides.source),
        ];
        for (renames, other) in sides {
            let moved: BTreeMap<&RelPath, &RelPath> = renames
                .iter()
                .filter(|(old, _)| {
                    self.sides
                        .base
                        .get(*old)
                        .is_some_and(|item| item.kind == FileKind::Dir)
                })
                .collect();
            if moved.is_empty() {
                continue;
            }
            for (path, item) in other {
                if item.kind == FileKind::Dir || self.out.result.get(path) != Some(item) {
                    continue;
                }
                let old_dir = ancestors(path)
                    .filter_map(|dir| RelPath::new(dir).ok())
                    .filter(|dir| moved.contains_key(dir))
                    .last();
                if let Some(old_dir) = old_dir {
                    self.out.notices.push(Notice::LeftInOldDirectory {
                        path: path.clone(),
                        new_dir: moved[&old_dir].clone(),
                        old_dir,
                    });
                }
            }
        }
    }

    /// A path that some version of `.epochfsignore` ignores is not versioned under those rules, so
    /// a change of it could be lost or could not be applied.
    fn check_ignore_rules(&mut self) {
        let at = RelPath::new(IGNORE_FILE).expect("valid name");
        let trees = [self.sides.source, self.sides.target, &self.out.result];
        let versions = trees.map(|tree| tree.get(&at).cloned());
        if versions[0] == versions[1] {
            return;
        }
        let mut routers = Vec::new();
        for version in versions {
            let text = version.map_or(Ok(None), |item| {
                let hash = item.content_hash.ok_or("its content was not recorded")?;
                let data = match self.out.new_contents.get(&hash) {
                    Some(data) => data.clone(),
                    None => self.content.read(&hash)?,
                };
                String::from_utf8(data)
                    .map(Some)
                    .map_err(|_| "it is not UTF-8".to_owned())
            });
            match text {
                Ok(text) => routers.push(PathRouter::load_from_ignore_text(
                    text.as_deref(),
                    self.options.bypass_enabled,
                )),
                Err(reason) => {
                    let conflict = self
                        .sides
                        .row_at(&at)
                        .conflict(&at, ConflictKind::ContentUnavailable { reason });
                    self.out.conflicts.push(conflict);
                    return;
                }
            }
        }
        let source_changes = deltas(self.sides.base, self.sides.source);
        let mut paths: BTreeSet<&RelPath> = BTreeSet::new();
        for (delta, applied) in source_changes
            .iter()
            .map(|d| (d, false))
            .chain(self.out.deltas.iter().map(|d| (d, true)))
        {
            let tracked: Vec<bool> = routers
                .iter()
                .map(|r| r.route(&delta.rel_path) == PathRoute::Tracked)
                .collect();
            let all = tracked.iter().all(|t| *t);
            let none = !tracked.iter().any(|t| *t);
            if !all && (applied || !none) {
                paths.insert(&delta.rel_path);
            }
        }
        let conflicts: Vec<Conflict> = paths
            .into_iter()
            .map(|path| {
                self.sides
                    .row_at(path)
                    .conflict(path, ConflictKind::IgnoreRules)
            })
            .collect();
        self.out.conflicts.extend(conflicts);
    }

    fn check_contents_available(&mut self) {
        let mut conflicts = Vec::new();
        for delta in &self.out.deltas {
            let Some(after) = delta.after.as_ref().filter(|i| i.kind != FileKind::Dir) else {
                continue;
            };
            let unchanged = |before: &TreeItemSnapshot| same_content(before, after);
            if delta.before.as_ref().is_some_and(unchanged) {
                continue;
            }
            let state = match after.content_hash {
                None => Err("its content was not recorded".to_owned()),
                Some(hash) if self.out.new_contents.contains_key(&hash) => Ok(()),
                Some(hash) => self.content.check(&hash),
            };
            if let Err(reason) = state {
                conflicts.push(
                    self.sides
                        .row_at(&delta.rel_path)
                        .conflict(&delta.rel_path, ConflictKind::ContentUnavailable { reason }),
                );
            }
        }
        self.out.conflicts.extend(conflicts);
    }

    fn finish(mut self) -> TreeMerge {
        for path in self.unused {
            self.out
                .notices
                .push(Notice::UnusedResolution { path: path.clone() });
        }
        // Contents of rows that did not make it into the result.
        let used: BTreeSet<ContentHash> = self
            .out
            .result
            .values()
            .filter_map(|item| item.content_hash)
            .collect();
        self.out.new_contents.retain(|hash, _| used.contains(hash));
        self.out.conflicts.sort_by(|a, b| a.path.cmp(&b.path));
        self.out
            .moves
            .sort_by(|a, b| a.result_path.cmp(&b.result_path));
        self.out.text_merged.sort();
        self.out
    }
}

/// The changes that turn `before` into `after`, ordered by path.
#[must_use]
pub fn deltas(before: &Tree, after: &Tree) -> Vec<TreeDeltaEntry> {
    let paths: BTreeSet<&RelPath> = before.keys().chain(after.keys()).collect();
    paths
        .into_iter()
        .filter(|path| before.get(*path) != after.get(*path))
        .map(|path| TreeDeltaEntry {
            rel_path: path.clone(),
            before: before.get(path).cloned(),
            after: after.get(path).cloned(),
        })
        .collect()
}

pub(super) fn is_binary(data: &[u8]) -> bool {
    data[..data.len().min(BINARY_PROBE_BYTES)].contains(&0)
}

/// Every directory above `path`, from the top down.
fn ancestors(path: &RelPath) -> impl Iterator<Item = &str> {
    let path = path.as_str();
    path.match_indices('/').map(move |(at, _)| &path[..at])
}

fn file_name(path: &RelPath) -> &str {
    let path = path.as_str();
    path.rsplit('/').next().unwrap_or(path)
}

fn join(dir: &str, name: &str) -> RelPath {
    let path = if dir.is_empty() {
        name.to_owned()
    } else {
        format!("{dir}/{name}")
    };
    RelPath::new(&path).expect("joins normalized parts")
}
