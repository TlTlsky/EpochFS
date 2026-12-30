//! Three-way merge of text by lines (diff3).

use std::ops::Range;

use super::line_diff::{Hunk, Interner, diff, split_lines};

/// Conflicts at most this many common lines apart are reported as one.
const JOIN_DISTANCE: usize = 3;

/// What to do where both sides changed the same lines differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnOverlap {
    /// Report a conflict.
    Conflict,
    /// Keep the target's lines followed by the source's lines (`merge=union`).
    KeepBoth,
}

/// Lines (0-based, half-open) of one conflict in each input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextConflict {
    pub source: Range<usize>,
    pub target: Range<usize>,
    /// Both sides only inserted lines here, so keeping both may be what the user wants.
    pub only_insertions: bool,
}

/// Result of [`merge_text`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextMerge {
    /// The merged text. With conflicts, it contains git-style conflict markers.
    pub merged: Vec<u8>,
    pub conflicts: Vec<TextConflict>,
}

/// Names shown after the conflict markers.
#[derive(Debug, Clone, Copy)]
pub struct Labels<'a> {
    pub source: &'a str,
    pub target: &'a str,
}

#[derive(Debug)]
enum Piece {
    /// Lines that both results share.
    Common(Range<usize>),
    /// Lines that only the target changed. Empty if it removed them.
    Target(Range<usize>),
    /// Lines that only the source changed. Empty if it removed them.
    Source(Range<usize>),
    Conflict(TextConflict),
}

/// Merges the changes `base -> source` and `base -> target`.
///
/// Edits of the two sides that overlap or touch, without a common line in between, conflict unless
/// they produce the same text. Whether that happens, and the text if it does not, is the same as for
/// `git merge-file target base source`. Where a conflict starts and ends among repeated lines such
/// as `}` can differ slightly from git.
#[must_use]
pub fn merge_text(
    base: &[u8],
    source: &[u8],
    target: &[u8],
    on_overlap: OnOverlap,
    labels: Labels<'_>,
) -> TextMerge {
    let (base, source, target) = (split_lines(base), split_lines(source), split_lines(target));
    let mut interner = Interner::default();
    let base_ids = interner.intern(&base);
    let source_ids = interner.intern(&source);
    let target_ids = interner.intern(&target);
    let pieces = join_near_conflicts(plan(&base_ids, &source_ids, &target_ids), &target);
    render(pieces, &source, &target, on_overlap, labels)
}

fn plan(base: &[u32], source: &[u32], target: &[u32]) -> Vec<Piece> {
    let s_hunks = diff(base, source);
    let t_hunks = diff(base, target);
    let (mut si, mut ti) = (0, 0);
    // First line of each file that is not covered by `pieces` yet.
    let (mut b_pos, mut s_pos, mut t_pos) = (0, 0, 0);
    let mut pieces = Vec::new();

    loop {
        let start = match (s_hunks.get(si), t_hunks.get(ti)) {
            (None, None) => break,
            (Some(h), None) | (None, Some(h)) => h.old.start,
            (Some(s), Some(t)) => s.old.start.min(t.old.start),
        };
        // Grow the region over every hunk that overlaps or touches it.
        let mut end = start;
        let (s_first, t_first) = (si, ti);
        loop {
            if let Some(h) = s_hunks.get(si).filter(|h| h.old.start <= end) {
                end = end.max(h.old.end);
                si += 1;
            } else if let Some(h) = t_hunks.get(ti).filter(|h| h.old.start <= end) {
                end = end.max(h.old.end);
                ti += 1;
            } else {
                break;
            }
        }
        let unchanged = start - b_pos;
        pieces.push(Piece::Common(t_pos..t_pos + unchanged));
        let region = |hunks: &[Hunk], from: usize| {
            let grown: usize = hunks.iter().map(|h| h.new.len()).sum();
            let shrunk: usize = hunks.iter().map(|h| h.old.len()).sum();
            from..from + (end - start) + grown - shrunk
        };
        let s_region = region(&s_hunks[s_first..si], s_pos + unchanged);
        let t_region = region(&t_hunks[t_first..ti], t_pos + unchanged);
        (b_pos, s_pos, t_pos) = (end, s_region.end, t_region.end);

        if s_first == si {
            pieces.push(Piece::Target(t_region));
        } else if t_first == ti {
            pieces.push(Piece::Source(s_region));
        } else {
            refine(
                source,
                target,
                s_region,
                t_region,
                start == end,
                &mut pieces,
            );
        }
    }
    pieces.push(Piece::Common(t_pos..target.len()));
    pieces
}

/// Narrows a region changed by both sides to the lines in which the two results differ.
fn refine(
    source: &[u32],
    target: &[u32],
    s_region: Range<usize>,
    t_region: Range<usize>,
    only_insertions: bool,
    pieces: &mut Vec<Piece>,
) {
    let mut t_pos = t_region.start;
    for hunk in diff(&target[t_region.clone()], &source[s_region.clone()]) {
        let t = t_region.start + hunk.old.start..t_region.start + hunk.old.end;
        pieces.push(Piece::Common(t_pos..t.start));
        t_pos = t.end;
        pieces.push(Piece::Conflict(TextConflict {
            source: s_region.start + hunk.new.start..s_region.start + hunk.new.end,
            target: t,
            only_insertions,
        }));
    }
    pieces.push(Piece::Common(t_pos..t_region.end));
}

/// Joins conflicts that have only a few common lines, or only lines without letters and digits,
/// between them. One larger conflict is easier to read than several that split a statement.
fn join_near_conflicts(pieces: Vec<Piece>, target: &[&[u8]]) -> Vec<Piece> {
    let mut out: Vec<Piece> = Vec::with_capacity(pieces.len());
    for piece in pieces {
        if let Piece::Common(lines) = &piece {
            // Neighbouring regions leave adjacent, possibly empty, runs of common lines.
            if let Some(Piece::Common(previous)) = out.last_mut() {
                previous.end = lines.end;
            } else if !lines.is_empty() {
                out.push(piece);
            }
            continue;
        }
        let Piece::Conflict(next) = &piece else {
            out.push(piece);
            continue;
        };
        let between = match out.last() {
            Some(Piece::Common(lines)) => lines.clone(),
            _ => next.target.start..next.target.start,
        };
        let previous = out.len().checked_sub(1 + usize::from(!between.is_empty()));
        let near = between.len() <= JOIN_DISTANCE
            || !target[between]
                .iter()
                .any(|line| line.iter().any(u8::is_ascii_alphanumeric));
        if near
            && let Some(at) = previous
            && let Piece::Conflict(joined) = &mut out[at]
        {
            joined.source.end = next.source.end;
            joined.target.end = next.target.end;
            joined.only_insertions &= next.only_insertions;
            out.truncate(at + 1);
        } else {
            out.push(piece);
        }
    }
    out
}

fn render(
    pieces: Vec<Piece>,
    source: &[&[u8]],
    target: &[&[u8]],
    on_overlap: OnOverlap,
    labels: Labels<'_>,
) -> TextMerge {
    let mut merged = Vec::new();
    let mut conflicts = Vec::new();
    for piece in pieces {
        match piece {
            Piece::Common(lines) | Piece::Target(lines) => copy(&mut merged, &target[lines]),
            Piece::Source(lines) => copy(&mut merged, &source[lines]),
            Piece::Conflict(c) => {
                let newline = newline_near(target, c.target.start)
                    .or_else(|| newline_near(source, c.source.start))
                    .unwrap_or(b"\n");
                if on_overlap == OnOverlap::KeepBoth {
                    copy(&mut merged, &target[c.target.clone()]);
                    end_line(&mut merged, target, &c.target, newline);
                    copy(&mut merged, &source[c.source]);
                    continue;
                }
                let marker = |out: &mut Vec<u8>, mark: &str, label: &str| {
                    out.extend_from_slice(mark.as_bytes());
                    if !label.is_empty() {
                        out.push(b' ');
                        out.extend_from_slice(label.as_bytes());
                    }
                    out.extend_from_slice(newline);
                };
                marker(&mut merged, "<<<<<<<", labels.target);
                copy(&mut merged, &target[c.target.clone()]);
                end_line(&mut merged, target, &c.target, newline);
                marker(&mut merged, "=======", "");
                copy(&mut merged, &source[c.source.clone()]);
                end_line(&mut merged, source, &c.source, newline);
                marker(&mut merged, ">>>>>>>", labels.source);
                conflicts.push(c);
            }
        }
    }
    TextMerge { merged, conflicts }
}

fn copy(out: &mut Vec<u8>, lines: &[&[u8]]) {
    for line in lines {
        out.extend_from_slice(line);
    }
}

/// Terminates the last line of `range` if the file ended there without a newline.
fn end_line(out: &mut Vec<u8>, lines: &[&[u8]], range: &Range<usize>, newline: &[u8]) {
    if lines[range.clone()]
        .last()
        .is_some_and(|line| !line.ends_with(b"\n"))
    {
        out.extend_from_slice(newline);
    }
}

/// The line terminator used just before line `at`, if the file has any there.
fn newline_near(lines: &[&[u8]], at: usize) -> Option<&'static [u8]> {
    let line = lines.get(at.saturating_sub(1))?;
    if line.ends_with(b"\r\n") {
        Some(b"\r\n")
    } else {
        line.ends_with(b"\n").then_some(b"\n")
    }
}
