//! Line diff used by the three-way text merge and the side-by-side view: linear-space Myers O(ND) plus hunk sliding.
//!
//! Which of several equally short diffs is picked decides whether two edits of repetitive code
//! touch each other. The tie-breaking rules below were chosen so that the merge agrees with
//! `git merge-file`; the differential tests in `text_tests.rs` measure that.

use std::collections::HashMap;
use std::ops::Range;

/// A maximal run of lines `old` replaced by `new`. Either side may be empty, not both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Hunk {
    pub(crate) old: Range<usize>,
    pub(crate) new: Range<usize>,
}

/// Search effort after which an optimal split is no longer looked for. Bounds the time for large
/// files that have little in common; the result stays a correct, only longer, diff.
const MIN_EFFORT_LIMIT: usize = 256;

/// Splits into lines that keep their terminator, so a missing final newline is a difference.
pub(super) fn split_lines(data: &[u8]) -> Vec<&[u8]> {
    data.split_inclusive(|b| *b == b'\n').collect()
}

/// Maps equal lines to equal numbers across all the files of one merge.
#[derive(Default)]
pub(crate) struct Interner<'a> {
    ids: HashMap<&'a [u8], u32>,
}

impl<'a> Interner<'a> {
    pub(crate) fn intern(&mut self, lines: &[&'a [u8]]) -> Vec<u32> {
        lines
            .iter()
            .map(|line| {
                let next = u32::try_from(self.ids.len()).expect("fewer than 2^32 lines");
                *self.ids.entry(line).or_insert(next)
            })
            .collect()
    }
}

/// Hunks that turn `old` into `new`, in order and separated by at least one common line.
pub(crate) fn diff(old: &[u32], new: &[u32]) -> Vec<Hunk> {
    let mut old_changed = vec![false; old.len()];
    let mut new_changed = vec![false; new.len()];
    mark_changes(old, new, &mut old_changed, &mut new_changed);
    slide_groups(old, &mut old_changed, &new_changed);
    slide_groups(new, &mut new_changed, &old_changed);
    collect_hunks(&old_changed, &new_changed)
}

fn collect_hunks(old_changed: &[bool], new_changed: &[bool]) -> Vec<Hunk> {
    let run = |flags: &[bool], from: usize| from + flags[from..].iter().take_while(|c| **c).count();
    let (mut i, mut j) = (0, 0);
    let mut hunks = Vec::new();
    loop {
        let (i_end, j_end) = (run(old_changed, i), run(new_changed, j));
        if i_end > i || j_end > j {
            hunks.push(Hunk {
                old: i..i_end,
                new: j..j_end,
            });
        }
        if i_end == old_changed.len() || j_end == new_changed.len() {
            debug_assert!(i_end == old_changed.len() && j_end == new_changed.len());
            return hunks;
        }
        (i, j) = (i_end + 1, j_end + 1);
    }
}

fn mark_changes(old: &[u32], new: &[u32], old_changed: &mut [bool], new_changed: &mut [bool]) {
    let prefix = common_prefix(old, new);
    let suffix = common_suffix(&old[prefix..], &new[prefix..]);
    let old_mid = prefix..old.len() - suffix;
    let new_mid = prefix..new.len() - suffix;

    // A line that the other file lacks is changed in every diff, so the search can skip it.
    let ids = 1 + old.iter().chain(new).copied().max().unwrap_or(0) as usize;
    let present = |lines: &[u32]| {
        let mut seen = vec![false; ids];
        for &line in lines {
            seen[line as usize] = true;
        }
        seen
    };
    let keep = |mid: Range<usize>, lines: &[u32], other: &[bool], changed: &mut [bool]| {
        let mut kept = Vec::with_capacity(mid.len());
        for i in mid {
            if other[lines[i] as usize] {
                kept.push(i);
            } else {
                changed[i] = true;
            }
        }
        kept
    };
    let (in_old, in_new) = (present(old), present(new));
    let old_kept = keep(old_mid, old, &in_new, old_changed);
    let new_kept = keep(new_mid, new, &in_old, new_changed);

    let a: Vec<u32> = old_kept.iter().map(|&i| old[i]).collect();
    let b: Vec<u32> = new_kept.iter().map(|&i| new[i]).collect();
    let mut search = Search::new(&a, &b);
    // Explicit stack: the recursion depth is otherwise controlled by file content.
    let mut boxes = vec![(0..a.len(), 0..b.len())];
    while let Some((mut x, mut y)) = boxes.pop() {
        let prefix = common_prefix(&a[x.clone()], &b[y.clone()]);
        x.start += prefix;
        y.start += prefix;
        let suffix = common_suffix(&a[x.clone()], &b[y.clone()]);
        x.end -= suffix;
        y.end -= suffix;
        if x.is_empty() {
            y.for_each(|j| new_changed[new_kept[j]] = true);
        } else if y.is_empty() {
            x.for_each(|i| old_changed[old_kept[i]] = true);
        } else {
            let (mx, my) = search.split(&x, &y);
            boxes.push((mx..x.end, my..y.end));
            boxes.push((x.start..mx, y.start..my));
        }
    }
}

fn common_prefix(a: &[u32], b: &[u32]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn common_suffix(a: &[u32], b: &[u32]) -> usize {
    a.iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(x, y)| x == y)
        .count()
}

/// Bidirectional search for the middle of a shortest edit path (Myers 1986, section 4b).
struct Search<'a> {
    a: &'a [u32],
    b: &'a [u32],
    /// Furthest `x` per diagonal `x - y`, offset by `b.len() + 1`.
    forward: Vec<isize>,
    backward: Vec<isize>,
    effort_limit: usize,
}

impl<'a> Search<'a> {
    fn new(a: &'a [u32], b: &'a [u32]) -> Self {
        let diagonals = a.len() + b.len() + 3;
        Self {
            a,
            b,
            forward: vec![0; diagonals],
            backward: vec![0; diagonals],
            effort_limit: diagonals.isqrt().max(MIN_EFFORT_LIMIT),
        }
    }

    /// A point inside the box, other than both its corners, that a short path passes through.
    /// The box must be non-empty on both sides and differ in its first and in its last lines.
    fn split(&mut self, x: &Range<usize>, y: &Range<usize>) -> (usize, usize) {
        let (x0, x1) = (x.start as isize, x.end as isize);
        let (y0, y1) = (y.start as isize, y.end as isize);
        let at = |k: isize| (k + self.b.len() as isize + 1) as usize;
        let (k_min, k_max) = (x0 - y1, x1 - y0);
        let (k_fwd, k_bwd) = (x0 - y0, x1 - y1);
        let odd = (k_fwd - k_bwd) % 2 != 0;
        let (mut f_lo, mut f_hi) = (k_fwd, k_fwd);
        let (mut b_lo, mut b_hi) = (k_bwd, k_bwd);
        self.forward[at(k_fwd)] = x0;
        self.backward[at(k_bwd)] = x1;

        for effort in 1.. {
            widen(
                &mut self.forward,
                &mut f_lo,
                &mut f_hi,
                k_min,
                k_max,
                -1,
                at,
            );
            let mut k = f_hi;
            while k >= f_lo {
                let (left, right) = (self.forward[at(k - 1)], self.forward[at(k + 1)]);
                let mut px = if left >= right { left + 1 } else { right };
                while px < x1 && px - k < y1 && self.a[px as usize] == self.b[(px - k) as usize] {
                    px += 1;
                }
                self.forward[at(k)] = px;
                if odd && (b_lo..=b_hi).contains(&k) && self.backward[at(k)] <= px {
                    return (px as usize, (px - k) as usize);
                }
                k -= 2;
            }

            widen(
                &mut self.backward,
                &mut b_lo,
                &mut b_hi,
                k_min,
                k_max,
                isize::MAX,
                at,
            );
            let mut k = b_hi;
            while k >= b_lo {
                let (left, right) = (self.backward[at(k - 1)], self.backward[at(k + 1)]);
                let mut px = if left < right { left } else { right - 1 };
                while px > x0
                    && px - k > y0
                    && self.a[px as usize - 1] == self.b[(px - k) as usize - 1]
                {
                    px -= 1;
                }
                self.backward[at(k)] = px;
                if !odd && (f_lo..=f_hi).contains(&k) && px <= self.forward[at(k)] {
                    return (px as usize, (px - k) as usize);
                }
                k -= 2;
            }

            if effort >= self.effort_limit {
                return self.furthest(x, y, (f_lo, f_hi), (b_lo, b_hi));
            }
        }
        unreachable!("the two searches always meet")
    }

    /// The point that got furthest from its own corner.
    fn furthest(
        &self,
        x: &Range<usize>,
        y: &Range<usize>,
        fwd: (isize, isize),
        bwd: (isize, isize),
    ) -> (usize, usize) {
        let (x0, x1) = (x.start as isize, x.end as isize);
        let (y0, y1) = (y.start as isize, y.end as isize);
        let at = |k: isize| (k + self.b.len() as isize + 1) as usize;
        // Paths may run past the box on outer diagonals; clamp them back along the diagonal.
        let forward = (fwd.0..=fwd.1).step_by(2).map(|k| {
            let px = self.forward[at(k)].min(x1).min(y1 + k);
            (px - x0 + (px - k - y0), px, px - k)
        });
        let backward = (bwd.0..=bwd.1).step_by(2).map(|k| {
            let px = self.backward[at(k)].max(x0).max(y0 + k);
            (x1 - px + (y1 - (px - k)), px, px - k)
        });
        let (_, px, py) = forward
            .chain(backward)
            .filter(|(_, px, py)| (x0..=x1).contains(px) && (y0..=y1).contains(py))
            .max_by_key(|(gain, _, _)| *gain)
            .expect("each search has made progress");
        (px as usize, py as usize)
    }
}

/// Extends the searched diagonals by one on each side, or turns back at the edge of the box.
/// The slot just outside gets `unreachable`, so a step never starts from it.
fn widen(
    reach: &mut [isize],
    lo: &mut isize,
    hi: &mut isize,
    k_min: isize,
    k_max: isize,
    unreachable: isize,
    at: impl Fn(isize) -> usize,
) {
    if *lo > k_min {
        *lo -= 1;
        reach[at(*lo - 1)] = unreachable;
    } else {
        *lo += 1;
    }
    if *hi < k_max {
        *hi += 1;
        reach[at(*hi + 1)] = unreachable;
    } else {
        *hi -= 1;
    }
}

/// Moves every group of changed lines that could sit at several places to its canonical place:
/// next to a change of the other file if there is one within reach, else as far down as possible.
/// Groups that meet on the way are joined.
fn slide_groups(lines: &[u32], changed: &mut [bool], other_changed: &[bool]) {
    // `other_gap[n]`: the other file has changes between its n-th and (n+1)-th common line.
    let mut other_gap = vec![false];
    for &c in other_changed {
        if c {
            *other_gap.last_mut().expect("never empty") = true;
        } else {
            other_gap.push(false);
        }
    }

    let mut pos = 0;
    // Common lines before `pos`.
    let mut common = 0;
    while pos < lines.len() {
        if !changed[pos] {
            pos += 1;
            common += 1;
            continue;
        }
        let mut start = pos;
        let mut end = run_end(changed, start);
        let mut aligned;
        loop {
            let size = end - start;
            while start > 0 && lines[start - 1] == lines[end - 1] {
                start -= 1;
                end -= 1;
                changed[start] = true;
                changed[end] = false;
                common -= 1;
                while start > 0 && changed[start - 1] {
                    start -= 1;
                }
            }
            aligned = other_gap[common].then_some(end);
            while end < lines.len() && lines[start] == lines[end] {
                changed[start] = false;
                changed[end] = true;
                start += 1;
                common += 1;
                end = run_end(changed, end);
                if other_gap[common] {
                    aligned = Some(end);
                }
            }
            if end - start == size {
                break;
            }
        }
        if let Some(target) = aligned {
            while end > target {
                start -= 1;
                end -= 1;
                changed[start] = true;
                changed[end] = false;
                common -= 1;
            }
        }
        pos = end;
    }
}

fn run_end(changed: &[bool], from: usize) -> usize {
    from + changed[from..].iter().take_while(|c| **c).count()
}
