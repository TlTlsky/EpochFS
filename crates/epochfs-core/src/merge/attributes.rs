//! The `merge` attribute from `.gitattributes`.

use crate::model::RelPath;

/// How two versions of one file are merged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Driver {
    Text,
    /// `merge=union`: where both sides changed the same lines, keep both.
    Union,
    /// `merge=binary`, `-merge` or `binary`: two different versions always conflict.
    Binary,
    /// A driver that needs a git configuration. Like git without it, falls back to `Text`.
    Unknown(String),
}

/// A `.gitattributes` file and the directory it applies to (`""` for the top).
pub(super) struct AttributesFile {
    pub(super) dir: String,
    pub(super) content: Vec<u8>,
}

/// The driver for `path`. `files` must be ordered from the top directory down.
///
/// User-defined macros (`[attr]name`) are not expanded.
pub(super) fn merge_driver(files: &[AttributesFile], path: &RelPath) -> Driver {
    let mut driver = Driver::Text;
    for file in files {
        let relative = if file.dir.is_empty() {
            Some(path.as_str())
        } else {
            path.as_str()
                .strip_prefix(&file.dir)
                .and_then(|rest| rest.strip_prefix('/'))
        };
        let Some(relative) = relative else { continue };
        for line in String::from_utf8_lossy(&file.content).lines() {
            let Some((pattern, attributes)) = split_pattern(line) else {
                continue;
            };
            if !pattern_matches(&pattern, relative) {
                continue;
            }
            for attribute in attributes.split_ascii_whitespace() {
                driver = match attribute {
                    "merge" | "!merge" => Driver::Text,
                    "-merge" | "binary" | "merge=binary" => Driver::Binary,
                    "merge=union" => Driver::Union,
                    "merge=text" => Driver::Text,
                    _ => match attribute.strip_prefix("merge=") {
                        Some(name) => Driver::Unknown(name.to_owned()),
                        None => continue,
                    },
                };
            }
        }
    }
    driver
}

fn split_pattern(line: &str) -> Option<(String, &str)> {
    let line = line.trim_start_matches([' ', '\t']);
    if line.is_empty() || line.starts_with('#') || line.starts_with("[attr]") {
        return None;
    }
    let (pattern, rest) = if let Some(quoted) = line.strip_prefix('"') {
        let mut pattern = String::new();
        let mut chars = quoted.char_indices();
        loop {
            match chars.next()? {
                (at, '"') => break (pattern, &quoted[at + 1..]),
                (_, '\\') => pattern.push(match chars.next()?.1 {
                    't' => '\t',
                    'n' => '\n',
                    c => c,
                }),
                (_, c) => pattern.push(c),
            }
        }
    } else {
        let end = line.find([' ', '\t', '\r']).unwrap_or(line.len());
        (line[..end].to_owned(), &line[end..])
    };
    // Git ignores negative patterns here, and a directory pattern never matches a file.
    (!pattern.starts_with('!') && !pattern.ends_with('/')).then_some((pattern, rest))
}

fn pattern_matches(pattern: &str, path: &str) -> bool {
    if pattern.contains('/') {
        let pattern = pattern.strip_prefix('/').unwrap_or(pattern);
        glob(pattern.as_bytes(), path.as_bytes())
    } else {
        let name = path.rsplit('/').next().unwrap_or(path);
        glob(pattern.as_bytes(), name.as_bytes())
    }
}

/// `*` and `?` do not match `/`; `**` does if it stands for whole path components.
fn glob(pattern: &[u8], text: &[u8]) -> bool {
    // `reach[i]`: the pattern read so far matches `text[..i]`.
    let mut reach = vec![false; text.len() + 1];
    reach[0] = true;
    let mut p = 0;
    while p < pattern.len() {
        let mut next = vec![false; text.len() + 1];
        let component_start = p == 0 || pattern[p - 1] == b'/';
        if component_start && pattern[p..].starts_with(b"**/") {
            let mut open = false;
            for i in 0..=text.len() {
                // Zero or more whole components.
                open |= reach[i];
                next[i] = reach[i] || (open && i > 0 && text[i - 1] == b'/');
            }
            p += 3;
        } else if component_start && &pattern[p..] == b"**" {
            let mut open = false;
            for i in 0..=text.len() {
                next[i] = open;
                open |= reach[i];
            }
            p += 2;
        } else if pattern[p] == b'*' {
            let mut open = false;
            for i in 0..=text.len() {
                if i > 0 && text[i - 1] == b'/' {
                    open = false;
                }
                open |= reach[i];
                next[i] = open;
            }
            p += 1;
        } else {
            let (class, len) = one_byte_class(&pattern[p..]);
            for i in 0..text.len() {
                next[i + 1] = reach[i] && class(text[i]);
            }
            p += len;
        }
        reach = next;
    }
    reach[text.len()]
}

/// The matcher for the single-byte pattern item at the start of `pattern`, and its length.
fn one_byte_class(pattern: &[u8]) -> (Box<dyn Fn(u8) -> bool + '_>, usize) {
    match pattern[0] {
        b'?' => (Box::new(|c| c != b'/'), 1),
        b'\\' if pattern.len() > 1 => (Box::new(|c| c == pattern[1]), 2),
        b'[' => {
            let negated = matches!(pattern.get(1), Some(b'!' | b'^'));
            let start = 1 + usize::from(negated);
            // A `]` right after the bracket is a literal.
            let Some(end) = (start + 1..pattern.len()).find(|&i| pattern[i] == b']') else {
                return (Box::new(|_| false), pattern.len());
            };
            let set = &pattern[start..end];
            let matches = move |c: u8| {
                let mut i = 0;
                while i < set.len() {
                    if i + 2 < set.len() && set[i + 1] == b'-' {
                        if (set[i]..=set[i + 2]).contains(&c) {
                            return true;
                        }
                        i += 3;
                    } else if set[i] == c {
                        return true;
                    } else {
                        i += 1;
                    }
                }
                false
            };
            (
                Box::new(move |c| c != b'/' && matches(c) != negated),
                end + 1,
            )
        }
        literal => (Box::new(move |c| c == literal), 1),
    }
}
