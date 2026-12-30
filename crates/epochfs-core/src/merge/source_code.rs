//! Just enough lexing to find identifiers in source code outside comments and strings.

use crate::model::RelPath;

/// Shorter names are too common to say anything.
const MIN_NAME_LEN: usize = 4;

#[derive(Debug)]
struct Quote {
    open: &'static str,
    close: &'static str,
    /// Whether the string may contain line breaks. If not, a missing end quote stops at the line end.
    multiline: bool,
    escapes: bool,
}

/// The lexical rules of a family of languages.
#[derive(Debug)]
pub(super) struct Language {
    extensions: &'static [&'static str],
    line_comment: Option<&'static str>,
    block_comments: bool,
    /// Tried in order.
    quotes: &'static [Quote],
    keywords: &'static [&'static str],
    is_rust: bool,
    /// Whether the alert rule was tried on real changes in this language.
    pub(super) verified: bool,
}

const fn quote(q: &'static str, multiline: bool) -> Quote {
    Quote {
        open: q,
        close: q,
        multiline,
        escapes: true,
    }
}

const RAW_BACKTICK: Quote = Quote {
    open: "`",
    close: "`",
    multiline: true,
    escapes: false,
};

const LANGUAGES: &[Language] = &[
    Language {
        extensions: &["py", "pyi"],
        line_comment: Some("#"),
        block_comments: false,
        quotes: &[
            quote("\"\"\"", true),
            quote("'''", true),
            quote("\"", false),
            quote("'", false),
        ],
        keywords: &[
            "False", "None", "True", "assert", "async", "await", "break", "class", "continue",
            "elif", "else", "except", "finally", "from", "global", "import", "lambda", "nonlocal",
            "pass", "raise", "return", "while", "with", "yield",
        ],
        is_rust: false,
        verified: true,
    },
    Language {
        extensions: &["rs"],
        line_comment: Some("//"),
        block_comments: true,
        quotes: &[quote("\"", true)],
        keywords: &[
            "async", "await", "break", "const", "continue", "crate", "else", "enum", "extern",
            "false", "impl", "loop", "match", "move", "return", "self", "static", "struct",
            "super", "trait", "true", "type", "unsafe", "where", "while",
        ],
        is_rust: true,
        verified: true,
    },
    Language {
        extensions: &["js", "jsx", "mjs", "cjs", "ts", "tsx", "mts", "cts"],
        line_comment: Some("//"),
        block_comments: true,
        quotes: &[quote("\"", false), quote("'", false), quote("`", true)],
        keywords: &[
            "async",
            "await",
            "break",
            "case",
            "catch",
            "class",
            "const",
            "continue",
            "default",
            "delete",
            "else",
            "enum",
            "export",
            "extends",
            "false",
            "finally",
            "from",
            "function",
            "import",
            "instanceof",
            "interface",
            "null",
            "return",
            "static",
            "super",
            "switch",
            "this",
            "throw",
            "true",
            "type",
            "typeof",
            "undefined",
            "void",
            "while",
            "with",
            "yield",
        ],
        is_rust: false,
        verified: false,
    },
    Language {
        extensions: &["go"],
        line_comment: Some("//"),
        block_comments: true,
        quotes: &[quote("\"", false), quote("'", false), RAW_BACKTICK],
        keywords: &[
            "break",
            "case",
            "chan",
            "const",
            "continue",
            "default",
            "defer",
            "else",
            "fallthrough",
            "false",
            "func",
            "goto",
            "import",
            "interface",
            "package",
            "range",
            "return",
            "select",
            "struct",
            "switch",
            "true",
            "type",
        ],
        is_rust: false,
        verified: false,
    },
    Language {
        extensions: &[
            "c", "h", "cc", "cpp", "cxx", "hh", "hpp", "hxx", "java", "kt", "kts", "swift", "cs",
            "scala", "dart",
        ],
        line_comment: Some("//"),
        block_comments: true,
        quotes: &[quote("\"\"\"", true), quote("\"", false), quote("'", false)],
        keywords: &[
            "bool",
            "break",
            "case",
            "catch",
            "char",
            "class",
            "const",
            "continue",
            "default",
            "double",
            "else",
            "enum",
            "extern",
            "false",
            "final",
            "float",
            "import",
            "include",
            "long",
            "namespace",
            "null",
            "nullptr",
            "private",
            "protected",
            "public",
            "return",
            "short",
            "signed",
            "sizeof",
            "static",
            "struct",
            "switch",
            "template",
            "this",
            "throw",
            "true",
            "typedef",
            "typename",
            "union",
            "unsigned",
            "using",
            "virtual",
            "void",
            "volatile",
            "while",
        ],
        is_rust: false,
        verified: false,
    },
    // Code without lexical rules here: compared as it is, comments included.
    Language {
        extensions: &[
            "bash", "ex", "exs", "hs", "jl", "lua", "ml", "nim", "php", "pl", "pm", "ps1", "r",
            "rb", "sh", "sql", "svelte", "vue", "zig",
        ],
        line_comment: None,
        block_comments: false,
        quotes: &[],
        keywords: &[],
        is_rust: false,
        verified: false,
    },
];

/// The language of a code file; `None` for documents, configuration and data.
pub(super) fn language_of(path: &RelPath) -> Option<&'static Language> {
    let name = path.as_str().rsplit('/').next()?;
    let (stem, extension) = name.rsplit_once('.')?;
    if stem.is_empty() {
        return None;
    }
    let extension = extension.to_ascii_lowercase();
    LANGUAGES
        .iter()
        .find(|l| l.extensions.contains(&extension.as_str()))
}

impl Language {
    pub(super) fn is_keyword(&self, name: &str) -> bool {
        self.keywords.contains(&name)
    }

    /// Replaces comments and the insides of strings by a space. Line numbers stay the same.
    pub(super) fn without_comments(&self, text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            let skipped = self.comment_len(rest).or_else(|| self.string_len(rest));
            if let Some(len) = skipped {
                out.push(' ');
                out.extend(rest[..len].chars().filter(|c| *c == '\n'));
                rest = &rest[len..];
            } else if c.is_alphanumeric() || c == '_' {
                // Whole words, so that the `r` in `for"` does not start a raw string.
                let len = rest
                    .find(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .unwrap_or(rest.len());
                out.push_str(&rest[..len]);
                rest = &rest[len..];
            } else {
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        out
    }

    fn comment_len(&self, rest: &str) -> Option<usize> {
        if self.line_comment.is_some_and(|c| rest.starts_with(c)) {
            return Some(rest.find('\n').unwrap_or(rest.len()));
        }
        if !self.block_comments || !rest.starts_with("/*") {
            return None;
        }
        let mut depth = 0;
        let mut at = 0;
        while at < rest.len() {
            let tail = &rest.as_bytes()[at..];
            if tail.starts_with(b"/*") && (self.is_rust || depth == 0) {
                depth += 1;
                at += 2;
            } else if tail.starts_with(b"*/") {
                depth -= 1;
                at += 2;
                if depth == 0 {
                    return Some(at);
                }
            } else {
                at += 1;
            }
        }
        Some(rest.len())
    }

    fn string_len(&self, rest: &str) -> Option<usize> {
        if self.is_rust {
            if let Some(len) = raw_string_len(rest) {
                return Some(len);
            }
            if rest.starts_with('\'') {
                return char_literal_len(rest);
            }
        }
        let quote = self.quotes.iter().find(|q| rest.starts_with(q.open))?;
        let bytes = rest.as_bytes();
        let mut at = quote.open.len();
        while at < bytes.len() {
            if bytes[at..].starts_with(quote.close.as_bytes()) {
                return Some(at + quote.close.len());
            }
            if bytes[at] == b'\n' && !quote.multiline {
                return Some(at);
            }
            let escaped = quote.escapes && bytes[at] == b'\\' && at + 1 < bytes.len();
            at += 1;
            if escaped {
                at += rest[at..].chars().next().map_or(0, char::len_utf8);
            }
        }
        Some(rest.len())
    }
}

/// `r"..."`, `r#"..."#`, also after `b` or `c`.
fn raw_string_len(rest: &str) -> Option<usize> {
    let after = rest
        .strip_prefix(['b', 'c'])
        .unwrap_or(rest)
        .strip_prefix('r')?;
    let hashes = after.bytes().take_while(|b| *b == b'#').count();
    let body = after[hashes..].strip_prefix('"')?;
    let end = format!("\"{}", "#".repeat(hashes));
    let body_start = rest.len() - body.len();
    Some(
        body.find(&end)
            .map_or(rest.len(), |at| body_start + at + end.len()),
    )
}

/// `'x'` or `'\n'`, but not a lifetime.
fn char_literal_len(rest: &str) -> Option<usize> {
    let body = &rest[1..];
    if let Some(escape) = body.strip_prefix('\\') {
        let first = escape.chars().next()?.len_utf8();
        let end = escape[first..].find('\'')?;
        return (end <= 10).then_some(2 + first + end + 1);
    }
    let c = body.chars().next()?;
    body[c.len_utf8()..]
        .starts_with('\'')
        .then_some(1 + c.len_utf8() + 1)
}

/// Identifiers of at least [`MIN_NAME_LEN`] characters, with repetitions.
pub(super) fn identifiers(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|word| {
            word.chars().count() >= MIN_NAME_LEN
                && word
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        })
}
