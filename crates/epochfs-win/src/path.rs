//! Windows path normalization, UTF-16 round-trip validation, reserved device/ADS rejection,
//! and configurable case-insensitivity with case-collision detection.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use epochfs_core::model::RelPath;
use thiserror::Error;

/// Reserved Windows DOS device base names (case-insensitive, with or without extension).
const RESERVED_DEVICE_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Errors produced when validating or normalizing a Windows VFS path.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WinPathError {
    #[error("invalid UTF-16 sequence in path")]
    InvalidUtf16,
    #[error("path contains NUL byte")]
    ContainsNul,
    #[error("UNC paths ('\\\\' or '//') are not allowed: '{0}'")]
    UncPath(String),
    #[error("drive prefix is not allowed: '{0}'")]
    DrivePrefix(String),
    #[error("parent traversal '..' is not allowed: '{0}'")]
    ParentTraversal(String),
    #[error("alternate data stream ':' is not allowed: '{0}'")]
    AlternateDataStream(String),
    #[error("reserved Windows device name '{segment}' in path '{path}'")]
    ReservedDeviceName { path: String, segment: String },
    #[error("trailing dot or space in segment '{segment}' of path '{path}'")]
    TrailingDotOrSpace { path: String, segment: String },
    #[error("invalid Windows filename character '{ch}' in path '{path}'")]
    InvalidCharacter { path: String, ch: char },
    #[error("root path is not valid for this operation")]
    RootNotAllowed,
    #[error("case collision between '{existing}' and '{candidate}'")]
    CaseCollision { existing: String, candidate: String },
    #[error("invalid core relative path '{0}'")]
    InvalidCoreRelPath(String),
}

/// Configuration controlling Windows path normalization and case-folding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WinPathOptions {
    pub case_insensitive: bool,
}

impl Default for WinPathOptions {
    fn default() -> Self {
        Self {
            case_insensitive: true,
        }
    }
}

/// Validated Windows path converted into a `/`-separated core [`RelPath`] and optional case-folded key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedWinPath {
    pub rel_path: RelPath,
    pub case_key: String,
    pub components: Vec<String>,
}

/// Encodes `s` to UTF-16 and decodes back to verify lossless UTF-16 round-tripping.
pub fn utf16_roundtrip(s: &str) -> Result<String, WinPathError> {
    let wide: Vec<u16> = s.encode_utf16().collect();
    String::from_utf16(&wide).map_err(|_| WinPathError::InvalidUtf16)
}

/// Decodes raw UTF-16 code units, rejecting unpaired surrogates.
pub fn decode_utf16(units: &[u16]) -> Result<String, WinPathError> {
    String::from_utf16(units).map_err(|_| WinPathError::InvalidUtf16)
}

/// Encodes a validated UTF-8 path string into UTF-16 code units.
#[must_use]
pub fn encode_utf16(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// Computes the canonical comparison key for `rel` according to `case_insensitive`.
#[must_use]
pub fn fold_case(rel: &str, case_insensitive: bool) -> String {
    if case_insensitive {
        rel.to_lowercase()
    } else {
        rel.to_string()
    }
}

fn is_reserved_device_name(segment: &str) -> bool {
    let stem = segment.split('.').next().unwrap_or(segment);
    let upper = stem.to_ascii_uppercase();
    RESERVED_DEVICE_NAMES.contains(&upper.as_str())
}

fn validate_segment(full_path: &str, seg: &str) -> Result<(), WinPathError> {
    if seg == ".." {
        return Err(WinPathError::ParentTraversal(full_path.to_string()));
    }
    if seg.contains(':') {
        return Err(WinPathError::AlternateDataStream(full_path.to_string()));
    }
    if seg.ends_with('.') || seg.ends_with(' ') {
        return Err(WinPathError::TrailingDotOrSpace {
            path: full_path.to_string(),
            segment: seg.to_string(),
        });
    }
    for ch in seg.chars() {
        if (ch as u32) < 0x20 || matches!(ch, '<' | '>' | '"' | '|' | '?' | '*') {
            return Err(WinPathError::InvalidCharacter {
                path: full_path.to_string(),
                ch,
            });
        }
    }
    if is_reserved_device_name(seg) {
        return Err(WinPathError::ReservedDeviceName {
            path: full_path.to_string(),
            segment: seg.to_string(),
        });
    }
    Ok(())
}

/// Validates and normalizes a Windows VFS path into a core [`RelPath`] and case-folded key.
///
/// Accepts single leading `\` or `/` (WinFsp root-relative convention) while rejecting UNC
/// prefixes (`\\`, `//`), drive letters (`C:`), `..`, reserved device names (`CON`, `NUL`,
/// `PRN`, `AUX`, `COM1..9`, `LPT1..9` with or without extensions), trailing `.` or space,
/// alternate data streams (`:stream`), and invalid Windows filename characters.
pub fn normalize_win_rel_path(
    raw: &str,
    allow_root: bool,
    opts: WinPathOptions,
) -> Result<NormalizedWinPath, WinPathError> {
    if raw.contains('\0') {
        return Err(WinPathError::ContainsNul);
    }
    let roundtripped = utf16_roundtrip(raw)?;

    if roundtripped.starts_with(r"\\") || roundtripped.starts_with("//") {
        return Err(WinPathError::UncPath(roundtripped));
    }

    let bytes = roundtripped.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(WinPathError::DrivePrefix(roundtripped));
    }

    let slash_norm = roundtripped.replace('\\', "/");
    let trimmed = slash_norm.trim_start_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        if allow_root {
            return Ok(NormalizedWinPath {
                rel_path: RelPath::root(),
                case_key: String::new(),
                components: Vec::new(),
            });
        }
        return Err(WinPathError::RootNotAllowed);
    }

    let mut components = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        validate_segment(&roundtripped, seg)?;
        components.push(seg.to_string());
    }

    if components.is_empty() {
        if allow_root {
            return Ok(NormalizedWinPath {
                rel_path: RelPath::root(),
                case_key: String::new(),
                components: Vec::new(),
            });
        }
        return Err(WinPathError::RootNotAllowed);
    }

    let joined = components.join("/");
    let rel_path =
        RelPath::new(&joined).map_err(|_| WinPathError::InvalidCoreRelPath(joined.clone()))?;
    let case_key = fold_case(rel_path.as_str(), opts.case_insensitive);

    Ok(NormalizedWinPath {
        rel_path,
        case_key,
        components,
    })
}

/// Tracks active relative paths by their case-folded keys to detect case collisions when
/// `case_insensitive` is enabled.
#[derive(Debug, Default, Clone)]
pub struct CaseCollisionTracker {
    opts: WinPathOptions,
    folded_to_exact: HashMap<String, String>,
}

impl CaseCollisionTracker {
    /// Creates a new tracker configured with `opts`.
    #[must_use]
    pub fn new(opts: WinPathOptions) -> Self {
        Self {
            opts,
            folded_to_exact: HashMap::new(),
        }
    }

    /// Registers `rel` if no conflicting casing exists; returns `Err(CaseCollision)` if another
    /// casing already occupies the same case-folded key.
    pub fn register(&mut self, rel: &RelPath) -> Result<(), WinPathError> {
        let exact = rel.as_str().to_string();
        let key = fold_case(&exact, self.opts.case_insensitive);
        if let Some(existing) = self.folded_to_exact.get(&key)
            && existing != &exact
        {
            return Err(WinPathError::CaseCollision {
                existing: existing.clone(),
                candidate: exact,
            });
        }
        self.folded_to_exact.insert(key, exact);
        Ok(())
    }

    /// Checks whether `candidate` collides with a differently-cased existing entry without inserting it.
    pub fn check_collision(&self, candidate: &RelPath) -> Result<(), WinPathError> {
        let exact = candidate.as_str();
        let key = fold_case(exact, self.opts.case_insensitive);
        if let Some(existing) = self.folded_to_exact.get(&key)
            && existing != exact
        {
            return Err(WinPathError::CaseCollision {
                existing: existing.clone(),
                candidate: exact.to_string(),
            });
        }
        Ok(())
    }

    /// Resolves the canonical registered casing for `candidate`, if present.
    #[must_use]
    pub fn resolve_existing(&self, candidate: &RelPath) -> Option<&str> {
        let key = fold_case(candidate.as_str(), self.opts.case_insensitive);
        self.folded_to_exact.get(&key).map(String::as_str)
    }

    /// Removes `rel` from the tracker.
    pub fn remove(&mut self, rel: &RelPath) {
        let key = fold_case(rel.as_str(), self.opts.case_insensitive);
        self.folded_to_exact.remove(&key);
    }
}

/// Resolves an on-disk path under `root` for `rel`, matching existing directory entries
/// case-insensitively when `case_insensitive` is `true` so callers on case-sensitive Linux
/// test filesystems observe identical case-insensitive lookup behavior to NTFS.
pub fn resolve_disk_rel(root: &Path, rel: &RelPath, case_insensitive: bool) -> PathBuf {
    if rel.is_root() {
        return PathBuf::new();
    }
    if !case_insensitive {
        return rel.as_str().split('/').collect();
    }

    let mut cur_abs = root.to_path_buf();
    let mut resolved_rel = PathBuf::new();
    for seg in rel.as_str().split('/') {
        let exact = cur_abs.join(seg);
        if exact.exists() {
            cur_abs = exact;
            resolved_rel.push(seg);
            continue;
        }
        let target_lower = seg.to_lowercase();
        let matched = std::fs::read_dir(&cur_abs).ok().and_then(|rd| {
            rd.filter_map(Result::ok)
                .find(|e| e.file_name().to_string_lossy().to_lowercase() == target_lower)
                .map(|e| e.file_name())
        });
        match matched {
            Some(actual_name) => {
                cur_abs.push(&actual_name);
                resolved_rel.push(&actual_name);
            }
            None => {
                cur_abs.push(seg);
                resolved_rel.push(seg);
            }
        }
    }
    resolved_rel
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_backslashes_and_root_and_utf16_roundtrip() {
        let root = normalize_win_rel_path(r"\", true, WinPathOptions::default()).unwrap();
        assert!(root.rel_path.is_root());
        assert_eq!(root.case_key, "");

        let file =
            normalize_win_rel_path(r"\Src\Modules\你好.rs", false, WinPathOptions::default())
                .unwrap();
        assert_eq!(file.rel_path.as_str(), "Src/Modules/你好.rs");
        assert_eq!(file.case_key, "src/modules/你好.rs");
        assert_eq!(
            utf16_roundtrip(file.rel_path.as_str()).unwrap(),
            "Src/Modules/你好.rs"
        );

        // Unpaired surrogate in UTF-16 must fail cleanly.
        assert_eq!(decode_utf16(&[0xD800]), Err(WinPathError::InvalidUtf16));
    }

    #[test]
    fn rejects_drive_unc_traversal_reserved_trailing_and_ads() {
        let opts = WinPathOptions::default();
        assert!(matches!(
            normalize_win_rel_path(r"C:\foo.txt", false, opts),
            Err(WinPathError::DrivePrefix(_))
        ));
        assert!(matches!(
            normalize_win_rel_path("c:rel.txt", false, opts),
            Err(WinPathError::DrivePrefix(_))
        ));
        assert!(matches!(
            normalize_win_rel_path(r"\\server\share\file.txt", false, opts),
            Err(WinPathError::UncPath(_))
        ));
        assert!(matches!(
            normalize_win_rel_path(r"\src\..\secret.txt", false, opts),
            Err(WinPathError::ParentTraversal(_))
        ));
        assert!(matches!(
            normalize_win_rel_path(r"\file.txt:Zone.Identifier", false, opts),
            Err(WinPathError::AlternateDataStream(_))
        ));

        for reserved in [
            "CON",
            "con.txt",
            "NUL",
            "nul.tar.gz",
            "PRN",
            "AUX",
            "COM1",
            "com9.log",
            "LPT1",
            "lpt9",
        ] {
            assert!(
                matches!(
                    normalize_win_rel_path(&format!(r"\dir\{reserved}"), false, opts),
                    Err(WinPathError::ReservedDeviceName { .. })
                ),
                "expected reserved device rejection for {reserved}"
            );
        }

        for trailing in [r"\foo.", r"\foo ", r"\dir \bar.txt", r"\dir.\bar.txt"] {
            assert!(
                matches!(
                    normalize_win_rel_path(trailing, false, opts),
                    Err(WinPathError::TrailingDotOrSpace { .. })
                ),
                "expected trailing dot/space rejection for {trailing}"
            );
        }
    }

    #[test]
    fn case_insensitive_option_and_collision_detection() {
        let ci = WinPathOptions {
            case_insensitive: true,
        };
        let cs = WinPathOptions {
            case_insensitive: false,
        };

        let a = normalize_win_rel_path(r"\Src\Main.rs", false, ci).unwrap();
        let b = normalize_win_rel_path(r"\src\main.rs", false, ci).unwrap();
        assert_eq!(a.case_key, b.case_key);

        let a_cs = normalize_win_rel_path(r"\Src\Main.rs", false, cs).unwrap();
        let b_cs = normalize_win_rel_path(r"\src\main.rs", false, cs).unwrap();
        assert_ne!(a_cs.case_key, b_cs.case_key);

        let mut tracker = CaseCollisionTracker::new(ci);
        tracker.register(&a.rel_path).unwrap();
        assert!(matches!(
            tracker.register(&b.rel_path),
            Err(WinPathError::CaseCollision { .. })
        ));
        assert_eq!(tracker.resolve_existing(&b.rel_path), Some("Src/Main.rs"));
    }
}
