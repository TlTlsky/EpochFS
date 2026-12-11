//! Secret redaction scanners and text sanitization.
//!
//! Hand-written linear scanners without `regex` crate dependencies.

/// Ordered names of all built-in secret redaction rules.
pub const RULE_NAMES: &[&str] = &["openai", "github", "aws", "google", "bearer", "private_key"];

/// Result of scanning and redacting text for known secret patterns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Redacted {
    /// Sanitized output with matched secrets replaced by `[REDACTED:<rule>]`.
    pub text: String,
    /// Deduplicated rule names matched in first-seen order.
    pub hits: Vec<&'static str>,
}

/// Scans `input` left-to-right for known secret patterns and replaces matches with `[REDACTED:<rule>]`.
///
/// `hits` contains deduplicated rule names in first-seen order.
#[must_use]
pub fn redact(input: &str) -> Redacted {
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut hits: Vec<&'static str> = Vec::new();
    let mut copied_up_to = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        if let Some((rule, end)) = match_at(bytes, i) {
            if out.is_empty() && copied_up_to == 0 {
                out.reserve(input.len());
            }
            out.push_str(&input[copied_up_to..i]);
            out.push_str("[REDACTED:");
            out.push_str(rule);
            out.push(']');
            if !hits.contains(&rule) {
                hits.push(rule);
            }
            copied_up_to = end;
            i = end;
        } else {
            i += 1;
        }
    }

    if hits.is_empty() {
        return Redacted {
            text: input.to_owned(),
            hits,
        };
    }

    out.push_str(&input[copied_up_to..]);
    Redacted { text: out, hits }
}

/// Convenience wrapper returning only the redacted text.
#[must_use]
pub fn redact_str(input: &str) -> String {
    redact(input).text
}

fn match_at(bytes: &[u8], i: usize) -> Option<(&'static str, usize)> {
    match bytes[i] {
        b'-' => match_private_key(bytes, i).map(|end| ("private_key", end)),
        b'B' | b'b' => match_bearer(bytes, i).map(|end| ("bearer", end)),
        b'g' => match_github(bytes, i).map(|end| ("github", end)),
        b's' => match_openai(bytes, i).map(|end| ("openai", end)),
        b'A' => match_aws(bytes, i)
            .map(|end| ("aws", end))
            .or_else(|| match_google_api_key(bytes, i).map(|end| ("google", end))),
        b'y' => match_google_oauth(bytes, i).map(|end| ("google", end)),
        _ => None,
    }
}

fn is_ident_boundary_before(bytes: &[u8], i: usize) -> bool {
    i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
}

fn match_private_key(bytes: &[u8], i: usize) -> Option<usize> {
    const BEGIN_PREFIX: &[u8] = b"-----BEGIN ";
    const END_PREFIX: &[u8] = b"-----END ";
    const DASHES: &[u8] = b"-----";
    const PRIVATE_KEY: &[u8] = b"PRIVATE KEY";

    if !bytes[i..].starts_with(BEGIN_PREFIX) {
        return None;
    }
    let mut j = i + BEGIN_PREFIX.len();
    while j < bytes.len() && (bytes[j].is_ascii_uppercase() || bytes[j] == b' ') {
        j += 1;
    }
    if !bytes[j..].starts_with(DASHES) {
        return None;
    }
    let label = &bytes[i + BEGIN_PREFIX.len()..j];
    if !label.ends_with(PRIVATE_KEY) {
        return None;
    }

    let mut pos = j + DASHES.len();
    while pos + END_PREFIX.len() + DASHES.len() <= bytes.len() {
        if bytes[pos..].starts_with(END_PREFIX) {
            let mut k = pos + END_PREFIX.len();
            while k < bytes.len() && (bytes[k].is_ascii_uppercase() || bytes[k] == b' ') {
                k += 1;
            }
            if bytes[k..].starts_with(DASHES) && &bytes[pos + END_PREFIX.len()..k] == label {
                return Some(k + DASHES.len());
            }
        }
        pos += 1;
    }

    // Truncated private key block: redact through end of input.
    Some(bytes.len())
}

fn match_bearer(bytes: &[u8], i: usize) -> Option<usize> {
    if !is_ident_boundary_before(bytes, i) {
        return None;
    }
    let prefix = bytes.get(i..i + 7)?;
    if !prefix.eq_ignore_ascii_case(b"bearer ") {
        return None;
    }
    let mut j = i + 7;
    while j < bytes.len() && is_bearer_token_byte(bytes[j]) {
        j += 1;
    }
    if j - (i + 7) >= 16 { Some(j) } else { None }
}

fn match_github(bytes: &[u8], i: usize) -> Option<usize> {
    if !is_ident_boundary_before(bytes, i) {
        return None;
    }
    let rest = &bytes[i..];
    let prefix_len = if rest.starts_with(b"github_pat_") {
        11
    } else if rest.starts_with(b"ghp_")
        || rest.starts_with(b"gho_")
        || rest.starts_with(b"ghu_")
        || rest.starts_with(b"ghs_")
        || rest.starts_with(b"ghr_")
    {
        4
    } else {
        return None;
    };
    let mut j = i + prefix_len;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    if j - (i + prefix_len) >= 20 {
        Some(j)
    } else {
        None
    }
}

fn match_openai(bytes: &[u8], i: usize) -> Option<usize> {
    if i > 0
        && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_' || bytes[i - 1] == b'-')
    {
        return None;
    }
    if !bytes[i..].starts_with(b"sk-") {
        return None;
    }
    let mut j = i + 3;
    while j < bytes.len() && is_openai_body_byte(bytes[j]) {
        j += 1;
    }
    if j - (i + 3) >= 20 { Some(j) } else { None }
}

fn match_aws(bytes: &[u8], i: usize) -> Option<usize> {
    if !is_ident_boundary_before(bytes, i) {
        return None;
    }
    let rest = &bytes[i..];
    if !(rest.starts_with(b"AKIA") || rest.starts_with(b"ASIA")) {
        return None;
    }
    if rest.len() < 20 {
        return None;
    }
    if !rest[4..20]
        .iter()
        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return None;
    }
    if let Some(&next) = rest.get(20)
        && (next.is_ascii_alphanumeric() || next == b'_')
    {
        return None;
    }
    Some(i + 20)
}

fn match_google_api_key(bytes: &[u8], i: usize) -> Option<usize> {
    if !is_ident_boundary_before(bytes, i) || !bytes[i..].starts_with(b"AIza") {
        return None;
    }
    let mut j = i + 4;
    while j < bytes.len() && is_openai_body_byte(bytes[j]) {
        j += 1;
    }
    (j - (i + 4) == 35).then_some(j)
}

fn match_google_oauth(bytes: &[u8], i: usize) -> Option<usize> {
    if !is_ident_boundary_before(bytes, i) || !bytes[i..].starts_with(b"ya29.") {
        return None;
    }
    let mut j = i + 5;
    while j < bytes.len()
        && (bytes[j].is_ascii_alphanumeric() || matches!(bytes[j], b'.' | b'_' | b'-'))
    {
        j += 1;
    }
    (j - (i + 5) >= 20).then_some(j)
}

const fn is_openai_body_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

const fn is_bearer_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'+' | b'/' | b'=' | b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn google_api_keys_and_oauth_tokens_are_redacted_accurately() {
        assert!(RULE_NAMES.contains(&"google"));

        let api_key = "AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe";
        assert_eq!(api_key.len(), 39);
        assert_eq!(
            redact(&format!("GOOGLE_API_KEY={api_key}")),
            Redacted {
                text: "GOOGLE_API_KEY=[REDACTED:google]".to_string(),
                hits: vec!["google"],
            }
        );

        // Negative bounds: 34 body chars (too short), 36 body chars (too long), or identifier prefix.
        assert_eq!(
            redact_str("AIza1234567890123456789012345678901234"),
            "AIza1234567890123456789012345678901234"
        );
        assert_eq!(
            redact_str("AIza123456789012345678901234567890123456"),
            "AIza123456789012345678901234567890123456"
        );
        assert_eq!(
            redact_str(&format!("prefix_{api_key}")),
            format!("prefix_{api_key}")
        );

        // Google OAuth (`ya29.` + >= 20 `[A-Za-z0-9._-]`)
        let oauth = "ya29.a0AfH6SMB_example-token.0123456789";
        assert_eq!(
            redact(&format!("token={oauth} ok")),
            Redacted {
                text: "token=[REDACTED:google] ok".to_string(),
                hits: vec!["google"],
            }
        );
        assert_eq!(
            redact_str("ya29.short_1234567890123"),
            "ya29.short_1234567890123"
        );
    }
}
