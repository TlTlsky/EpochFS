//! Manifest line serializer and parser.

/// A single tracked file entry in a workspace manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestEntry {
    pub rel_path: String,
    pub size_bytes: u64,
    pub digest_hex: String,
}

impl ManifestEntry {
    /// Serializes this entry as `rel_path|size_bytes|digest_hex`.
    #[must_use]
    pub fn format_line(&self) -> String {
        format!("{}|{}|{}", self.rel_path, self.size_bytes, self.digest_hex)
    }

    /// Parses a `rel_path|size_bytes|digest_hex` manifest line.
    pub fn parse_line(line: &str) -> Result<Self, String> {
        let mut parts = line.trim().split('|');
        let rel_path = parts
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing rel_path".to_string())?;
        let size_str = parts
            .next()
            .ok_or_else(|| "missing size_bytes".to_string())?;
        let digest_hex = parts
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing digest_hex".to_string())?;
        if parts.next().is_some() {
            return Err("unexpected extra fields in manifest line".to_string());
        }
        let size_bytes = size_str
            .parse::<u64>()
            .map_err(|e| format!("invalid size_bytes: {e}"))?;
        Ok(Self {
            rel_path: rel_path.to_string(),
            size_bytes,
            digest_hex: digest_hex.to_string(),
        })
    }
}
