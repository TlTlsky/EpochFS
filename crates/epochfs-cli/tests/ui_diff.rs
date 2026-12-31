//! Runs `ui_diff.js`, which checks the diff component of the web UI: escaping of repository text,
//! line comparison, and how renames, mode changes, binary, empty and huge files are described.

use std::path::Path;
use std::process::Command;

#[test]
fn diff_component_escapes_text_and_describes_every_kind_of_change() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = Command::new("node")
        .arg(root.join("tests/ui_diff.js"))
        .arg(root.join("assets/ui"))
        .output()
        .unwrap_or_else(|e| panic!("SETUP: `node` is required for this test: {e}"));
    assert!(
        out.status.success(),
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
