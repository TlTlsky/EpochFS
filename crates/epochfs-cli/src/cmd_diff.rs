use anyhow::Result;
use epochfs_core::model::BranchId;
use epochfs_core::version::{RevisionSpec, diff_revisions_with_context};

use crate::cmd_workspace::{
    WorkspaceLocator, parse_rel_paths, resolve_workspace, try_flush_branch_daemon,
};

const DEFAULT_DIFF_CONTEXT_LINES: usize = 3;

#[must_use]
pub fn merge_diff_paths(mut paths: Vec<String>, literal_paths: Vec<String>) -> Vec<String> {
    paths.extend(literal_paths);
    paths
}

pub fn run_diff(
    locator: WorkspaceLocator,
    rev1: String,
    rev2: Option<String>,
    branch: Option<String>,
    paths: Vec<String>,
    context: Option<usize>,
    json_out: bool,
) -> Result<()> {
    let ws = resolve_workspace(&locator)?;
    let current_branch = ws.target_branch(branch)?;
    let current_branch_id = BranchId::new(&current_branch);

    let to_rev = rev2.unwrap_or_else(|| "@work".to_string());
    let from_spec = RevisionSpec::parse(&rev1)?;
    let to_spec = RevisionSpec::parse(&to_rev)?;

    let mut branches_to_flush = Vec::new();
    let b1 = from_spec
        .branch
        .as_ref()
        .unwrap_or(&current_branch_id)
        .as_str()
        .to_owned();
    branches_to_flush.push(b1);
    let b2 = to_spec
        .branch
        .as_ref()
        .unwrap_or(&current_branch_id)
        .as_str()
        .to_owned();
    if !branches_to_flush.contains(&b2) {
        branches_to_flush.push(b2);
    }
    for b in &branches_to_flush {
        try_flush_branch_daemon(&ws.state_dir, b)?;
    }

    let parsed_paths = parse_rel_paths(&paths)?;
    let context_lines = context.unwrap_or(DEFAULT_DIFF_CONTEXT_LINES);
    let result = diff_revisions_with_context(
        &ws.state_dir,
        &ws.meta.lower_dir,
        &current_branch_id,
        &rev1,
        &to_rev,
        &parsed_paths,
        context_lines,
    )?;

    if json_out {
        println!("{}", serde_json::to_string_pretty(&result)?);
    } else if !result.unified_text.is_empty() {
        print!("{}", result.unified_text);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use epochfs_core::cas::{CasConfig, CasStore};
    use epochfs_core::coalesce::PathRouter;
    use epochfs_core::version::{CheckpointOptions, create_checkpoint};
    use epochfs_core::wal_meta::Journal;
    use epochfs_core::workspace::write_workspace_json;

    use super::*;

    static COUNTER: AtomicU64 = AtomicU64::new(1);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let p = std::env::temp_dir()
                .join(format!("epochfs_diff_{name}_{}_{id}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn diff_revisions_with_context_supports_zero_and_large_context() {
        let dir = TestDir::new("ctx");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        fs::create_dir_all(&lower).unwrap();
        let initial = (1..=12)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(lower.join("f.txt"), &initial).unwrap();
        write_workspace_json(&state, "diff-ctx", &lower).unwrap();

        let main = BranchId::new("main");
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let cas = CasStore::open(&state, CasConfig::default()).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &main)
                .unwrap();
        }
        create_checkpoint(
            &state,
            &main,
            &CheckpointOptions {
                name: "base".into(),
                ..Default::default()
            },
        )
        .unwrap();

        let updated = initial.replace("line 7\n", "line 7 edited\n");
        fs::write(lower.join("f.txt"), updated).unwrap();

        let d0 = diff_revisions_with_context(&state, &lower, &main, "@cp:base", "@work", &[], 0)
            .unwrap();
        assert!(
            d0.unified_text
                .contains("@@ -7,1 +7,1 @@\n-line 7\n+line 7 edited\n"),
            "{}",
            d0.unified_text
        );

        let d5 = diff_revisions_with_context(&state, &lower, &main, "@cp:base", "@work", &[], 5)
            .unwrap();
        assert!(
            d5.unified_text.contains("@@ -2,11 +2,11 @@\n line 2\n"),
            "{}",
            d5.unified_text
        );
    }

    #[test]
    fn diff_preserves_comma_containing_paths_via_merge_diff_paths() {
        let dir = TestDir::new("comma");
        let lower = dir.0.join("lower");
        let state = dir.0.join("state");
        let comma_dir = lower.join("dir,1");
        fs::create_dir_all(&comma_dir).unwrap();
        fs::write(comma_dir.join("file,2.rs"), "fn old() {}\n").unwrap();
        fs::write(lower.join("other.txt"), "before\n").unwrap();
        write_workspace_json(&state, "diff-comma", &lower).unwrap();

        let main = BranchId::new("main");
        {
            let (mut journal, _) = Journal::open(&state).unwrap();
            let cas = CasStore::open(&state, CasConfig::default()).unwrap();
            let router = PathRouter::load(&lower).unwrap();
            journal
                .ensure_baseline_seeded(&lower, &cas, &router, &main)
                .unwrap();
        }
        create_checkpoint(
            &state,
            &main,
            &CheckpointOptions {
                name: "base".into(),
                ..Default::default()
            },
        )
        .unwrap();

        fs::write(comma_dir.join("file,2.rs"), "fn updated() {}\n").unwrap();
        fs::write(lower.join("other.txt"), "after\n").unwrap();

        let merged = merge_diff_paths(Vec::new(), vec!["dir,1/file,2.rs".to_string()]);
        let parsed = parse_rel_paths(&merged).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].as_str(), "dir,1/file,2.rs");

        let res =
            diff_revisions_with_context(&state, &lower, &main, "@cp:base", "@work", &parsed, 3)
                .unwrap();
        assert_eq!(res.files.len(), 1);
        assert_eq!(res.files[0].rel_path.as_str(), "dir,1/file,2.rs");
        assert!(
            res.unified_text.contains("+fn updated() {}"),
            "{}",
            res.unified_text
        );
        assert!(
            !res.unified_text.contains("other.txt"),
            "{}",
            res.unified_text
        );

        run_diff(
            WorkspaceLocator {
                state_dir: Some(state),
                ..Default::default()
            },
            "@cp:base".to_string(),
            Some("@work".to_string()),
            None,
            merged,
            Some(1),
            true,
        )
        .unwrap();
    }
}
