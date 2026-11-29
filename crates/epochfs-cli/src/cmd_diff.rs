use std::fmt::Write as _;

use anyhow::Result;
use epochfs_core::model::BranchId;
use epochfs_core::version::{DiffResult, RevisionSpec, diff_revisions};

use crate::cmd_workspace::{
    WorkspaceLocator, meta_lower_dir, parse_rel_paths, resolve_target_branch, resolve_workspace,
    try_flush_branch_daemon,
};

pub fn run_diff(
    locator: WorkspaceLocator,
    rev1: String,
    rev2: Option<String>,
    branch: Option<String>,
    paths: Vec<String>,
    context: Option<usize>,
    json_out: bool,
) -> Result<()> {
    let (state_dir, meta) = resolve_workspace(&locator)?;
    let lower_dir = meta_lower_dir(&meta)?;
    let current_branch = resolve_target_branch(&state_dir, &locator, branch)?;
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
        try_flush_branch_daemon(&state_dir, b)?;
    }

    let parsed_paths = parse_rel_paths(&paths)?;
    let mut result = diff_revisions(
        &state_dir,
        &lower_dir,
        &current_branch_id,
        &rev1,
        &to_rev,
        &parsed_paths,
    )?;

    if let Some(ctx) = context
        && ctx < 3
    {
        apply_diff_context(&mut result, ctx);
    }

    if json_out {
        println!("{}", serde_json::to_string_pretty(&result)?);
    } else if !result.unified_text.is_empty() {
        print!("{}", result.unified_text);
    }
    Ok(())
}

fn apply_diff_context(diff: &mut DiffResult, context: usize) {
    let mut rebuilt = String::new();
    for file in &mut diff.files {
        if !file.is_binary {
            file.patch = recontext_patch(&file.patch, context);
        }
        rebuilt.push_str(&file.patch);
    }
    diff.unified_text = rebuilt;
}

fn parse_hunk_header(line: &str) -> Option<(usize, usize)> {
    let rest = line.strip_prefix("@@ -")?;
    let (old_part, after_old) = rest.split_once(" +")?;
    let (new_part, _) = after_old.split_once(" @@")?;
    let old_start = old_part
        .split_once(',')
        .map_or(old_part, |(s, _)| s)
        .parse::<usize>()
        .ok()?;
    let new_start = new_part
        .split_once(',')
        .map_or(new_part, |(s, _)| s)
        .parse::<usize>()
        .ok()?;
    Some((old_start, new_start))
}

fn recontext_patch(patch: &str, context: usize) -> String {
    let lines: Vec<&str> = patch.lines().collect();
    let mut out = String::new();
    let mut idx = 0usize;

    while idx < lines.len() {
        let line = lines[idx];
        if let Some((old_start, new_start)) = parse_hunk_header(line) {
            idx += 1;
            let mut hunk_lines = Vec::new();
            while idx < lines.len() && parse_hunk_header(lines[idx]).is_none() {
                hunk_lines.push(lines[idx]);
                idx += 1;
            }
            emit_recontexted_hunk(&hunk_lines, old_start, new_start, context, &mut out);
        } else {
            let _ = writeln!(out, "{line}");
            idx += 1;
        }
    }
    out
}

fn emit_recontexted_hunk(
    hunk_lines: &[&str],
    old_start: usize,
    new_start: usize,
    context: usize,
    out: &mut String,
) {
    let mut change_indices = Vec::new();
    for (i, line) in hunk_lines.iter().enumerate() {
        if !line.starts_with(' ') {
            change_indices.push(i);
        }
    }
    if change_indices.is_empty() {
        return;
    }

    let mut old_pos = vec![old_start; hunk_lines.len() + 1];
    let mut new_pos = vec![new_start; hunk_lines.len() + 1];
    for (i, line) in hunk_lines.iter().enumerate() {
        let adv_old = usize::from(line.starts_with(' ') || line.starts_with('-'));
        let adv_new = usize::from(line.starts_with(' ') || line.starts_with('+'));
        old_pos[i + 1] = old_pos[i] + adv_old;
        new_pos[i + 1] = new_pos[i] + adv_new;
    }

    let mut groups: Vec<(usize, usize)> = Vec::new();
    for ci in change_indices {
        let start = ci.saturating_sub(context);
        let end = (ci + context + 1).min(hunk_lines.len());
        if let Some(last) = groups.last_mut()
            && start <= last.1
        {
            last.1 = last.1.max(end);
        } else {
            groups.push((start, end));
        }
    }

    for (start, end) in groups {
        let o_start = old_pos[start];
        let n_start = new_pos[start];
        let o_count = old_pos[end] - o_start;
        let n_count = new_pos[end] - n_start;
        let _ = writeln!(out, "@@ -{o_start},{o_count} +{n_start},{n_count} @@");
        for line in &hunk_lines[start..end] {
            let _ = writeln!(out, "{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recontext_patch_trims_and_splits_hunks_accurately() {
        let patch = "\
diff --git a/f.txt b/f.txt
--- a/f.txt
+++ b/f.txt
@@ -1,9 +1,9 @@
 l1
 l2
 l3
-l4
+l4_edit
 l5
 l6
 l7
";
        let ctx0 = recontext_patch(patch, 0);
        assert!(ctx0.contains("@@ -4,1 +4,1 @@\n-l4\n+l4_edit\n"), "{ctx0}");
        let ctx1 = recontext_patch(patch, 1);
        assert!(
            ctx1.contains("@@ -3,3 +3,3 @@\n l3\n-l4\n+l4_edit\n l5\n"),
            "{ctx1}"
        );
    }
}
