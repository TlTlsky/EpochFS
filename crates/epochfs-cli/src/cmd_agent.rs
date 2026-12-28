//! `epochfs agent list|config` subcommands generating ready-to-use MCP configs and `AGENTS.md`
//! instructions for mainstream coding agent tools.

use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Result, bail};
use clap::{Args, Subcommand};
use serde_json::json;

use crate::cmd_workspace::{WorkspaceLocator, write_output_file_atomic};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentTarget {
    ClaudeCode,
    Cursor,
    Windsurf,
    Antigravity,
    GeminiCli,
    Cline,
    Roo,
    Codex,
    OpenCode,
    VsCode,
    Zed,
    Continue,
    AgentsMd,
}

pub struct AgentTargetInfo {
    pub target: AgentTarget,
    pub id: &'static str,
    pub aliases: &'static [&'static str],
    pub format: &'static str,
    pub default_path: &'static str,
    pub description: &'static str,
    pub description_zh: &'static str,
}

const fn row(
    target: AgentTarget,
    id: &'static str,
    aliases: &'static [&'static str],
    format: &'static str,
    default_path: &'static str,
    description: &'static str,
    description_zh: &'static str,
) -> AgentTargetInfo {
    AgentTargetInfo {
        target,
        id,
        aliases,
        format,
        default_path,
        description,
        description_zh,
    }
}

pub const AGENT_TARGETS: &[AgentTargetInfo] = &[
    row(
        AgentTarget::ClaudeCode,
        "claude-code",
        &["claude"],
        "json",
        ".mcp.json",
        "Anthropic Claude Code project MCP config (`mcpServers`)",
        "Anthropic Claude Code 项目级 MCP 配置（`mcpServers`）",
    ),
    row(
        AgentTarget::Cursor,
        "cursor",
        &[],
        "json",
        ".cursor/mcp.json",
        "Cursor IDE project MCP config (`mcpServers`)",
        "Cursor IDE 项目级 MCP 配置（`mcpServers`）",
    ),
    row(
        AgentTarget::Windsurf,
        "windsurf",
        &[],
        "json",
        "~/.codeium/windsurf/mcp_config.json",
        "Windsurf IDE MCP config (`mcpServers`)",
        "Windsurf IDE 全局 MCP 配置（`mcpServers`）",
    ),
    row(
        AgentTarget::Antigravity,
        "antigravity",
        &["agy"],
        "json",
        "~/.gemini/antigravity/mcp_config.json",
        "Google Antigravity MCP config (`mcpServers`)",
        "Google Antigravity MCP 配置（`mcpServers`）",
    ),
    row(
        AgentTarget::GeminiCli,
        "gemini-cli",
        &["gemini"],
        "json",
        ".gemini/settings.json",
        "Gemini CLI project settings (`mcpServers`)",
        "Gemini CLI 项目级 MCP 设置（`mcpServers`）",
    ),
    row(
        AgentTarget::Cline,
        "cline",
        &[],
        "json",
        "cline_mcp_settings.json",
        "Cline VS Code extension MCP settings (`mcpServers`)",
        "Cline VS Code 扩展 MCP 设置（`mcpServers`）",
    ),
    row(
        AgentTarget::Roo,
        "roo",
        &["roo-code"],
        "json",
        ".roo/mcp.json",
        "Roo Code project MCP config (`mcpServers`)",
        "Roo Code 项目级 MCP 配置（`mcpServers`）",
    ),
    row(
        AgentTarget::Codex,
        "codex",
        &["codex-cli"],
        "toml",
        ".codex/config.toml",
        "OpenAI Codex CLI TOML config (`[mcp_servers.epochfs]`)",
        "OpenAI Codex CLI TOML 配置（`[mcp_servers.epochfs]`）",
    ),
    row(
        AgentTarget::OpenCode,
        "opencode",
        &[],
        "json",
        "opencode.json",
        "OpenCode local MCP config (`mcp.epochfs`)",
        "OpenCode 本地 MCP 配置（`mcp.epochfs`）",
    ),
    row(
        AgentTarget::VsCode,
        "vscode",
        &["copilot", "github-copilot"],
        "json",
        ".vscode/mcp.json",
        "VS Code / GitHub Copilot MCP config (`servers.epochfs`)",
        "VS Code / GitHub Copilot MCP 配置（`servers.epochfs`）",
    ),
    row(
        AgentTarget::Zed,
        "zed",
        &[],
        "json",
        ".zed/settings.json",
        "Zed editor context server settings (`context_servers.epochfs`)",
        "Zed 编辑器上下文服务配置（`context_servers.epochfs`）",
    ),
    row(
        AgentTarget::Continue,
        "continue",
        &["continue-dev"],
        "yaml",
        ".continue/mcpServers/epochfs.yaml",
        "Continue.dev YAML MCP server block",
        "Continue.dev YAML 格式 MCP 服务配置",
    ),
    row(
        AgentTarget::AgentsMd,
        "agents-md",
        &["aider", "agents.md"],
        "markdown",
        "AGENTS.md",
        "Universal AGENTS.md workflow guide (Aider, Codex, Claude Code, Cursor, OpenCode, Gemini CLI, Antigravity, Zed)",
        "通用 AGENTS.md 智能体工作流指南（适用于 Aider、Codex、Claude Code、Cursor 等）",
    ),
];

impl AgentTarget {
    #[must_use]
    pub fn info(self) -> &'static AgentTargetInfo {
        AGENT_TARGETS
            .iter()
            .find(|info| info.target == self)
            .expect("all AgentTarget variants present in AGENT_TARGETS")
    }
}

impl FromStr for AgentTarget {
    type Err = String;

    fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
        let needle = raw.trim().to_ascii_lowercase();
        for info in AGENT_TARGETS {
            if info.id == needle || info.aliases.contains(&needle.as_str()) {
                return Ok(info.target);
            }
        }
        let supported: Vec<&str> = AGENT_TARGETS.iter().map(|i| i.id).collect();
        Err(format!(
            "unknown agent target '{raw}'; supported targets: {}",
            supported.join(", ")
        ))
    }
}

#[derive(Debug, Clone, Args)]
pub struct AgentConfigArgs {
    /// Target coding agent tool (see `epochfs agent list`)
    pub target: AgentTarget,
    #[command(flatten)]
    pub locator: WorkspaceLocator,
    /// Explicit path to the `epochfs` executable (defaults to `"epochfs"` on PATH)
    #[arg(long)]
    pub bin: Option<PathBuf>,
    /// Write generated configuration to this path (creating parent directories if needed)
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum AgentCommand {
    /// List all supported coding agent targets and their standard config paths
    List {
        #[arg(long)]
        json: bool,
    },
    /// Generate native MCP configuration or universal AGENTS.md instructions for a coding agent
    Config(AgentConfigArgs),
}

pub fn run_agent(cmd: AgentCommand) -> Result<()> {
    match cmd {
        AgentCommand::List { json } => run_agent_list(json),
        AgentCommand::Config(args) => {
            let rendered = render_agent_config(args.target, &args.locator, args.bin.as_deref())?;
            match args.out {
                Some(out_path) => {
                    write_output_file_atomic(&out_path, rendered.as_bytes(), false)?;
                    localized!(
                        eprintln,
                        "wrote {} config to {}",
                        "已将 {} 配置写入 {}",
                        args.target.info().id,
                        out_path.display()
                    );
                }
                None => print!("{rendered}"),
            }
            Ok(())
        }
    }
}

fn run_agent_list(json_out: bool) -> Result<()> {
    if json_out {
        let items: Vec<_> = AGENT_TARGETS
            .iter()
            .map(|i| {
                json!({
                    "target": i.id,
                    "aliases": i.aliases,
                    "format": i.format,
                    "default_path": i.default_path,
                    "description": i.description,
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&items)?);
    } else if crate::i18n::chinese() {
        println!(
            "{:<10} {:<6} {:<34} 说明",
            "目标标识", "配置格式", "默认配置路径"
        );
        for i in AGENT_TARGETS {
            println!(
                "{:<14} {:<8} {:<40} {}",
                i.id, i.format, i.default_path, i.description_zh
            );
        }
    } else {
        for i in AGENT_TARGETS {
            println!(
                "{:<14} {:<8} {:<40} {}",
                i.id, i.format, i.default_path, i.description
            );
        }
    }
    Ok(())
}

fn locator_strings(locator: &WorkspaceLocator) -> Vec<String> {
    epochfs_mcp::build_locator_args(
        locator.lower.as_deref(),
        locator.state_dir.as_deref(),
        locator.workspace.as_deref(),
        locator.mount.as_deref(),
    )
    .into_iter()
    .map(|s| s.to_string_lossy().into_owned())
    .collect()
}

fn shell_quote(s: &str) -> String {
    let is_safe = !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b':' | b'@' | b'=' | b'-')
        });
    if is_safe {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

fn render_agents_md(bin: &str, loc_args: &[String]) -> String {
    let bin = shell_quote(bin);
    let loc_suffix = if loc_args.is_empty() {
        String::new()
    } else {
        let quoted: Vec<String> = loc_args.iter().map(|a| shell_quote(a)).collect();
        format!(" {}", quoted.join(" "))
    };
    format!(
        "# EpochFS Workspace Guide for Coding Agents\n\n\
         This workspace is tracked by **EpochFS** (attributable, versioned user-space filesystem with ReadSet-bound claims).\n\
         Inside an EpochFS mount or initialized repository, `{bin}` auto-discovers the active workspace and branch from CWD or `EPOCHFS_MOUNT` / `EPOCHFS_WORKSPACE`.\n\n\
         ## Core Workflow\n\n\
         1. **Inspect status & history** before editing:\n\
            `{bin} status{loc_suffix} --json` / `{bin} history{loc_suffix} --limit 20 --json`\n\
         2. **Checkpoint & diff** around multi-file edits:\n\
            `{bin} checkpoint create{loc_suffix} pre-edit --note \"baseline\"` / `{bin} diff{loc_suffix} @cp:pre-edit`\n\
         3. **Bind ReadSet claims** (`EPOCHFS_SESSION` is set automatically under `{bin} run`):\n\
            `{bin} readset show{loc_suffix} --json`\n\
            `{bin} claim add{loc_suffix} --kind TestResult --summary \"cargo test passes\"`\n\
            `{bin} claim verify{loc_suffix} --json`\n\
         4. **Handoff & conflicts**:\n\
            `{bin} handoff export{loc_suffix} --out handoff.json --json` / `{bin} handoff verify{loc_suffix} handoff.json --json`\n\
            `{bin} conflicts list{loc_suffix} --json`\n\
         5. **Attributed CLI session launch** (auto-infers actor & session for Aider, Claude Code, Codex, Gemini CLI, OpenCode):\n\
            `{bin} run -- aider`\n"
    )
}

pub fn render_agent_config(
    target: AgentTarget,
    locator: &WorkspaceLocator,
    bin: Option<&Path>,
) -> Result<String> {
    let bin_str = match bin {
        Some(p) => {
            let s = p.to_string_lossy();
            if s.trim().is_empty() || s.chars().any(char::is_control) {
                bail!("--bin must not be empty or contain control characters");
            }
            s.into_owned()
        }
        None => "epochfs".to_string(),
    };
    let loc_args = locator_strings(locator);
    let mut mcp_args = Vec::with_capacity(1 + loc_args.len());
    mcp_args.push("mcp".to_string());
    mcp_args.extend(loc_args.iter().cloned());

    let pretty_json = |val: serde_json::Value| -> Result<String> {
        Ok(format!("{}\n", serde_json::to_string_pretty(&val)?))
    };

    match target {
        AgentTarget::ClaudeCode
        | AgentTarget::Cursor
        | AgentTarget::Windsurf
        | AgentTarget::Antigravity
        | AgentTarget::GeminiCli
        | AgentTarget::Cline
        | AgentTarget::Roo => pretty_json(json!({
            "mcpServers": { "epochfs": { "command": bin_str, "args": mcp_args } }
        })),
        AgentTarget::Codex => {
            let cmd_q = serde_json::to_string(&bin_str)?;
            let args_q = mcp_args
                .iter()
                .map(serde_json::to_string)
                .collect::<std::result::Result<Vec<_>, _>>()?
                .join(", ");
            Ok(format!(
                "# EpochFS MCP server for OpenAI Codex CLI.\n\
                 # In `workspace-write` sandbox mode, allow state-dir writes with:\n\
                 #   codex --add-dir \"${{XDG_STATE_HOME:-$HOME/.local/state}}/epochfs\"\n\
                 [mcp_servers.epochfs]\n\
                 command = {cmd_q}\n\
                 args = [{args_q}]\n"
            ))
        }
        AgentTarget::OpenCode => {
            let mut full_cmd = vec![bin_str];
            full_cmd.extend(mcp_args);
            pretty_json(json!({
                "mcp": { "epochfs": { "type": "local", "command": full_cmd } }
            }))
        }
        AgentTarget::VsCode => pretty_json(json!({
            "servers": { "epochfs": { "type": "stdio", "command": bin_str, "args": mcp_args } }
        })),
        AgentTarget::Zed => pretty_json(json!({
            "context_servers": { "epochfs": { "command": { "path": bin_str, "args": mcp_args } } }
        })),
        AgentTarget::Continue => {
            let cmd_q = serde_json::to_string(&bin_str)?;
            let mut yaml = format!(
                "name: EpochFS MCP\nversion: 0.1.0\nschema: v1\nmcpServers:\n  - name: epochfs\n    command: {cmd_q}\n    args:\n"
            );
            for arg in &mcp_args {
                yaml.push_str(&format!("      - {}\n", serde_json::to_string(arg)?));
            }
            Ok(yaml)
        }
        AgentTarget::AgentsMd => Ok(render_agents_md(&bin_str, &loc_args)),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::Value;

    use super::*;

    #[test]
    fn all_agent_targets_parse_and_render_valid_zero_arg_and_scoped_configs() {
        let zero_loc = WorkspaceLocator::default();
        let scoped_loc = WorkspaceLocator {
            workspace: Some("demo-ws".to_string()),
            ..Default::default()
        };

        for name in [
            "claude-code",
            "claude",
            "cursor",
            "windsurf",
            "antigravity",
            "gemini-cli",
            "cline",
            "roo",
        ] {
            let target = AgentTarget::from_str(name).unwrap();
            let parsed_zero: Value =
                serde_json::from_str(&render_agent_config(target, &zero_loc, None).unwrap())
                    .unwrap();
            assert_eq!(parsed_zero["mcpServers"]["epochfs"]["command"], "epochfs");
            assert_eq!(parsed_zero["mcpServers"]["epochfs"]["args"], json!(["mcp"]));

            let parsed_scoped: Value = serde_json::from_str(
                &render_agent_config(target, &scoped_loc, Some(Path::new("/opt/bin/epochfs")))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                parsed_scoped["mcpServers"]["epochfs"]["command"],
                "/opt/bin/epochfs"
            );
            assert_eq!(
                parsed_scoped["mcpServers"]["epochfs"]["args"],
                json!(["mcp", "--workspace", "demo-ws"])
            );
        }

        let codex = render_agent_config(AgentTarget::Codex, &zero_loc, None).unwrap();
        assert!(codex.contains("[mcp_servers.epochfs]"), "{codex}");
        assert!(codex.contains("--add-dir"), "{codex}");
        assert!(codex.contains("command = \"epochfs\""), "{codex}");
        assert!(codex.contains("args = [\"mcp\"]"), "{codex}");

        let codex_scoped = render_agent_config(AgentTarget::Codex, &scoped_loc, None).unwrap();
        assert!(
            codex_scoped.contains("args = [\"mcp\", \"--workspace\", \"demo-ws\"]"),
            "{codex_scoped}"
        );

        let opencode: Value = serde_json::from_str(
            &render_agent_config(AgentTarget::OpenCode, &zero_loc, None).unwrap(),
        )
        .unwrap();
        assert_eq!(opencode["mcp"]["epochfs"]["type"], "local");
        assert_eq!(
            opencode["mcp"]["epochfs"]["command"],
            json!(["epochfs", "mcp"])
        );

        let vscode: Value = serde_json::from_str(
            &render_agent_config(AgentTarget::VsCode, &zero_loc, None).unwrap(),
        )
        .unwrap();
        assert_eq!(vscode["servers"]["epochfs"]["type"], "stdio");
        assert_eq!(vscode["servers"]["epochfs"]["args"], json!(["mcp"]));

        let zed: Value =
            serde_json::from_str(&render_agent_config(AgentTarget::Zed, &zero_loc, None).unwrap())
                .unwrap();
        assert_eq!(
            zed["context_servers"]["epochfs"]["command"]["path"],
            "epochfs"
        );
        assert_eq!(
            zed["context_servers"]["epochfs"]["command"]["args"],
            json!(["mcp"])
        );

        let cont = render_agent_config(AgentTarget::Continue, &scoped_loc, None).unwrap();
        assert!(cont.contains("schema: v1"), "{cont}");
        assert!(cont.contains("- name: epochfs"), "{cont}");
        assert!(cont.contains("- \"--workspace\""), "{cont}");
        assert!(cont.contains("- \"demo-ws\""), "{cont}");

        assert_eq!(
            AgentTarget::from_str("aider").unwrap(),
            AgentTarget::AgentsMd
        );
        let md = render_agent_config(AgentTarget::AgentsMd, &zero_loc, None).unwrap();
        assert!(md.contains("epochfs status --json"), "{md}");
        assert!(md.contains("epochfs run -- aider"), "{md}");
        assert!(AgentTarget::from_str("unknown-tool").is_err());
    }

    #[test]
    fn agent_config_out_creates_parent_dirs_and_writes_atomically() {
        let dir =
            std::env::temp_dir().join(format!("epochfs_agent_cfg_out_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let out_file = dir.join(".cursor/mcp.json");

        run_agent(AgentCommand::Config(AgentConfigArgs {
            target: AgentTarget::Cursor,
            locator: WorkspaceLocator::default(),
            bin: None,
            out: Some(out_file.clone()),
        }))
        .unwrap();

        let parsed: Value = serde_json::from_str(&fs::read_to_string(&out_file).unwrap()).unwrap();
        assert_eq!(parsed["mcpServers"]["epochfs"]["args"], json!(["mcp"]));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn agents_md_shell_quotes_paths_with_spaces_and_metacharacters() {
        assert_eq!(shell_quote("epochfs"), "epochfs");
        assert_eq!(shell_quote("/opt/bin/epochfs"), "/opt/bin/epochfs");
        assert_eq!(shell_quote("--mount"), "--mount");
        assert_eq!(shell_quote(""), "''");
        assert_eq!(
            shell_quote("/tmp/my ws/dir with spaces"),
            "'/tmp/my ws/dir with spaces'"
        );
        assert_eq!(shell_quote("/tmp/it's a ws"), "'/tmp/it'\\''s a ws'");

        let spaced_loc = WorkspaceLocator {
            mount: Some(PathBuf::from("/tmp/my ws/dir with spaces")),
            ..Default::default()
        };
        let md = render_agent_config(
            AgentTarget::AgentsMd,
            &spaced_loc,
            Some(Path::new("/opt/my apps/epochfs")),
        )
        .unwrap();
        assert!(
            md.contains(
                "'/opt/my apps/epochfs' status --mount '/tmp/my ws/dir with spaces' --json"
            ),
            "{md}"
        );
        assert!(
            md.contains("'/opt/my apps/epochfs' claim add --mount '/tmp/my ws/dir with spaces' --kind TestResult --summary \"cargo test passes\""),
            "{md}"
        );
        assert!(md.contains("'/opt/my apps/epochfs' run -- aider"), "{md}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir =
                std::env::temp_dir().join(format!("epochfs_agent_md_quote_{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            let bin_dir = dir.join("opt/my apps");
            let mnt_dir = dir.join("my ws/dir with spaces");
            fs::create_dir_all(&bin_dir).unwrap();
            fs::create_dir_all(&mnt_dir).unwrap();
            let fake_bin = bin_dir.join("epochfs");
            fs::write(
                &fake_bin,
                "#!/bin/sh\nfor a in \"$@\"; do printf '[%s]' \"$a\"; done\n",
            )
            .unwrap();
            fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o755)).unwrap();

            let loc = WorkspaceLocator {
                mount: Some(mnt_dir.clone()),
                ..Default::default()
            };
            let rendered =
                render_agent_config(AgentTarget::AgentsMd, &loc, Some(&fake_bin)).unwrap();
            let cmd_line = format!(
                "{} status --mount {} --json",
                shell_quote(&fake_bin.to_string_lossy()),
                shell_quote(&mnt_dir.to_string_lossy())
            );
            assert!(rendered.contains(&cmd_line), "{rendered}");

            let out = std::process::Command::new("sh")
                .args(["-c", &cmd_line])
                .output()
                .unwrap();
            assert!(out.status.success());
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                format!("[status][--mount][{}][--json]", mnt_dir.display())
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }
}
