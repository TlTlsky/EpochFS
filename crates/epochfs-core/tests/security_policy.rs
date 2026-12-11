//! security & privacy integration tests:
//! sensitive-path exclusion, regex-free secret redaction, DB/handoff/checkpoint/audit wiring,
//! and end-to-end CAS/ReadSet/restore isolation.

use std::ffi::OsStr;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use epochfs_core::cas::{CasConfig, CasStore};
use epochfs_core::coalesce::{PathRoute, PathRouter};
use epochfs_core::intercept::{
    InterceptConfig, SharedInterceptRuntime, ViewSessionCore, open_flags,
};
use epochfs_core::model::{
    ActorId, BranchId, ContentHash, EvidenceSource, OpKind, RelPath, Result as CoreResult,
    SessionId, TrustLevel,
};
use epochfs_core::platform::{AttributedIdentity, AttributionProbe};
use epochfs_core::readset::{
    ClaimKind, HandoffExportRequest, HandoffVerdict, RegisterClaim, export_handoff, register_claim,
    verify_handoff,
};
use epochfs_core::runtime::ROOT_INODE_ID;
use epochfs_core::security_gc::policy::DEFAULT_SENSITIVE_RULES;
use epochfs_core::security_gc::redact::{RULE_NAMES, Redacted, redact, redact_str};
use epochfs_core::version::{
    CheckpointOptions, HistoryFilterExt, RestoreOptions, create_checkpoint_with_journal,
    restore_with_journal,
};
use epochfs_core::wal_meta::{Journal, MetaDb};
use tempfile::tempdir;

#[derive(Debug)]
struct StaticProbe;

impl AttributionProbe for StaticProbe {
    fn resolve(&self, view_id: &str, pid: u32, _uid: u32) -> CoreResult<AttributedIdentity> {
        Ok(AttributedIdentity {
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new(view_id),
            tool: epochfs_core::model::ToolContext {
                tool_name: "sec-test".to_string(),
                pid,
                ppid: 1,
                exe_basename: "sec-test".to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
        })
    }
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn count_cas_objects(cas_dir: &Path) -> usize {
    let mut count = 0usize;
    let Ok(buckets) = fs::read_dir(cas_dir) else {
        return 0;
    };
    for bucket in buckets.flatten() {
        if bucket.path().is_dir()
            && let Ok(entries) = fs::read_dir(bucket.path())
        {
            for entry in entries.flatten() {
                if entry.path().is_file() {
                    count += 1;
                }
            }
        }
    }
    count
}

#[test]
fn test_router_sensitive_paths_and_epochfsignore_secret_directives() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join(".epochfsignore"),
        "# sensitive directives\nsecret:*.p12\nsecret:secrets/**\n*.log\n",
    )
    .unwrap();

    let router = PathRouter::load(dir.path()).unwrap();
    assert!(
        DEFAULT_SENSITIVE_RULES
            .iter()
            .all(|rule| router.sensitive_rules().iter().any(|r| r == rule))
    );
    assert!(router.sensitive_rules().iter().any(|r| r == "*.p12"));
    assert!(router.sensitive_rules().iter().any(|r| r == "secrets/**"));
    // `secret:` lines must not pollute normal bypass rules.
    assert!(!router.rules().iter().any(|r| r.starts_with("secret:")));
    assert!(router.rules().iter().any(|r| r == "*.log"));

    let sensitive_cases = [
        (".env", "secret:.env"),
        ("sub/nested/.env", "secret:.env"),
        (".env.local", "secret:.env.*"),
        ("apps/api/.env.production", "secret:.env.*"),
        ("certs/server.pem", "secret:*.pem"),
        ("tls/private.key", "secret:*.key"),
        ("foo_credentials.json", "secret:*credentials*"),
        ("sub/service_credentials_v2.yaml", "secret:*credentials*"),
        ("id_rsa.pub", "secret:id_rsa*"),
        ("home/.ssh/id_rsa", "secret:id_rsa*"),
        ("certs/client.p12", "secret:*.p12"),
        ("secrets/api/token.txt", "secret:secrets/**"),
        // Sensitive rules are checked BEFORE normal bypass rules (`**/target/**`).
        ("target/.env", "secret:.env"),
    ];

    for (path, expected_rule) in sensitive_cases {
        let rel = RelPath::new(path).unwrap();
        assert_eq!(
            router.route(&rel),
            PathRoute::Bypassed {
                matched_rule: expected_rule.to_string(),
                group_prefix: rel,
            },
            "unexpected route for {path}"
        );
    }

    // `.git/.env` remains GitProtected, `.epochfsignore` remains Tracked.
    assert_eq!(
        router.route(&RelPath::new(".git/.env").unwrap()),
        PathRoute::GitProtected
    );
    assert_eq!(
        router.route(&RelPath::new(".epochfsignore").unwrap()),
        PathRoute::Tracked
    );
    // Normal tracked source and normal bypass still work as expected.
    assert_eq!(
        router.route(&RelPath::new("src/main.rs").unwrap()),
        PathRoute::Tracked
    );
    assert_eq!(
        router.route(&RelPath::new("logs/app.log").unwrap()),
        PathRoute::Bypassed {
            matched_rule: "*.log".to_string(),
            group_prefix: RelPath::new("logs").unwrap(),
        }
    );
}

#[test]
fn test_redaction_scanners_positive_negative_and_multi_hit() {
    assert_eq!(
        RULE_NAMES,
        &["openai", "github", "aws", "google", "bearer", "private_key"]
    );

    // OpenAI positive & negative
    let openai_std = "key=sk-1234567890abcdefghij";
    assert_eq!(
        redact(openai_std),
        Redacted {
            text: "key=[REDACTED:openai]".to_string(),
            hits: vec!["openai"],
        }
    );
    let openai_proj = "sk-proj-AbCdEf0123456789_-xyz";
    assert_eq!(redact_str(openai_proj), "[REDACTED:openai]");
    assert_eq!(redact_str("sk-abc"), "sk-abc");
    assert_eq!(
        redact_str("sk-1234567890123456789"),
        "sk-1234567890123456789"
    );
    assert_eq!(
        redact_str("task-1234567890abcdefghij"),
        "task-1234567890abcdefghij"
    );

    // GitHub positive (`ghp_`..`ghr_` and `github_pat_`) & negative
    for prefix in ["ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_"] {
        let tok = format!("{prefix}1234567890AbCdEfGhIj");
        assert_eq!(
            redact(&tok),
            Redacted {
                text: "[REDACTED:github]".to_string(),
                hits: vec!["github"],
            }
        );
    }
    assert_eq!(
        redact_str("ghp_1234567890123456789"),
        "ghp_1234567890123456789"
    );

    // AWS positive (`AKIA` and `ASIA`, exact 16 chars) & negative
    assert_eq!(redact_str("AKIAIOSFODNN7EXAMPLE"), "[REDACTED:aws]");
    assert_eq!(redact_str("ASIA1234567890ABCDEF"), "[REDACTED:aws]");
    assert_eq!(
        redact_str("AKIA1234567890ABCDE"),
        "AKIA1234567890ABCDE" // 15 chars
    );
    assert_eq!(
        redact_str("AKIA1234567890ABCDEFG"),
        "AKIA1234567890ABCDEFG" // 17 chars
    );

    // Google API key (`AIza` + 35 `[A-Za-z0-9_-]`) & OAuth (`ya29.` + >=20 `[A-Za-z0-9._-]`)
    assert_eq!(
        redact_str("key=AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe"),
        "key=[REDACTED:google]"
    );
    assert_eq!(
        redact_str("oauth=ya29.a0AfH6SMB_example-token.012345"),
        "oauth=[REDACTED:google]"
    );
    assert_eq!(
        redact_str("AIza1234567890123456789012345678901234"),
        "AIza1234567890123456789012345678901234"
    );
    assert_eq!(redact_str("ya29.too_short_12345"), "ya29.too_short_12345");

    // Bearer positive (case-insensitive) & negative
    assert_eq!(
        redact_str("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc+def/123="),
        "Authorization: [REDACTED:bearer]"
    );
    assert_eq!(redact_str("bearer 0123456789abcdef"), "[REDACTED:bearer]");
    assert_eq!(redact_str("Bearer short"), "Bearer short");
    assert_eq!(
        redact_str("Bearer 123456789012345"),
        "Bearer 123456789012345"
    );

    // Private key positive (full block & truncated) & negative (non-private block)
    let pem = "before\n-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA\n-----END RSA PRIVATE KEY-----\nafter";
    assert_eq!(redact_str(pem), "before\n[REDACTED:private_key]\nafter");
    let truncated_pem = "prefix -----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBg";
    assert_eq!(redact_str(truncated_pem), "prefix [REDACTED:private_key]");
    let public_pem = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0B\n-----END PUBLIC KEY-----";
    assert_eq!(redact_str(public_pem), public_pem);

    // Multiple hits & deduplicated first-seen hit order
    let multi = concat!(
        "a=sk-1234567890abcdefghij ",
        "b=ghp_1234567890AbCdEfGhIj ",
        "c=sk-proj-1234567890abcdefghij ",
        "d=AKIAIOSFODNN7EXAMPLE ",
        "e=Bearer token_0123456789ab"
    );
    let out = redact(multi);
    assert_eq!(
        out.text,
        "a=[REDACTED:openai] b=[REDACTED:github] c=[REDACTED:openai] d=[REDACTED:aws] e=[REDACTED:bearer]"
    );
    assert_eq!(out.hits, vec!["openai", "github", "aws", "bearer"]);

    // Overlapping Bearer + OpenAI token leaves zero raw secret bytes.
    let overlap = "Authorization: Bearer sk-1234567890abcdefghij";
    let overlap_out = redact(overlap);
    assert_eq!(overlap_out.text, "Authorization: [REDACTED:bearer]");
    assert!(!overlap_out.text.contains("sk-1234567890"));
}

#[test]
fn test_end_to_end_sensitive_isolation_and_redacted_persistence() {
    let dir = tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let lower_dir = dir.path().join("lower");
    fs::create_dir_all(&lower_dir).unwrap();

    // Seed one tracked file and one sensitive `.env` in lower before mount/runtime.
    let normal_v1 = b"pub fn hello() -> i32 { 1 }\n";
    let env_secret_v1 = b"OPENAI_API_KEY=sk-initialsecret1234567890\n";
    fs::write(lower_dir.join("lib.rs"), normal_v1).unwrap();
    fs::write(lower_dir.join(".env"), env_secret_v1).unwrap();

    let (mut journal, _) = Journal::open(&state_dir).unwrap();
    let cas = CasStore::open(&state_dir, CasConfig::default()).unwrap();
    let router = PathRouter::load(&lower_dir).unwrap();
    let branch = BranchId::new("main");
    let seeded = journal
        .ensure_baseline_seeded(&lower_dir, &cas, &router, &branch)
        .unwrap();
    assert_eq!(seeded, 1);

    // Baseline seeding must NOT put `.env` into CAS.
    assert_eq!(count_cas_objects(&state_dir.join("cas")), 1);
    assert!(cas.get(&ContentHash::of(env_secret_v1)).is_err());

    let shared = SharedInterceptRuntime::new(
        lower_dir.clone(),
        journal,
        cas,
        InterceptConfig {
            state_dir: state_dir.clone(),
            branch_id: branch.clone(),
            coalesce_window: Duration::ZERO,
        },
        Arc::new(StaticProbe),
    )
    .unwrap();
    let mut view = ViewSessionCore::with_shared_runtime(Arc::clone(&shared), "agy-sec");

    // Read normal tracked file -> captured in ReadSet.
    let lib_entry = view.lookup_op(ROOT_INODE_ID, OsStr::new("lib.rs")).unwrap();
    let (fh_lib, _) = view
        .open_existing(101, 1000, lib_entry.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view.read_handle(fh_lib, 0, 128).unwrap(), normal_v1);
    view.release_handle(101, 1000, fh_lib).unwrap();

    // Create/write and read sensitive `.env.local` and read `.env`.
    let (env_local_attr, fh_local, _) = view
        .create_file(
            101,
            1000,
            ROOT_INODE_ID,
            OsStr::new(".env.local"),
            0o600,
            0,
            open_flags::O_RDWR | open_flags::O_CREAT,
        )
        .unwrap();
    let env_secret_v2 = b"GITHUB_TOKEN=ghp_superSecretTokenValue123456\n";
    view.write_handle(101, fh_local, 0, env_secret_v2).unwrap();
    assert_eq!(view.read_handle(fh_local, 0, 128).unwrap(), env_secret_v2);
    view.release_handle(101, 1000, fh_local).unwrap();

    // Also reopen `.env.local` O_RDONLY and read it -> must NEVER enter ReadSet or CAS.
    let (fh_local_ro, _) = view
        .open_existing(101, 1000, env_local_attr.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(
        view.read_handle(fh_local_ro, 0, 128).unwrap(),
        env_secret_v2
    );
    view.release_handle(101, 1000, fh_local_ro).unwrap();

    let env_entry = view.lookup_op(ROOT_INODE_ID, OsStr::new(".env")).unwrap();
    let (fh_env, _) = view
        .open_existing(101, 1000, env_entry.ino, open_flags::O_RDONLY)
        .unwrap();
    assert_eq!(view.read_handle(fh_env, 0, 128).unwrap(), env_secret_v1);
    view.release_handle(101, 1000, fh_env).unwrap();

    // Verify ReadSet contains ONLY `lib.rs` (never `.env` or `.env.local`) and CAS still has only 1 object.
    shared
        .engine()
        .with_journal_mut(false, |j| {
            let rs = j
                .db()
                .list_readset(Some(&SessionId::new("agy-sec")), Some(&branch))
                .unwrap();
            assert_eq!(rs.len(), 1);
            assert_eq!(rs[0].rel_path, RelPath::new("lib.rs").unwrap());

            let bypass_events = j
                .db()
                .query_history_ext(&HistoryFilterExt {
                    branch: Some("main".to_string()),
                    op: Some(OpKind::BypassWrite),
                    limit: 20,
                    ..Default::default()
                })
                .unwrap();
            assert!(!bypass_events.is_empty());
            assert!(bypass_events.iter().any(|ev| {
                ev.rel_path == RelPath::new(".env.local").unwrap()
                    && ev.meta.audit_reason.as_deref() == Some("bypass:secret:.env.*")
                    && ev.after_state.content_hash.is_none()
            }));
            Ok(())
        })
        .unwrap();
    assert_eq!(count_cas_objects(&state_dir.join("cas")), 1);

    // Create checkpoint before modifying `lib.rs`, with a secret in checkpoint `note`.
    let raw_cp_secret = "sk-checkpointSecretToken1234567890";
    let cp = shared
        .engine()
        .with_journal_mut(true, |j| {
            create_checkpoint_with_journal(
                j,
                &branch,
                &CheckpointOptions {
                    name: "cp-sec".to_string(),
                    note: Some(format!("note with {raw_cp_secret}")),
                    ..Default::default()
                },
            )
        })
        .unwrap();
    assert_eq!(cp.note.as_deref(), Some("note with [REDACTED:openai]"));

    // Register a claim containing raw OpenAI + GitHub secrets, and export a handoff bundle.
    let raw_openai = "sk-claimSecretOpenAiToken12345678";
    let raw_github = "ghp_claimSecretGithubToken12345678";
    let mut db = MetaDb::open(state_dir.join("meta.db")).unwrap();
    let claim = register_claim(
        &mut db,
        RegisterClaim {
            branch_id: branch.clone(),
            session_id: SessionId::new("agy-sec"),
            actor_id: Some(ActorId::new("agent:antigravity")),
            kind: ClaimKind::Summary,
            summary: format!("tested {raw_openai} and {raw_github}"),
            paths: None,
        },
    )
    .unwrap();
    assert_eq!(
        claim.summary,
        "tested [REDACTED:openai] and [REDACTED:github]"
    );

    let bundle = export_handoff(
        &mut db,
        HandoffExportRequest {
            workspace_id: "ws-sec".to_string(),
            branch_id: branch.clone(),
            session_id: SessionId::new("agy-sec"),
            checkpoint: Some("cp-sec".to_string()),
        },
    )
    .unwrap();
    assert_eq!(bundle.claims.len(), 1);
    assert_eq!(
        bundle.claims[0].summary,
        "tested [REDACTED:openai] and [REDACTED:github]"
    );
    let verify_rep = verify_handoff(&db, &bundle, None, "ws-sec", true).unwrap();
    assert_eq!(verify_rep.verdict, HandoffVerdict::Accept);
    assert!(verify_rep.integrity_ok);

    // Verify EngineState::commit_events redacts `audit_reason` before hitting WAL/SQLite.
    let raw_audit_secret = "Bearer auditSecretBearerToken1234";
    shared
        .engine()
        .commit_events(vec![epochfs_core::model::WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: 1_700_000_000_000_000_000,
            actor_id: ActorId::new("agent:antigravity"),
            session_id: SessionId::new("agy-sec"),
            tool: epochfs_core::model::ToolContext {
                tool_name: "sec-test".to_string(),
                pid: 1,
                ppid: 1,
                exe_basename: "sec-test".to_string(),
            },
            trust_level: TrustLevel::L3,
            evidence: EvidenceSource::MountView,
            op: OpKind::Read,
            branch_id: branch.clone(),
            rel_path: RelPath::new("lib.rs").unwrap(),
            dst_path: None,
            inode_id: epochfs_core::model::InodeId(1),
            before_state: epochfs_core::model::FileState::default(),
            after_state: epochfs_core::model::FileState::default(),
            meta: epochfs_core::model::EventMeta {
                coalesced_count: 1,
                audit_reason: Some(format!("audit {raw_audit_secret}")),
                ..Default::default()
            },
        }])
        .unwrap();
    let audit_events = db
        .query_history_ext(&HistoryFilterExt {
            branch: Some("main".to_string()),
            op: Some(OpKind::Read),
            limit: 10,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(audit_events.len(), 1);
    assert_eq!(
        audit_events[0].meta.audit_reason.as_deref(),
        Some("audit [REDACTED:bearer]")
    );

    // Modify `lib.rs` via view, then restore to `@cp:cp-sec` -> `.env` and `.env.local` are preserved untouched!
    let (fh_lib_w, _) = view
        .open_existing(
            101,
            1000,
            lib_entry.ino,
            open_flags::O_WRONLY | open_flags::O_TRUNC,
        )
        .unwrap();
    view.write_handle(101, fh_lib_w, 0, b"pub fn hello() -> i32 { 2 }\n")
        .unwrap();
    view.release_handle(101, 1000, fh_lib_w).unwrap();
    drop(view);

    let restore_report = shared
        .engine()
        .with_journal_mut(true, |j| {
            let cas_ro = CasStore::open(&state_dir, CasConfig::default())?;
            restore_with_journal(
                j,
                &lower_dir,
                &branch,
                &cas_ro,
                &router,
                &RestoreOptions {
                    rev: "@cp:cp-sec".to_string(),
                    ..Default::default()
                },
            )
        })
        .unwrap();
    assert!(restore_report.skipped_bypass);
    assert_eq!(fs::read(lower_dir.join("lib.rs")).unwrap(), normal_v1);
    assert_eq!(fs::read(lower_dir.join(".env")).unwrap(), env_secret_v1);
    assert_eq!(
        fs::read(lower_dir.join(".env.local")).unwrap(),
        env_secret_v2
    );

    // Force SQLite WAL checkpoint and verify raw bytes of `meta.db` and `wal.log` contain NO raw secrets.
    db.conn()
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    drop(db);

    for artifact in [
        state_dir.join("meta.db"),
        state_dir.join("meta.db-wal"),
        state_dir.join("wal.log"),
    ] {
        if artifact.exists() {
            let bytes = fs::read(&artifact).unwrap();
            for needle in [
                raw_cp_secret.as_bytes(),
                raw_openai.as_bytes(),
                raw_github.as_bytes(),
                raw_audit_secret.as_bytes(),
                b"sk-initialsecret1234567890".as_slice(),
                b"ghp_superSecretTokenValue123456".as_slice(),
            ] {
                assert!(
                    !contains_bytes(&bytes, needle),
                    "raw secret {:?} leaked into {}",
                    String::from_utf8_lossy(needle),
                    artifact.display()
                );
            }
        }
    }
}
