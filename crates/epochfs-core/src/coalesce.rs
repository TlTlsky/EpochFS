//! Per-handle staging isolation, 200ms burst write coalescing, and `.epochfsignore` bypass rules.

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::fsutil;
use crate::model::{
    ActorId, BranchId, ConcurrencyEventMeta, ConflictStatus, EpochError, EventMeta, EvidenceSource,
    FileState, InodeId, OpKind, RelPath, Result, SessionId, ToolContext, TrustLevel,
    WorkspaceEvent,
};
use crate::platform::AttributedIdentity;
use crate::security_gc::policy::{
    IgnoreLine, default_sensitive_rules, glob_match_segment, match_segments, normalize_rule,
    parse_ignore_line, sensitive_rule_matches,
};
use crate::staging::DeferredCasBlob;

const MAX_WINDOW_MULTIPLIER: u32 = 5;
const MAX_OPEN_CREATE_HOLD: Duration = Duration::from_secs(5);

const INTERNAL_SIDECAR_RULES: &[&str] = &["*.epochfs-conflict.*", ".epochfs-conflict.*"];

/// Routing decision for a workspace-relative path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathRoute {
    /// Normal versioned path tracked in CAS, WAL, and `tree_entries`.
    Tracked,
    /// Protected `.git` metadata passthrough domain.
    GitProtected,
    /// Rule-based bypass path (e.g. `**/target/**`, `*.o`) aggregated into `BypassWrite` events.
    Bypassed {
        matched_rule: String,
        group_prefix: RelPath,
    },
}

#[derive(Debug, Clone)]
enum CompiledRule {
    AnyDepthDir { raw: String, seg: String },
    Extension { raw: String, dot_ext: String },
    Generic { raw: String },
}

impl CompiledRule {
    fn compile(rule: &str) -> Self {
        let pat = normalize_rule(rule);
        if let Some(seg) = pat.strip_prefix("**/").and_then(|s| s.strip_suffix("/**"))
            && !seg.is_empty()
            && !seg.contains('/')
            && !seg.contains('*')
            && !seg.contains('?')
        {
            return Self::AnyDepthDir {
                raw: rule.to_owned(),
                seg: seg.to_owned(),
            };
        }
        if let Some(ext) = pat.strip_prefix("*.")
            && !ext.contains('/')
            && !ext.contains('*')
            && !ext.contains('?')
        {
            return Self::Extension {
                raw: rule.to_owned(),
                dot_ext: format!(".{ext}"),
            };
        }
        Self::Generic {
            raw: rule.to_owned(),
        }
    }

    fn match_route(&self, rel_path: &str) -> Option<PathRoute> {
        match self {
            Self::AnyDepthDir { raw, seg } => {
                let prefix = find_first_matching_segment_prefix(rel_path, seg)?;
                let group_prefix = RelPath::new(prefix).unwrap_or_else(|_| RelPath::root());
                Some(PathRoute::Bypassed {
                    matched_rule: raw.clone(),
                    group_prefix,
                })
            }
            Self::Extension { raw, dot_ext } => {
                if rel_path
                    .split('/')
                    .any(|seg| seg.ends_with(dot_ext.as_str()))
                {
                    let first_seg = rel_path.split('/').next().unwrap_or(rel_path);
                    let group_prefix = RelPath::new(first_seg).unwrap_or_else(|_| RelPath::root());
                    Some(PathRoute::Bypassed {
                        matched_rule: raw.clone(),
                        group_prefix,
                    })
                } else {
                    None
                }
            }
            Self::Generic { raw } => {
                if rule_matches(raw, rel_path) {
                    let group_prefix = bypass_group_prefix(raw, rel_path);
                    Some(PathRoute::Bypassed {
                        matched_rule: raw.clone(),
                        group_prefix,
                    })
                } else {
                    None
                }
            }
        }
    }
}

/// Evaluates whether a path is tracked, `.git`-protected, sensitive-excluded, or bypassed by default/`.epochfsignore` rules.
#[derive(Debug, Clone)]
pub struct PathRouter {
    rules: Vec<String>,
    compiled_rules: Vec<CompiledRule>,
    sensitive_rules: Vec<String>,
    bypass_enabled: bool,
}

impl PathRouter {
    /// Built-in bypass rules applied before workspace `.epochfsignore` overrides.
    pub const DEFAULT_BYPASS_RULES: &'static [&'static str] = &[
        "**/target/**",
        "**/node_modules/**",
        "**/__pycache__/**",
        "**/.pytest_cache/**",
        "*.o",
        "*.d",
        "*.epochfs-conflict.*",
        ".epochfs-conflict.*",
    ];

    /// Loads default bypass rules, default sensitive rules, plus `<lower_dir>/.epochfsignore` (if present).
    pub fn load(lower_dir: &Path) -> Result<Self> {
        Self::load_with_bypass(lower_dir, true)
    }

    /// Loads routing policy with explicit rule-based `bypass_enabled` control.
    ///
    /// When `bypass_enabled == false`, build/cache defaults and non-`secret:` `.epochfsignore`
    /// rules are disabled while `.git` protection, sensitive-path exclusions (`secret:`),
    /// and internal conflict sidecar exclusions remain active.
    pub fn load_with_bypass(lower_dir: &Path, bypass_enabled: bool) -> Result<Self> {
        let mut router = Self {
            rules: Vec::new(),
            compiled_rules: Vec::new(),
            sensitive_rules: Vec::new(),
            bypass_enabled,
        };
        router.reload(lower_dir)?;
        Ok(router)
    }

    /// Updates `bypass_enabled` and reloads `<lower_dir>/.epochfsignore`.
    pub fn set_bypass_enabled(&mut self, lower_dir: &Path, bypass_enabled: bool) -> Result<()> {
        self.bypass_enabled = bypass_enabled;
        self.reload(lower_dir)
    }

    /// Returns `true` when rule-based bypass rules (build/cache defaults and non-`secret:` ignores) are enabled.
    #[must_use]
    pub const fn bypass_enabled(&self) -> bool {
        self.bypass_enabled
    }

    /// Builds a [`PathRouter`] directly from optional `.epochfsignore` text content (e.g. from a target snapshot).
    #[must_use]
    pub fn load_from_ignore_text(ignore_text: Option<&str>, bypass_enabled: bool) -> Self {
        let mut router = Self {
            rules: Vec::new(),
            compiled_rules: Vec::new(),
            sensitive_rules: Vec::new(),
            bypass_enabled,
        };
        router.apply_ignore_text(ignore_text);
        router
    }

    fn apply_ignore_text(&mut self, ignore_text: Option<&str>) {
        let mut rules = if self.bypass_enabled {
            default_rules()
        } else {
            internal_sidecar_rules()
        };
        let mut sensitive_rules = default_sensitive_rules();
        if let Some(raw) = ignore_text {
            for line in raw.lines() {
                match parse_ignore_line(line) {
                    Some(IgnoreLine::Sensitive(pat))
                        if !sensitive_rules.iter().any(|existing| existing == pat) =>
                    {
                        sensitive_rules.push(pat.to_owned());
                    }
                    Some(IgnoreLine::Bypass(pat))
                        if self.bypass_enabled && !rules.iter().any(|existing| existing == pat) =>
                    {
                        rules.push(pat.to_owned());
                    }
                    _ => {}
                }
            }
        }
        self.compiled_rules = rules.iter().map(|r| CompiledRule::compile(r)).collect();
        self.rules = rules;
        self.sensitive_rules = sensitive_rules;
    }

    /// Reloads default bypass rules, default sensitive rules, and `<lower_dir>/.epochfsignore`,
    /// preserving `self.bypass_enabled`.
    pub fn reload(&mut self, lower_dir: &Path) -> Result<()> {
        let ignore_path = lower_dir.join(".epochfsignore");
        let raw_opt = match fs::symlink_metadata(&ignore_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(EpochError::Storage(format!(
                        ".epochfsignore must be a regular non-symlink file: {}",
                        ignore_path.display()
                    )));
                }
                let mut opts = OpenOptions::new();
                opts.read(true);
                fsutil::open_nofollow(&mut opts);
                let mut file = opts.open(&ignore_path)?;
                let mut raw = String::new();
                file.read_to_string(&mut raw)?;
                Some(raw)
            }
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(EpochError::Io(err)),
        };
        self.apply_ignore_text(raw_opt.as_deref());
        Ok(())
    }

    /// Classifies `rel` into [`PathRoute::Tracked`], [`PathRoute::GitProtected`], or [`PathRoute::Bypassed`].
    #[must_use]
    pub fn route(&self, rel: &RelPath) -> PathRoute {
        if rel.is_root() {
            return PathRoute::Tracked;
        }
        let s = rel.as_str();
        if s == ".git" || s.starts_with(".git/") {
            return PathRoute::GitProtected;
        }
        // `.epochfsignore` itself is always tracked so ignore-rule edits stay versioned.
        if s == ".epochfsignore" {
            return PathRoute::Tracked;
        }
        for rule in &self.sensitive_rules {
            if sensitive_rule_matches(rule, s) {
                return PathRoute::Bypassed {
                    matched_rule: format!("secret:{rule}"),
                    group_prefix: rel.clone(),
                };
            }
        }
        for compiled in &self.compiled_rules {
            if let Some(route) = compiled.match_route(s) {
                return route;
            }
        }
        PathRoute::Tracked
    }

    /// Returns the ordered list of active bypass rules.
    #[must_use]
    pub fn rules(&self) -> &[String] {
        &self.rules
    }

    /// Returns the ordered list of active sensitive-path exclusion rules.
    #[must_use]
    pub fn sensitive_rules(&self) -> &[String] {
        &self.sensitive_rules
    }
}

fn default_rules() -> Vec<String> {
    PathRouter::DEFAULT_BYPASS_RULES
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

fn internal_sidecar_rules() -> Vec<String> {
    INTERNAL_SIDECAR_RULES
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

fn find_first_matching_segment_prefix<'a>(rel_path: &'a str, target_seg: &str) -> Option<&'a str> {
    let mut start = 0usize;
    for (end, _) in rel_path.match_indices('/') {
        if &rel_path[start..end] == target_seg {
            return Some(&rel_path[..end]);
        }
        start = end + 1;
    }
    if &rel_path[start..] == target_seg {
        return Some(rel_path);
    }
    None
}

fn bypass_group_prefix(rule: &str, rel_path: &str) -> RelPath {
    let pat = normalize_rule(rule);
    if let Some(inner) = pat.strip_prefix("**/").and_then(|s| s.strip_suffix("/**")) {
        let inner_segs: Vec<&str> = inner.split('/').filter(|s| !s.is_empty()).collect();
        if !inner_segs.is_empty() {
            let path_segs: Vec<&str> = rel_path.split('/').collect();
            for start in 0..path_segs.len() {
                for end in (start + 1)..=path_segs.len() {
                    if match_segments(&inner_segs, &path_segs[start..end]) {
                        let prefix = path_segs[..end].join("/");
                        if let Ok(rel) = RelPath::new(&prefix) {
                            return rel;
                        }
                    }
                }
            }
        }
    }
    let first_seg = rel_path.split('/').next().unwrap_or(rel_path);
    RelPath::new(first_seg).unwrap_or_else(|_| RelPath::root())
}

fn rule_matches(rule: &str, rel_path: &str) -> bool {
    let pat = normalize_rule(rule);
    if pat.is_empty() {
        return false;
    }

    if let Some(prefix) = pat.strip_suffix("/**") {
        if prefix.is_empty() {
            return true;
        }
        let mut pat_segs: Vec<&str> = prefix.split('/').filter(|s| !s.is_empty()).collect();
        pat_segs.push("**");
        let path_segs: Vec<&str> = rel_path.split('/').collect();
        return match_segments(&pat_segs, &path_segs);
    }

    if pat.ends_with('/') {
        let prefix = pat.trim_end_matches('/');
        if prefix.is_empty() {
            return false;
        }
        let mut pat_segs: Vec<&str> = prefix.split('/').filter(|s| !s.is_empty()).collect();
        pat_segs.push("**");
        let path_segs: Vec<&str> = rel_path.split('/').collect();
        return match_segments(&pat_segs, &path_segs);
    }

    if !pat.contains('/') {
        if pat.contains('*') || pat.contains('?') {
            return rel_path.split('/').any(|seg| glob_match_segment(pat, seg));
        }
        return rel_path == pat;
    }

    let pat_segs: Vec<&str> = pat.split('/').filter(|s| !s.is_empty()).collect();
    let path_segs: Vec<&str> = rel_path.split('/').collect();
    match_segments(&pat_segs, &path_segs)
}

/// Uncommitted workspace event candidate submitted to [`WriteCoalescer`].
#[derive(Debug, Clone)]
pub struct DraftEvent {
    pub timestamp_ns: i64,
    pub actor_id: ActorId,
    pub session_id: SessionId,
    pub tool: ToolContext,
    pub trust_level: TrustLevel,
    pub evidence: EvidenceSource,
    pub op: OpKind,
    pub branch_id: BranchId,
    pub rel_path: RelPath,
    pub dst_path: Option<RelPath>,
    pub inode_id: InodeId,
    pub before_state: FileState,
    pub after_state: FileState,
    pub meta: EventMeta,
}

impl DraftEvent {
    /// Builds a single-op draft (`coalesced_count = 1`, `dst_path = None`) stamped at [`fsutil::now_unix_ns`]
    /// from an [`AttributedIdentity`].
    #[must_use]
    pub fn from_identity(
        ident: &AttributedIdentity,
        op: OpKind,
        branch_id: BranchId,
        rel_path: RelPath,
        inode_id: InodeId,
        before_state: FileState,
        after_state: FileState,
    ) -> Self {
        Self {
            timestamp_ns: fsutil::now_unix_ns(),
            actor_id: ident.actor_id.clone(),
            session_id: ident.session_id.clone(),
            tool: ident.tool.clone(),
            trust_level: ident.trust_level,
            evidence: ident.evidence,
            op,
            branch_id,
            rel_path,
            dst_path: None,
            inode_id,
            before_state,
            after_state,
            meta: EventMeta {
                coalesced_count: 1,
                ..EventMeta::default()
            },
        }
    }

    /// Overrides `timestamp_ns` on this draft.
    #[must_use]
    pub const fn with_timestamp_ns(mut self, timestamp_ns: i64) -> Self {
        self.timestamp_ns = timestamp_ns;
        self
    }

    /// Sets `dst_path` on this draft (e.g. for [`OpKind::Rename`]).
    #[must_use]
    pub fn with_dst_path(mut self, dst_path: RelPath) -> Self {
        self.dst_path = Some(dst_path);
        self
    }

    /// Replaces `meta` on this draft.
    #[must_use]
    pub fn with_meta(mut self, meta: EventMeta) -> Self {
        self.meta = meta;
        self
    }

    /// Converts this draft into a [`WorkspaceEvent`] with `seq = 0` and `tx_id = 0` for [`crate::wal_meta::Journal::commit`].
    #[must_use]
    pub fn into_workspace_event(self) -> WorkspaceEvent {
        WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns: self.timestamp_ns,
            actor_id: self.actor_id,
            session_id: self.session_id,
            tool: self.tool,
            trust_level: self.trust_level,
            evidence: self.evidence,
            op: self.op,
            branch_id: self.branch_id,
            rel_path: self.rel_path,
            dst_path: self.dst_path,
            inode_id: self.inode_id,
            before_state: self.before_state,
            after_state: self.after_state,
            meta: self.meta,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EntryKind {
    Write,
    Unlink,
    Bypass,
}

/// Finalized event popped from [`WriteCoalescer`] alongside any unsolidified [`DeferredCasBlob`].
#[derive(Debug, Clone)]
pub struct CoalescedCommit {
    pub event: WorkspaceEvent,
    pub deferred_cas: Option<DeferredCasBlob>,
}

#[derive(Debug, Clone)]
struct BufferedEntry {
    kind: EntryKind,
    first_seen: Instant,
    deadline: Instant,
    event: WorkspaceEvent,
    deferred_cas: Option<DeferredCasBlob>,
}

/// FIFO-ordered post-close burst write coalescer with per-key deadlines and max-age cap.
#[derive(Debug)]
pub struct WriteCoalescer {
    window: Duration,
    entries: Vec<BufferedEntry>,
    open_creates: Vec<(BranchId, RelPath, usize, Instant)>,
}

impl WriteCoalescer {
    /// Creates a new coalescer with the given post-close coalescing `window`.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            entries: Vec::new(),
            open_creates: Vec::new(),
        }
    }

    /// Marks `(branch_id, rel_path)` as having an open unsealed `O_CREAT` handle so background
    /// timer expiry does not split `OpKind::Create(0B)` from its first handle-close write.
    pub fn pin_open_create(&mut self, branch_id: BranchId, rel_path: RelPath, now: Instant) {
        if let Some((_, _, count, pinned_at)) = self
            .open_creates
            .iter_mut()
            .find(|(b, p, _, _)| *b == branch_id && *p == rel_path)
        {
            if *count == 0 {
                *pinned_at = now;
            }
            *count = count.saturating_add(1);
        } else {
            self.open_creates.push((branch_id, rel_path, 1, now));
        }
    }

    /// Decrements the open-create pin count for `(branch_id, rel_path)`, returning `true` when the
    /// last open `O_CREAT` handle on that path has sealed or closed.
    pub fn unpin_open_create(&mut self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        let Some(pos) = self
            .open_creates
            .iter()
            .position(|(b, p, _, _)| b == branch_id && p == rel_path)
        else {
            return false;
        };
        if self.open_creates[pos].2 <= 1 {
            self.open_creates.swap_remove(pos);
            true
        } else {
            self.open_creates[pos].2 -= 1;
            false
        }
    }

    fn open_create_hold_until(&self, entry: &BufferedEntry) -> Option<Instant> {
        if self.open_creates.is_empty()
            || entry.kind != EntryKind::Write
            || entry.event.op != OpKind::Create
        {
            return None;
        }
        // The pin can belong to a file that was renamed away from this path. If the file here is
        // deleted again already, holding back its `Create` would commit it after its `Unlink`.
        if self.entries.iter().any(|e| {
            e.kind == EntryKind::Unlink
                && e.event.branch_id == entry.event.branch_id
                && e.event.rel_path == entry.event.rel_path
        }) {
            return None;
        }
        self.open_creates
            .iter()
            .find(|(b, p, count, _)| {
                *count > 0 && *b == entry.event.branch_id && *p == entry.event.rel_path
            })
            .map(|(_, _, _, pinned_at)| *pinned_at + MAX_OPEN_CREATE_HOLD)
    }

    fn effective_deadline(&self, entry: &BufferedEntry) -> Instant {
        self.open_create_hold_until(entry)
            .map_or(entry.deadline, |hold| entry.deadline.max(hold))
    }

    /// Returns the configured coalescing window duration.
    #[must_use]
    pub const fn window(&self) -> Duration {
        self.window
    }

    /// Submits a tracked write event, folding in-place when same `(actor, session)` is within window.
    ///
    /// Returns any displaced or immediate events that should be committed before buffering `draft`.
    pub fn submit_write(&mut self, draft: DraftEvent, now: Instant) -> Vec<WorkspaceEvent> {
        self.submit_write_deferred(draft, None, false, now)
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Submits the first handle-seal write after `Create`, absorbing the initial unit when folding into buffered `Create`.
    ///
    /// Returns any displaced or immediate events that should be committed before buffering `draft`.
    pub fn submit_write_after_create(
        &mut self,
        draft: DraftEvent,
        now: Instant,
    ) -> Vec<WorkspaceEvent> {
        self.submit_write_deferred(draft, None, true, now)
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Submits a tracked write event carrying an optional [`DeferredCasBlob`] snapshot.
    ///
    /// When folded into a prior buffered entry of the same `(actor, session)` within window, any
    /// superseded prior `.pending` snapshot is discarded immediately without writing to `cas/`.
    pub fn submit_write_deferred(
        &mut self,
        mut draft: DraftEvent,
        deferred_cas: Option<DeferredCasBlob>,
        absorb_create_unit: bool,
        now: Instant,
    ) -> Vec<CoalescedCommit> {
        draft.meta.coalesced_count = draft.meta.coalesced_count.max(1);
        if self.window.is_zero() {
            return vec![CoalescedCommit {
                event: draft.into_workspace_event(),
                deferred_cas,
            }];
        }

        // Never fold across a buffered Unlink on the same path: flush the prior incarnation first.
        let has_prior_unlink = self.entries.iter().any(|e| {
            e.kind == EntryKind::Unlink
                && e.event.branch_id == draft.branch_id
                && e.event.rel_path == draft.rel_path
        });
        if has_prior_unlink {
            let branch_id = draft.branch_id.clone();
            let rel_path = draft.rel_path.clone();
            let prior = self.flush_exact_path_commits(&branch_id, &rel_path);
            self.push_entry(
                EntryKind::Write,
                now,
                draft.into_workspace_event(),
                deferred_cas,
            );
            return prior;
        }

        if let Some(idx) = self.entries.iter().position(|e| {
            e.kind == EntryKind::Write
                && e.event.branch_id == draft.branch_id
                && e.event.rel_path == draft.rel_path
        }) {
            let is_pinned_create = self
                .open_create_hold_until(&self.entries[idx])
                .is_some_and(|hold| now < hold);
            let can_fold = {
                let entry = &self.entries[idx];
                entry.event.actor_id == draft.actor_id
                    && entry.event.session_id == draft.session_id
                    && entry.event.meta.conflict_status == ConflictStatus::None
                    && draft.meta.conflict_status == ConflictStatus::None
                    && (now < entry.deadline || is_pinned_create)
            };
            if can_fold {
                let entry = &mut self.entries[idx];
                let reset_post_close_window =
                    absorb_create_unit && entry.event.op == OpKind::Create;
                let added_count = if reset_post_close_window {
                    draft.meta.coalesced_count.saturating_sub(1)
                } else {
                    draft.meta.coalesced_count
                };
                if entry.event.op != OpKind::Create {
                    entry.event.op = draft.op;
                }
                entry.event.after_state = draft.after_state;
                entry.event.timestamp_ns = draft.timestamp_ns;
                entry.event.tool = draft.tool;
                entry.event.trust_level = draft.trust_level;
                entry.event.evidence = draft.evidence;
                entry.event.inode_id = draft.inode_id;
                entry.event.dst_path = draft.dst_path;
                entry.event.meta.coalesced_count =
                    entry.event.meta.coalesced_count.saturating_add(added_count);
                if draft.meta.conflict_status != ConflictStatus::None {
                    entry.event.meta.conflict_status = draft.meta.conflict_status;
                }
                if draft.meta.audit_reason.is_some() {
                    entry.event.meta.audit_reason = draft.meta.audit_reason;
                }
                if entry.event.meta.git_head_before.is_none() {
                    entry.event.meta.git_head_before = draft.meta.git_head_before;
                }
                if draft.meta.git_head_after.is_some() {
                    entry.event.meta.git_head_after = draft.meta.git_head_after;
                }
                if let Some(new_conc) = draft.meta.concurrency {
                    merge_concurrency_meta(&mut entry.event.meta.concurrency, new_conc);
                }
                if let Some(superseded) = std::mem::replace(&mut entry.deferred_cas, deferred_cas) {
                    superseded.discard_pending();
                }
                if reset_post_close_window {
                    entry.first_seen = now;
                }
                entry.deadline = capped_deadline(now, entry.first_seen, self.window);
                return Vec::new();
            }

            let old = self.entries.remove(idx);
            self.push_entry(
                EntryKind::Write,
                now,
                draft.into_workspace_event(),
                deferred_cas,
            );
            return vec![CoalescedCommit {
                event: old.event,
                deferred_cas: old.deferred_cas,
            }];
        }

        self.push_entry(
            EntryKind::Write,
            now,
            draft.into_workspace_event(),
            deferred_cas,
        );
        Vec::new()
    }

    /// Buffers an [`OpKind::Unlink`] behind an uncommitted [`OpKind::Create`] of the same
    /// `(branch_id, rel_path, actor_id, session_id)` within the coalesce window (`window > 0`),
    /// returning `None` if buffered or `Some(draft)` when the file was already committed (or has
    /// a different session) and must be flushed & committed synchronously.
    pub fn try_buffer_ephemeral_unlink(
        &mut self,
        draft: DraftEvent,
        now: Instant,
    ) -> Option<DraftEvent> {
        if self.window.is_zero() {
            return Some(draft);
        }
        let can_buffer = self.entries.iter().any(|e| {
            e.kind == EntryKind::Write
                && e.event.op == OpKind::Create
                && e.event.branch_id == draft.branch_id
                && e.event.rel_path == draft.rel_path
                && e.event.actor_id == draft.actor_id
                && e.event.session_id == draft.session_id
        }) && !self.entries.iter().any(|e| {
            e.kind == EntryKind::Unlink
                && e.event.branch_id == draft.branch_id
                && e.event.rel_path == draft.rel_path
        });
        if !can_buffer {
            return Some(draft);
        }
        let mut ev = draft.into_workspace_event();
        ev.meta.coalesced_count = ev.meta.coalesced_count.max(1);
        let mut dl = now + self.window;
        for entry in &mut self.entries {
            if entry.kind == EntryKind::Write
                && entry.event.branch_id == ev.branch_id
                && entry.event.rel_path == ev.rel_path
            {
                dl = dl.min(entry.deadline);
                entry.deadline = dl;
            }
        }
        self.entries.push(BufferedEntry {
            kind: EntryKind::Unlink,
            first_seen: now,
            deadline: dl,
            event: ev,
            deferred_cas: None,
        });
        None
    }

    /// Aggregates a bypassed write under `(branch_id, group_prefix, actor_id, session_id)`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_bypass_write(
        &mut self,
        branch_id: BranchId,
        group_prefix: RelPath,
        actor_id: ActorId,
        session_id: SessionId,
        tool: ToolContext,
        trust_level: TrustLevel,
        evidence: EvidenceSource,
        timestamp_ns: i64,
        matched_rule: &str,
        now: Instant,
    ) -> Vec<WorkspaceEvent> {
        let ev = WorkspaceEvent {
            seq: 0,
            tx_id: 0,
            timestamp_ns,
            actor_id,
            session_id,
            tool,
            trust_level,
            evidence,
            op: OpKind::BypassWrite,
            branch_id,
            rel_path: group_prefix,
            dst_path: None,
            inode_id: InodeId(0),
            before_state: FileState::default(),
            after_state: FileState::default(),
            meta: EventMeta {
                coalesced_count: 1,
                audit_reason: Some(format!("bypass:{matched_rule}")),
                ..EventMeta::default()
            },
        };

        if self.window.is_zero() {
            return vec![ev];
        }

        if let Some(idx) = self.entries.iter().position(|e| {
            e.kind == EntryKind::Bypass
                && e.event.branch_id == ev.branch_id
                && e.event.rel_path == ev.rel_path
                && e.event.actor_id == ev.actor_id
                && e.event.session_id == ev.session_id
        }) {
            if now < self.entries[idx].deadline {
                let entry = &mut self.entries[idx];
                entry.event.timestamp_ns = ev.timestamp_ns;
                entry.event.tool = ev.tool;
                entry.event.trust_level = ev.trust_level;
                entry.event.evidence = ev.evidence;
                entry.event.meta.coalesced_count =
                    entry.event.meta.coalesced_count.saturating_add(1);
                entry.event.meta.audit_reason = ev.meta.audit_reason;
                entry.deadline = capped_deadline(now, entry.first_seen, self.window);
                return Vec::new();
            }
            let old = self.entries.remove(idx);
            self.push_entry(EntryKind::Bypass, now, ev, None);
            return vec![old.event];
        }

        self.push_entry(EntryKind::Bypass, now, ev, None);
        Vec::new()
    }

    /// Flushes a buffered write on `(branch_id, rel_path)` when accessed by another actor or session.
    pub fn on_external_access(
        &mut self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        actor_id: &ActorId,
        session_id: &SessionId,
    ) -> Vec<WorkspaceEvent> {
        self.on_external_access_commits(branch_id, rel_path, actor_id, session_id)
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Flushes buffered tracked mutations (including any deferred CAS snapshot) on
    /// `(branch_id, rel_path)` when accessed by another actor or session.
    pub fn on_external_access_commits(
        &mut self,
        branch_id: &BranchId,
        rel_path: &RelPath,
        actor_id: &ActorId,
        session_id: &SessionId,
    ) -> Vec<CoalescedCommit> {
        let cross_actor = self.entries.iter().any(|e| {
            matches!(e.kind, EntryKind::Write | EntryKind::Unlink)
                && &e.event.branch_id == branch_id
                && &e.event.rel_path == rel_path
                && (&e.event.actor_id != actor_id || &e.event.session_id != session_id)
        });
        if cross_actor {
            return self.flush_exact_path_commits(branch_id, rel_path);
        }
        Vec::new()
    }

    /// Drains any buffered tracked write/unlink entries matching exact `(branch_id, rel_path)`.
    pub fn flush_exact_path_commits(
        &mut self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Vec<CoalescedCommit> {
        self.drain_matching_commits(|e| {
            matches!(e.kind, EntryKind::Write | EntryKind::Unlink)
                && &e.event.branch_id == branch_id
                && &e.event.rel_path == rel_path
        })
    }

    /// Drains in arrival order all buffered entries on `branch_id` matching `prefix` or `prefix/...`.
    pub fn flush_path_or_prefix(
        &mut self,
        branch_id: &BranchId,
        prefix: &RelPath,
    ) -> Vec<WorkspaceEvent> {
        self.flush_path_or_prefix_commits(branch_id, prefix)
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Drains in arrival order all buffered entries (with deferred CAS snapshots) on `branch_id`
    /// matching `prefix` or `prefix/...`.
    pub fn flush_path_or_prefix_commits(
        &mut self,
        branch_id: &BranchId,
        prefix: &RelPath,
    ) -> Vec<CoalescedCommit> {
        let sub_prefix = (!prefix.is_root()).then(|| format!("{}/", prefix.as_str()));
        self.drain_matching_commits(|e| {
            if &e.event.branch_id != branch_id {
                return false;
            }
            if prefix.is_root() || &e.event.rel_path == prefix {
                return true;
            }
            sub_prefix
                .as_deref()
                .is_some_and(|p| e.event.rel_path.as_str().starts_with(p))
        })
    }

    /// Drains in arrival order all buffered entries whose deadline has reached `now`.
    pub fn drain_expired(&mut self, now: Instant) -> Vec<WorkspaceEvent> {
        self.drain_expired_commits(now)
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Drains in arrival order all buffered entries (with deferred CAS snapshots) whose deadline has reached `now`.
    pub fn drain_expired_commits(&mut self, now: Instant) -> Vec<CoalescedCommit> {
        if self.open_creates.is_empty() {
            return self.drain_matching_commits(|e| e.deadline <= now);
        }
        let expired: Vec<bool> = self
            .entries
            .iter()
            .map(|entry| self.effective_deadline(entry) <= now)
            .collect();
        let mut drained = Vec::new();
        let mut kept = Vec::with_capacity(self.entries.len());
        for (entry, expired) in std::mem::take(&mut self.entries).into_iter().zip(expired) {
            if expired {
                drained.push(CoalescedCommit {
                    event: entry.event,
                    deferred_cas: entry.deferred_cas,
                });
            } else {
                kept.push(entry);
            }
        }
        self.entries = kept;
        drained
    }

    /// Drains all buffered entries in arrival order.
    pub fn drain_all(&mut self) -> Vec<WorkspaceEvent> {
        self.drain_all_commits()
            .into_iter()
            .map(|c| c.event)
            .collect()
    }

    /// Drains all buffered entries (with deferred CAS snapshots) in arrival order.
    pub fn drain_all_commits(&mut self) -> Vec<CoalescedCommit> {
        self.entries
            .drain(..)
            .map(|e| CoalescedCommit {
                event: e.event,
                deferred_cas: e.deferred_cas,
            })
            .collect()
    }

    /// Returns the earliest pending deadline, if any entries are buffered.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.entries
            .iter()
            .map(|e| self.effective_deadline(e))
            .min()
    }

    /// Returns `true` if a tracked write or unlink event is currently buffered for `(branch_id, rel_path)`.
    #[must_use]
    pub fn has_pending_write(&self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        self.entries.iter().any(|e| {
            matches!(e.kind, EntryKind::Write | EntryKind::Unlink)
                && e.event.branch_id == *branch_id
                && e.event.rel_path == *rel_path
        })
    }

    /// Returns `true` if an unsolidified deferred CAS snapshot is buffered for `(branch_id, rel_path)`.
    #[must_use]
    pub fn has_deferred_cas(&self, branch_id: &BranchId, rel_path: &RelPath) -> bool {
        self.entries.iter().any(|e| {
            e.kind == EntryKind::Write
                && e.event.branch_id == *branch_id
                && e.event.rel_path == *rel_path
                && e.deferred_cas.as_ref().is_some_and(|b| !b.is_solidified())
        })
    }

    /// Peeks the latest buffered `after_state` for a tracked write on `(branch_id, rel_path)`
    /// (returning `None` if the latest buffered op on that path is an `Unlink`).
    #[must_use]
    pub fn peek_pending_write_state(
        &self,
        branch_id: &BranchId,
        rel_path: &RelPath,
    ) -> Option<&FileState> {
        self.entries
            .iter()
            .rev()
            .find(|e| {
                matches!(e.kind, EntryKind::Write | EntryKind::Unlink)
                    && e.event.branch_id == *branch_id
                    && e.event.rel_path == *rel_path
            })
            .filter(|e| e.kind == EntryKind::Write)
            .map(|e| &e.event.after_state)
    }

    /// Returns the number of currently buffered entries.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.entries.len()
    }

    fn push_entry(
        &mut self,
        kind: EntryKind,
        now: Instant,
        event: WorkspaceEvent,
        deferred_cas: Option<DeferredCasBlob>,
    ) {
        self.entries.push(BufferedEntry {
            kind,
            first_seen: now,
            deadline: now + self.window,
            event,
            deferred_cas,
        });
    }

    fn drain_matching_commits<F>(&mut self, mut pred: F) -> Vec<CoalescedCommit>
    where
        F: FnMut(&BufferedEntry) -> bool,
    {
        let mut drained = Vec::new();
        let mut kept = Vec::with_capacity(self.entries.len());
        for entry in self.entries.drain(..) {
            if pred(&entry) {
                drained.push(CoalescedCommit {
                    event: entry.event,
                    deferred_cas: entry.deferred_cas,
                });
            } else {
                kept.push(entry);
            }
        }
        self.entries = kept;
        drained
    }
}

fn capped_deadline(now: Instant, first_seen: Instant, window: Duration) -> Instant {
    let max_deadline = first_seen + window.saturating_mul(MAX_WINDOW_MULTIPLIER);
    (now + window).min(max_deadline)
}

fn merge_concurrency_meta(slot: &mut Option<ConcurrencyEventMeta>, incoming: ConcurrencyEventMeta) {
    match slot {
        Some(existing) => {
            existing.concurrent_active_writer |= incoming.concurrent_active_writer;
            for w in incoming.active_writers {
                if !existing.active_writers.contains(&w) {
                    existing.active_writers.push(w);
                }
            }
            existing.path_tombstone |= incoming.path_tombstone;
            existing.orphaned_write_after_unlink |= incoming.orphaned_write_after_unlink;
            existing.reincarnated_after_unlink |= incoming.reincarnated_after_unlink;
            if existing.moved_from_path.is_none() {
                existing.moved_from_path = incoming.moved_from_path;
            }
            if incoming.moved_to_path.is_some() {
                existing.moved_to_path = incoming.moved_to_path;
            }
        }
        None => *slot = Some(incoming),
    }
}
