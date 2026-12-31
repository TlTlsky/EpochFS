//! Previewing and running `epochfs merge` from the workbench.
//!
//! Merges run in the background, because a test can take longer than a browser waits for an answer.
//! The page starts one and then asks for its state. There is one merge at a time.
//!
//! The merge itself is the one of the command line. What is added here is that a merge is only
//! executed with the token of its preview, which the merge code compares with the plan it is about
//! to commit.
//!
//! The test command is set when the workbench is started and never comes from a request. Every local
//! user can connect to the port and gets the CSRF token with the page, so a request that could name
//! a command would let them run programs as the user who started the workbench.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use epochfs_core::merge::plan::MergeRequest;
use epochfs_core::merge::run::{MergeReport, RunOptions};
use epochfs_core::merge::tree::{Choice, MergeOptions, Resolution};
use epochfs_core::merge::trial::{OutputText, TestOutput, TestSpec};
use epochfs_core::model::{ActorId, BranchId, RelPath, SessionId, ToolContext};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{ApiError, UiAppState};
use crate::cmd_merge::merge_branches;
use crate::cmd_workspace::{ResolvedWorkspace, validate_ws_name};

type ApiResult<T> = std::result::Result<T, ApiError>;

/// What the workbench knows about merges.
pub(super) struct Merges {
    /// Test to run before a merge is committed, from the command line of the workbench.
    test: Option<TestSpec>,
    /// The latest merge.
    job: Mutex<Option<Job>>,
}

impl Merges {
    pub(super) fn new(test_command: Option<String>, test_timeout_secs: u64) -> Self {
        Self {
            test: test_command.map(|command| TestSpec {
                command,
                timeout: Duration::from_secs(test_timeout_secs),
                copy_paths: Vec::new(),
                output: None,
            }),
            job: Mutex::new(None),
        }
    }

    /// The configured test. Every merge gets its own output, so that a page cannot take that of an
    /// earlier merge for the latest one.
    fn test(&self) -> Option<TestSpec> {
        self.test.clone().map(|test| TestSpec {
            output: Some(TestOutput::default()),
            ..test
        })
    }

    /// Number and state of the latest merge, for the poll of the page.
    pub(super) fn summary(&self) -> Value {
        self.job().as_ref().map_or(
            Value::Null,
            |job| json!({ "id": job.id, "action": job.action, "state": job.state.name() }),
        )
    }

    fn job(&self) -> MutexGuard<'_, Option<Job>> {
        self.job.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Preview,
    Execute,
}

#[derive(Debug, Clone, Serialize)]
struct Job {
    id: u64,
    action: Action,
    source: BranchId,
    target: BranchId,
    #[serde(flatten)]
    state: JobState,
    /// What the test has printed so far.
    #[serde(serialize_with = "read_output")]
    test_output: Option<TestOutput>,
}

fn read_output<S: serde::Serializer>(
    output: &Option<TestOutput>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let text: Option<OutputText> = output.as_ref().and_then(TestOutput::read);
    text.serialize(serializer)
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum JobState {
    Running,
    Done { report: Box<MergeReport> },
    Failed { error: String },
}

impl JobState {
    const fn name(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Done { .. } => "done",
            Self::Failed { .. } => "failed",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MergeBody {
    source: String,
    target: String,
    #[serde(default)]
    union: Vec<RelPath>,
    #[serde(default)]
    resolve: Vec<ResolveBody>,
    #[serde(default)]
    allow_reintroduce: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolveBody {
    path: RelPath,
    choice: ChoiceBody,
    /// Token of the conflict that was on the screen.
    token: String,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ChoiceBody {
    Source,
    Target,
    Base,
}

/// `deny_unknown_fields` does not work with `flatten`, and an unknown field, such as a test
/// command, must not be ignored silently.
fn take<T: serde::de::DeserializeOwned>(body: &mut Value, field: &str) -> ApiResult<Option<T>> {
    match body.as_object_mut().and_then(|body| body.remove(field)) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .map_err(|e| ApiError::bad_request(format!("字段 '{field}' 无效：{e}"))),
    }
}

/// `GET /api/merge`: the latest merge and the test that is configured.
pub(super) fn api_merge_get(app: &UiAppState) -> ApiResult<Value> {
    Ok(json!({
        "test_command": app.merges.test.as_ref().map(|test| &test.command),
        "job": *app.merges.job(),
    }))
}

/// `POST /api/merge/preview`: never changes the target.
pub(super) fn api_merge_preview_post(app: &Arc<UiAppState>, raw_body: &[u8]) -> ApiResult<Value> {
    let mut body = super::parse_json_body(raw_body)?;
    let run_test = take(&mut body, "run_test")?.unwrap_or(false);
    let mut options = run_options(body)?;
    options.dry_run = true;
    options.conflict_texts = true;
    if run_test {
        let test = app.merges.test().ok_or_else(|| {
            ApiError::bad_request("没有配置合并测试；请用 epochfs ui --merge-test \"<命令>\" 启动")
        })?;
        options.test = Some(test);
    }
    start(app, Action::Preview, options)
}

/// `POST /api/merge/execute`: commits the merge whose preview had `plan_token`, or nothing. A
/// configured test always runs.
pub(super) fn api_merge_execute_post(app: &Arc<UiAppState>, raw_body: &[u8]) -> ApiResult<Value> {
    let mut body = super::parse_json_body(raw_body)?;
    let token: String = take(&mut body, "plan_token")?.ok_or_else(|| {
        ApiError::bad_request("缺少字段 'plan_token'：只能执行预览过的合并，请先预览")
    })?;
    let mut options = run_options(body)?;
    options.expected_plan = Some(token);
    options.test = app.merges.test();
    start(app, Action::Execute, options)
}

fn run_options(body: Value) -> ApiResult<RunOptions> {
    let body: MergeBody = serde_json::from_value(body)
        .map_err(|e| ApiError::bad_request(format!("无效的合并请求：{e}")))?;
    for branch in [&body.source, &body.target] {
        validate_ws_name(branch).map_err(|e| ApiError::bad_request(e.to_string()))?;
    }
    let mut resolutions = BTreeMap::new();
    for ResolveBody {
        path,
        choice,
        token,
    } in body.resolve
    {
        let choice = match choice {
            ChoiceBody::Source => Choice::Source,
            ChoiceBody::Target => Choice::Target,
            ChoiceBody::Base => Choice::Base,
        };
        let token = Some(token);
        if resolutions
            .insert(path.clone(), Resolution { choice, token })
            .is_some()
        {
            return Err(ApiError::bad_request(format!("'{path}' 有两个裁决")));
        }
    }
    Ok(RunOptions {
        request: MergeRequest {
            source: BranchId::new(&body.source),
            target: BranchId::new(&body.target),
            options: MergeOptions {
                union_paths: body.union.into_iter().collect(),
                resolutions,
                bypass_enabled: true,
            },
            allow_reintroduce: body.allow_reintroduce,
        },
        test: None,
        require_test: false,
        dry_run: false,
        write_conflicts: None,
        conflict_texts: false,
        expected_plan: None,
        actor_id: ActorId::new("system:epochfs"),
        session_id: SessionId::new("ui"),
        tool: ToolContext {
            tool_name: "epochfs-ui".into(),
            pid: std::process::id(),
            ppid: 0,
            exe_basename: "epochfs".into(),
        },
    })
}

fn start(app: &Arc<UiAppState>, action: Action, options: RunOptions) -> ApiResult<Value> {
    let mut latest = app.merges.job();
    if let Some(Job {
        state: JobState::Running,
        ..
    }) = &*latest
    {
        return Err(ApiError {
            status: 409,
            message: "另一次合并或预览正在进行，请等它结束".into(),
            code: Some("MERGE_BUSY"),
        });
    }
    let job = Job {
        id: latest.as_ref().map_or(1, |job| job.id + 1),
        action,
        source: options.request.source.clone(),
        target: options.request.target.clone(),
        state: JobState::Running,
        test_output: options.test.as_ref().and_then(|test| test.output.clone()),
    };
    let app_of_job = Arc::clone(app);
    thread::Builder::new()
        .name("epochfs-ui-merge".into())
        .spawn(move || {
            let app = app_of_job;
            // A job that never ends would keep every later merge from starting.
            let state = std::panic::catch_unwind(AssertUnwindSafe(|| run(&app, &options)))
                .unwrap_or_else(|_| JobState::Failed {
                    error: "合并过程异常中止，请重新预览以确认目标分支的状态".into(),
                });
            if let Some(job) = &mut *app.merges.job() {
                job.state = state;
            }
        })
        .map_err(|e| ApiError::from_anyhow(e.into()))?;
    let started = json!({ "ok": true, "job": job });
    *latest = Some(job);
    Ok(started)
}

fn run(app: &UiAppState, options: &RunOptions) -> JobState {
    let ws = ResolvedWorkspace {
        state_dir: app.state_dir.clone(),
        meta: app.meta.clone(),
        mount: None,
    };
    match merge_branches(&ws, options) {
        Ok(report) => JobState::Done {
            report: Box::new(report),
        },
        Err(err) => JobState::Failed {
            error: format!("{err:#}"),
        },
    }
}
