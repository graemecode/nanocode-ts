#[cfg(feature = "full")]
mod board;
#[cfg(not(nanocode_gates_only))]
mod branch;
mod bridge;
#[cfg(feature = "full")]
mod cells;
#[cfg(not(nanocode_gates_only))]
mod children;
mod events;
mod gates;
#[cfg(feature = "full")]
mod hand;
#[cfg(feature = "heap-count")]
mod heap;
mod logs;
#[cfg(not(nanocode_gates_only))]
mod mcp;
#[cfg(not(nanocode_gates_only))]
mod remote;
mod shard;
mod store;
mod tools;
mod transport;
#[cfg(not(nanocode_gates_only))]
mod workspace;

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

#[cfg(feature = "full")]
use nanocode::antigravity::GoogleBuilder;
#[cfg(not(nanocode_gates_only))]
use nanocode_code_mode::embedded::CodeModeHost;
#[cfg(not(nanocode_gates_only))]
use nanocode_code_mode::remote::{CodeModeExecutors, PLACEMENT_INSTRUCTIONS};
#[cfg(not(nanocode_gates_only))]
use nanocode::{
    AgentId, SubagentControl,
    durability::{BranchCursor, BranchExport, BranchPage},
};
use nanocode::{
    ClaudeClient, ClaudeHarness, ClaudeModel,
    HarnessFamily, ModelInfo, ModelSelection, ModelTransport, Nanocode, NanocodeError,
    PromptRejection, ServiceTier, Thinking, Tools,
    agent::input::UserInput,
    backend::Prompt,
    claude::ClaudeEnvironment,
    durability::{InitialSettings, SessionRecord, SessionStore},
    hedge::{HedgePolicy, Hedging},
    session_host::{
        Driven, ImportedTurn, InboxError, LogEntry, LoggedEvent, MovedQueued, Replaced, Submission,
        Submitted, TurnInbox, TurnRecord, TurnState,
    },
    tool_contract::{Tool, ToolCollection},
};
#[cfg(feature = "full")]
use nanocode::{
    CodexHarness, Model, OpenAi,
    agent::ExecutionEnvironment,
    codex::{
        CONTEXT_WINDOW_TOKENS, CyberAccessProgram as SdkCyberAccessProgram, OpenAiAuth,
        auto_compact_token_limit,
        transport::{ChatGateway, ResponsesGateway, ResponsesTransport},
    },
};
use serde::{Deserialize, Serialize};

use serde_json::{Map, Value, json, value::RawValue};

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Provider {
    #[cfg(feature = "full")]
    Antigravity,
    #[default]
    Claude,
    #[cfg(feature = "full")]
    Codex,
    #[cfg(feature = "full")]
    Pi,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GoogleRoute {
    Antigravity,
    #[default]
    ApiKey,
    Vertex,
    VertexExpress,
    Gateway,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Google {
    #[serde(default)]
    auth: GoogleRoute,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    location: Option<String>,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RefusalFallback {
    #[default]
    ReturnOnce,
    Session,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CyberAccessProgram {
    DaybreakBlue,
    DaybreakRed,
    Standard,
}

#[cfg(feature = "full")]
impl CyberAccessProgram {
    const fn into_sdk(self) -> SdkCyberAccessProgram {
        match self {
            Self::DaybreakBlue => SdkCyberAccessProgram::DaybreakBlue,
            Self::DaybreakRed => SdkCyberAccessProgram::DaybreakRed,
            Self::Standard => SdkCyberAccessProgram::Standard,
        }
    }
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexOptions {
    #[serde(default)]
    compact_instructions: bool,
    #[serde(default)]
    cyber_access_program: Option<CyberAccessProgram>,
    #[serde(default)]
    lean_tool_arguments: bool,
    #[serde(default)]
    lenient_patches: bool,
    #[serde(default)]
    max_output_tokens: Option<std::num::NonZeroU64>,
    #[serde(default)]
    min_wait_ms: Option<std::num::NonZeroU64>,
    #[serde(default)]
    single_verification: bool,
    #[serde(default)]
    verification_requested: bool,
}

impl CodexOptions {
    const fn tool_settings(self) -> nanocode::tool_contract::ToolSettings {
        nanocode::tool_contract::ToolSettings {
            lenient_patches: self.lenient_patches,
            min_wait_ms: match self.min_wait_ms {
                Some(ms) => Some(ms.get()),
                None => None,
            },
        }
    }
}

#[derive(Clone, Copy)]
struct FinishLevers {
    brief_final: bool,
    brief_finish: bool,
    finish_ambiguity: bool,
    finish_check: bool,
    finish_check_min_requests: Option<std::num::NonZeroU32>,
    finish_retries: Option<std::num::NonZeroU32>,
    fold_finish: bool,
    lean_cells: bool,
    late_finish_check: Option<Duration>,
    low_effort_rounds: bool,
    persist_finish: bool,
    omit_media_on_empty_cut: bool,
    result_effort: Option<nanocode::claude::Effort>,
    skip_finish_check: bool,
    stop_at_target: bool,
    yield_floor: Option<Duration>,
    yield_share: Option<std::num::NonZeroU8>,
    stall_nudge: Option<Duration>,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ClaudeOrchestration {
    #[default]
    CodeMode,
    Direct,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SubagentFacts {
    Resume,
    List,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CodexOrchestration {
    #[default]
    CodeMode,
    Direct,
    Jobs,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Gateway {
    Vercel,
    WorkersAi,
}

impl Provider {
    fn model(self) -> ModelSelection {
        match self {
            #[cfg(feature = "full")]
            Self::Antigravity => nanocode::antigravity::AntigravityHarness::selection(
                nanocode::antigravity::DEFAULT_MODEL,
            ),
            Self::Claude => ModelSelection::Claude(ClaudeModel::Opus55),
            #[cfg(feature = "full")]
            Self::Codex => ModelSelection::Codex(Model::Sol),
            #[cfg(feature = "full")]
            Self::Pi => nanocode::pi::PiHarness::selection(nanocode::pi::DEFAULT_MODEL),
        }
    }

    fn select(self, model: &str) -> Result<ModelSelection, String> {
        let selection = match self {
            #[cfg(feature = "full")]
            Self::Antigravity => nanocode::antigravity::AntigravityHarness::selection(model),
            Self::Claude => model.parse::<ClaudeModel>().map_or_else(
                |_| ModelSelection::new(HarnessFamily::Claude, model),
                ModelSelection::Claude,
            ),
            #[cfg(feature = "full")]
            Self::Codex => model
                .parse::<Model>()
                .map(ModelSelection::Codex)
                .map_err(|error| format!("model {model}: {error}"))?,
            #[cfg(feature = "full")]
            Self::Pi => nanocode::pi::PiHarness::selection(model),
        };
        selection
            .validate()
            .map_err(|error| format!("model {model}: {error}"))?;
        Ok(selection)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubagentModel {
    harness: Provider,
    model: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    endpoint: String,
    #[serde(default)]
    subscription: bool,
    #[serde(default)]
    gateway: Option<Gateway>,
    #[serde(default)]
    cloudflare_account_id: Option<String>,
    #[serde(default)]
    max_tokens: Option<u32>,
    #[serde(default)]
    instructions: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hedge {
    #[serde(default)]
    cap_percent: Option<u8>,
    #[serde(default)]
    floor_ms: Option<u64>,
    #[serde(default)]
    window: Option<NonZeroUsize>,
}

type Endpoints = (Option<Endpoint>, Option<Endpoint>, Option<Endpoint>, Option<Endpoint>);

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Providers {
    #[serde(default)]
    claude: Option<Endpoint>,
    #[serde(default)]
    codex: Option<Endpoint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Configuration {
    scope: String,
    session_id: String,
    runtime_id: String,
    started_ms: f64,
    #[serde(default)]
    provider: Provider,
    #[serde(default)]
    google: Option<Box<RawValue>>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    thinking: Option<String>,
    #[serde(default)]
    instructions: Option<String>,
    subscription: bool,
    endpoint: String,
    #[serde(default)]
    gateway: Option<Gateway>,
    #[serde(default)]
    cloudflare_account_id: Option<String>,
    #[serde(default)]
    max_tokens: Option<u32>,
    #[serde(default)]
    max_resident_subagents: Option<usize>,
    #[serde(default)]
    max_concurrent_subagents: Option<usize>,
    #[serde(default)]
    subagent_budgets: bool,
    #[serde(default)]
    subagent_models: Option<Box<RawValue>>,
    #[serde(default)]
    cell_interrupt_checks: Option<u64>,
    #[serde(default)]
    cell_memory_bytes: Option<usize>,
    #[serde(default)]
    cell_yield_ms: Option<u64>,
    #[serde(default)]
    claude_orchestration: ClaudeOrchestration,
    #[serde(default)]
    deadline: Option<Box<RawValue>>,
    #[serde(default)]
    escalate: Option<Box<RawValue>>,
    #[serde(default)]
    tool_result_tokens: Option<std::num::NonZeroU64>,
    #[serde(default)]
    refusal_fallback: RefusalFallback,
    #[serde(default)]
    brief_final: bool,
    #[serde(default)]
    brief_finish: bool,
    #[serde(default)]
    fold_finish: bool,
    #[serde(default)]
    lean_cells: bool,
    #[serde(default)]
    low_effort_rounds: bool,
    #[serde(default)]
    persist_finish: bool,
    #[serde(default)]
    omit_media_on_empty_cut: bool,
    #[serde(default = "enabled")]
    codesign: bool,
    #[serde(default)]
    finish_ambiguity: bool,
    #[serde(default)]
    finish_check: bool,
    #[serde(default)]
    finish_check_min_requests: Option<std::num::NonZeroU32>,
    #[serde(default)]
    finish_retries: Option<std::num::NonZeroU32>,
    #[serde(default)]
    late_finish_check_ms: Option<std::num::NonZeroU64>,
    #[serde(default)]
    result_effort: Option<nanocode::claude::Effort>,
    #[serde(default)]
    skip_finish_check: bool,
    #[serde(default)]
    stop_at_target: bool,
    #[serde(default)]
    yield_floor_ms: Option<std::num::NonZeroU64>,
    #[serde(default)]
    stall_nudge_ms: Option<std::num::NonZeroU64>,
    #[serde(default)]
    yield_share: Option<std::num::NonZeroU8>,
    #[serde(default)]
    codex_orchestration: CodexOrchestration,
    #[serde(default)]
    service_tier: Option<ServiceTier>,
    #[serde(default)]
    subagents: Option<bool>,
    #[serde(default)]
    remote_children: bool,
    #[serde(default)]
    subagent_facts: Option<Box<RawValue>>,
    #[serde(default)]
    child_lineage: Option<Box<RawValue>>,
    #[serde(default)]
    hedge: Option<Box<RawValue>>,
    #[serde(default)]
    providers: Option<Box<RawValue>>,
    #[serde(default)]
    remote: bool,
    #[serde(default)]
    executor: Option<String>,
    #[serde(default)]
    hands: bool,
    #[serde(default)]
    attached_hands: Option<Box<RawValue>>,
    #[serde(default)]
    prompt_hand: Option<String>,
    #[serde(default)]
    code_mode: Option<bool>,
    #[serde(default)]
    event_coalesce_ms: u64,
    #[serde(default)]
    live_deltas: bool,
    #[serde(default)]
    stream_tool_input: bool,
    #[serde(default)]
    log_query: bool,
    #[serde(default)]
    auto_compact_window_tokens: Option<u64>,
    #[serde(default)]
    codex_options: Option<Box<RawValue>>,
    #[serde(default)]
    environment: Option<Box<RawValue>>,
    #[serde(default)]
    tools: Vec<tools::HostTool>,
    #[serde(default)]
    web_search: Option<Box<RawValue>>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    workspace_tools: Option<Box<RawValue>>,
    #[serde(default)]
    mcp_servers: Option<Box<RawValue>>,
    #[serde(default)]
    hand_tools: Option<Box<RawValue>>,
}

#[cold]
#[inline(never)]
fn parse_raw_opt<T: serde::de::DeserializeOwned>(
    raw: Option<Box<RawValue>>,
) -> Result<Option<T>, String> {
    match raw {
        Some(raw) => serde_json::from_str::<Option<T>>(raw.get()).map_err(|error| error.to_string()),
        None => Ok(None),
    }
}

#[cold]
#[inline(never)]
fn parse_raw_or_default<T: serde::de::DeserializeOwned + Default>(
    raw: Option<Box<RawValue>>,
) -> Result<T, String> {
    match raw {
        Some(raw) => Ok(serde_json::from_str::<Option<T>>(raw.get())
            .map_err(|error| error.to_string())?
            .unwrap_or_default()),
        None => Ok(T::default()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachedHand {
    connection: String,
    hand: String,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Escalate {
    #[serde(default)]
    context_tokens: Option<std::num::NonZeroU64>,
    model: String,
    #[serde(default)]
    tool_errors: Option<std::num::NonZeroU32>,
}

impl Escalate {
    fn escalation(self) -> Result<nanocode::claude::Escalation, Opening> {
        let trigger = match (self.context_tokens, self.tool_errors) {
            (Some(context_tokens), Some(tool_errors)) => {
                nanocode::claude::EscalationTrigger::Either {
                    context_tokens,
                    tool_errors,
                }
            }
            (Some(context_tokens), None) => {
                nanocode::claude::EscalationTrigger::ContextTokens(context_tokens)
            }
            (None, Some(tool_errors)) => {
                nanocode::claude::EscalationTrigger::ToolErrors(tool_errors)
            }
            (None, None) => {
                return Err(configuration(
                    "escalate needs context_tokens or tool_errors",
                ));
            }
        };
        Ok(nanocode::claude::Escalation {
            model: self.model,
            trigger,
        })
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Deadline {
    at_ms: u64,
    limit_ms: u64,
}

#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Environment {
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    date: Option<String>,
    #[serde(default)]
    shell: Option<String>,
    #[serde(default)]
    timezone: Option<String>,
    #[serde(default)]
    project_instructions: Option<String>,
    #[serde(default)]
    git_status: Option<String>,
}

impl Environment {
    fn resolve(mut self, workspace: Option<&str>) -> Result<Self, String> {
        if let Some(timezone) = self.timezone.as_deref()
            && bridge::local_date(timezone).is_none()
        {
            return Err(format!("unknown timezone {timezone}"));
        }
        match (self.cwd.as_deref(), workspace) {
            (Some(cwd), Some(workspace)) if cwd != workspace => Err(format!(
                "environment.cwd {cwd} differs from workspace {workspace}, where the workspace tools run"
            )),
            (None, Some(workspace)) => {
                self.cwd = Some(workspace.to_owned());
                Ok(self)
            }
            _ => Ok(self),
        }
    }

    #[cfg(feature = "full")]
    fn codex(&self) -> ExecutionEnvironment {
        let timezone: Arc<str> = self.timezone.as_deref().unwrap_or("Etc/UTC").into();
        let zone = Arc::clone(&timezone);
        let mut environment = ExecutionEnvironment::dated(timezone, move || {
            bridge::local_date(&zone).unwrap_or_default()
        });
        if let Some(cwd) = &self.cwd {
            environment = environment.working_directory(cwd.as_str());
        }
        if let Some(shell) = &self.shell {
            environment = environment.shell(shell.as_str());
        }
        if let Some(text) = &self.project_instructions {
            environment = environment.project_instructions(text.as_str());
        }
        environment
    }

    fn claude(&self) -> ClaudeEnvironment {
        let mut environment = ClaudeEnvironment::new();
        if let Some(cwd) = &self.cwd {
            environment = environment.working_directory(cwd.as_str());
        }
        if let Some(date) = &self.date {
            environment = environment.date(date.as_str());
        }
        if let Some(shell) = &self.shell {
            environment = environment.shell(shell.as_str());
        }
        if let Some(text) = &self.project_instructions {
            environment = environment.project_instructions(text.as_str());
        }
        if let Some(status) = &self.git_status {
            environment = environment.git_status(status.as_str());
        }
        environment
    }
}

impl Configuration {
    fn model(&self) -> Result<ModelSelection, String> {
        let Some(model) = &self.model else {
            return Ok(self.provider.model());
        };
        self.provider.select(model)
    }

    fn subagent_models(&mut self) -> Result<Option<Vec<ModelSelection>>, String> {
        let models: Option<Vec<SubagentModel>> = parse_raw_opt(self.subagent_models.take())?;
        models
            .map(|models| {
                models
                    .iter()
                    .map(|entry| entry.harness.select(&entry.model))
                    .collect()
            })
            .transpose()
    }

    fn thinking(&self) -> Result<Option<Thinking>, String> {
        self.thinking.as_deref().map(str::parse).transpose()
    }

    fn endpoints(&mut self) -> Result<Endpoints, String> {
        let root = Endpoint {
            endpoint: std::mem::take(&mut self.endpoint),
            subscription: self.subscription,
            gateway: self.gateway,
            cloudflare_account_id: self.cloudflare_account_id.take(),
            max_tokens: self.max_tokens,
            instructions: None,
        };
        let Providers { claude, codex } = parse_raw_or_default(self.providers.take())?;
        match self.provider {
            Provider::Claude if claude.is_some() => {
                Err("providers.claude names the session's own provider, which the top-level fields configure".into())
            }
            #[cfg(feature = "full")]
            Provider::Codex if codex.is_some() => {
                Err("providers.codex names the session's own provider, which the top-level fields configure".into())
            }
            Provider::Claude => Ok((Some(root), codex, None, None)),
            #[cfg(feature = "full")]
            Provider::Codex => Ok((claude, Some(root), None, None)),
            #[cfg(feature = "full")]
            Provider::Antigravity => Ok((claude, codex, Some(root), None)),
            #[cfg(feature = "full")]
            Provider::Pi => Ok((claude, codex, None, Some(root))),
        }
    }
}

#[derive(Deserialize)]
struct Legacy {
    request_id: String,
    status: String,
    prompt: String,
    #[serde(default)]
    hand: Option<String>,
    metadata: Value,
    #[serde(default)]
    cancel_requested: bool,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    first_seq: Option<u64>,
    #[serde(default)]
    last_seq: Option<u64>,
    #[serde(default)]
    result: Option<Map<String, Value>>,
}

#[derive(Deserialize)]
struct Annotation {
    #[serde(default)]
    request_id: Option<String>,
    event: Box<RawValue>,
}

use logs::Log;

#[cfg(not(nanocode_gates_only))]
type Hand = (String, Arc<dyn CodeModeHost>);

#[derive(Clone, Copy, PartialEq)]
enum Activity {
    Idle,
    Driving,
    Compacting,
}

struct Session {
    activity: Cell<Activity>,
    #[cfg(not(nanocode_gates_only))]
    executors: CodeModeExecutors,
    #[cfg(not(nanocode_gates_only))]
    hand_tools: Arc<remote::ToolSelections>,
    #[cfg(not(nanocode_gates_only))]
    hands: RefCell<HashMap<String, Hand>>,
    inbox: TurnInbox<Log>,
    #[cfg(not(nanocode_gates_only))]
    mcp_unavailable: Vec<String>,
    model: ModelSelection,
    #[cfg(not(nanocode_gates_only))]
    remote_children: Option<Arc<nanocode::RemoteChildren>>,
    scope: String,
    store: SessionStore,
    #[cfg(not(nanocode_gates_only))]
    subagents: Option<SubagentControl>,
}

enum Phase {
    Empty,
    Starting,
    Ready(Rc<Session>),
    Closing,
    Closed,
}

thread_local! {
    static PHASE: RefCell<Phase> = const { RefCell::new(Phase::Empty) };
    static LOGS: RefCell<HashMap<String, Arc<Log>>> = RefCell::new(HashMap::new());
    static BLOB_THRESHOLD: Cell<Option<usize>> = const { Cell::new(None) };
    static RESTARTS: Cell<Option<u64>> = const { Cell::new(None) };
    static RETAIN_FINISHED: Cell<Option<usize>> = const { Cell::new(None) };
    static MEMORY_BUDGET: RefCell<Option<nanocode_sync::Budget>> = const { RefCell::new(None) };
    static CHILD: Cell<bool> = const { Cell::new(false) };
    static HEDGING: RefCell<Option<(HedgePolicy, Arc<Hedging>)>> = const { RefCell::new(None) };
    static OBJECTS: RefCell<HashMap<String, ObjectContext>> = RefCell::new(HashMap::new());
    static ACTIVE: RefCell<Option<String>> = const { RefCell::new(None) };
}

struct ObjectContext {
    phase: Phase,
    logs: HashMap<String, Arc<Log>>,
    blob_threshold: Option<usize>,
    restarts: Option<u64>,
    retain_finished: Option<usize>,
    memory_budget: Option<nanocode_sync::Budget>,
    child: bool,
    hedging: Option<(HedgePolicy, Arc<Hedging>)>,
    pool: bridge::SavedPool,
    modules: Modules,
}

struct Modules {
    #[cfg(not(nanocode_gates_only))]
    branch: branch::Saved,
    events: (bool, bool),
    gates: gates::Saved,
    #[cfg(not(nanocode_gates_only))]
    remote: remote::Saved,
    resume: crate::resume::Saved,
    store: store::Saved,
}

fn save_modules() -> Modules {
    Modules {
        #[cfg(not(nanocode_gates_only))]
        branch: branch::save(),
        events: events::save(),
        gates: gates::save(),
        #[cfg(not(nanocode_gates_only))]
        remote: remote::save(),
        resume: crate::resume::save(),
        store: store::save(),
    }
}

fn restore_modules(m: Modules) {
    #[cfg(not(nanocode_gates_only))]
    branch::restore(m.branch);
    events::restore(m.events);
    gates::restore(m.gates);
    #[cfg(not(nanocode_gates_only))]
    remote::restore(m.remote);
    crate::resume::restore(m.resume);
    store::restore(m.store);
}

fn save_context() -> ObjectContext {
    ObjectContext {
        phase: PHASE.with(|v| std::mem::replace(&mut *v.borrow_mut(), Phase::Empty)),
        logs: LOGS.with(|v| std::mem::take(&mut *v.borrow_mut())),
        blob_threshold: BLOB_THRESHOLD.get(),
        restarts: RESTARTS.get(),
        retain_finished: RETAIN_FINISHED.get(),
        memory_budget: MEMORY_BUDGET.with(|v| v.borrow_mut().take()),
        child: CHILD.get(),
        hedging: HEDGING.with(|v| v.borrow_mut().take()),
        pool: bridge::save_pool(),
        modules: save_modules(),
    }
}

fn restore_context(ctx: ObjectContext) {
    PHASE.set(ctx.phase);
    LOGS.with(|v| *v.borrow_mut() = ctx.logs);
    BLOB_THRESHOLD.set(ctx.blob_threshold);
    RESTARTS.set(ctx.restarts);
    RETAIN_FINISHED.set(ctx.retain_finished);
    MEMORY_BUDGET.with(|v| *v.borrow_mut() = ctx.memory_budget);
    CHILD.set(ctx.child);
    HEDGING.with(|v| *v.borrow_mut() = ctx.hedging);
    bridge::restore_pool(ctx.pool);
    restore_modules(ctx.modules);
}

fn activate_object(scope: &str) {
    let previous = ACTIVE.with(|v| v.borrow_mut().replace(scope.to_owned()));
    if previous.as_deref() == Some(scope) {
        return;
    }
    if let Some(prev_scope) = previous {
        let saved = save_context();
        OBJECTS.with_borrow_mut(|objects| objects.insert(prev_scope, saved));
    }
    if let Some(ctx) = OBJECTS.with_borrow_mut(|objects| objects.remove(scope)) {
        restore_context(ctx);
    }
}

fn deactivate_object() {
    if let Some(scope) = ACTIVE.with(|v| v.borrow_mut().take()) {
        let saved = save_context();
        OBJECTS.with_borrow_mut(|objects| objects.insert(scope, saved));
    }
}

fn drop_object(scope: &str) {
    OBJECTS.with_borrow_mut(|objects| objects.remove(scope));
    if ACTIVE.with_borrow(|a| a.as_deref() == Some(scope)) {
        ACTIVE.with(|v| *v.borrow_mut() = None);
    }
}

#[derive(Deserialize)]
struct ChildEvent {
    #[serde(rename = "type")]
    kind: nanocode::agent::events::AgentEventKind,
    payload: Arc<RawValue>,
}

#[derive(Deserialize)]
struct ChildToolContext {
    call_id: String,
    #[serde(default)]
    instruction_revision: Option<u64>,
    #[serde(default)]
    origin: Option<String>,
    output_token_budget: usize,
    #[serde(default)]
    turn_id: Option<String>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WorkspaceTools {
    All,
    Files,
    None,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WorkspaceToolSelection {
    All(WorkspaceTools),
    Providers {
        #[serde(default)]
        claude: Option<WorkspaceTools>,
        #[serde(default)]
        codex: Option<WorkspaceTools>,
    },
}

impl WorkspaceToolSelection {
    const fn get(&self, provider: Provider) -> Option<WorkspaceTools> {
        match (self, provider) {
            (Self::All(tools), _) => Some(*tools),
            (Self::Providers { claude, .. }, Provider::Claude) => *claude,
            #[cfg(feature = "full")]
            (Self::Providers { codex, .. }, Provider::Codex) => *codex,
            #[cfg(feature = "full")]
            (Self::Providers { .. }, Provider::Antigravity | Provider::Pi) => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum WebSearch {
    All(bool),
    Providers {
        #[serde(default = "enabled")]
        claude: bool,
        #[serde(default = "enabled")]
        codex: bool,
    },
}

impl Default for WebSearch {
    fn default() -> Self {
        Self::All(true)
    }
}

impl WebSearch {
    const fn enabled(&self, provider: Provider) -> bool {
        match (self, provider) {
            (Self::All(enabled), _) => *enabled,
            (Self::Providers { claude, .. }, Provider::Claude) => *claude,
            #[cfg(feature = "full")]
            (Self::Providers { codex, .. }, Provider::Codex) => *codex,
            #[cfg(feature = "full")]
            (Self::Providers { .. }, Provider::Antigravity | Provider::Pi) => true,
        }
    }
}

const fn enabled() -> bool {
    true
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}

enum Opening {
    Configuration(String),
    Failed(String),
}

impl From<String> for Opening {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

fn configuration(error: impl std::fmt::Display) -> Opening {
    Opening::Configuration(error.to_string())
}

fn hedging(hedge: &Hedge) -> Result<Arc<Hedging>, Opening> {
    let default = HedgePolicy::DEFAULT;
    let cap_percent = hedge.cap_percent.unwrap_or(default.cap_percent);
    if cap_percent > 100 {
        return Err(configuration(format!(
            "hedge.cap_percent {cap_percent} is over 100"
        )));
    }
    let policy = HedgePolicy {
        cap_percent,
        floor: hedge.floor_ms.map_or(default.floor, Duration::from_millis),
        window: hedge.window.unwrap_or(default.window),
        ..default
    };
    Ok(HEDGING.with_borrow_mut(|kept| match kept {
        Some((kept, hedging)) if *kept == policy => Arc::clone(hedging),
        _ => {
            let hedging = Arc::new(Hedging::new(policy));
            *kept = Some((policy, Arc::clone(&hedging)));
            hedging
        }
    }))
}

async fn log(scope: &str) -> Result<Arc<Log>, String> {
    LOGS.with_borrow(|logs| logs.get(scope).cloned())
        .ok_or_else(|| format!("thread {scope} has no gate log open"))
}

async fn gate_log(scope: &str, session_id: &str) -> Result<Arc<Log>, String> {
    if let Some(log) = LOGS.with_borrow(|logs| logs.get(scope).cloned()) {
        return Ok(log);
    }
    let resend = RETAIN_FINISHED.get().unwrap_or(16);
    let gates = gates::Gates::new(session_id, u64::try_from(resend).map_err(text)?)
        .await
        .map_err(text)?;
    let log = Arc::new(Log::Gates(gates));
    LOGS.with_borrow_mut(|logs| logs.insert(scope.to_owned(), Arc::clone(&log)));
    Ok(log)
}

fn current() -> Option<Rc<Session>> {
    PHASE.with_borrow(|phase| match phase {
        Phase::Ready(session) => Some(Rc::clone(session)),
        _ => None,
    })
}

fn ready() -> Result<Rc<Session>, String> {
    current().ok_or_else(|| "agent runtime is not ready".into())
}

async fn subagent(session_id: &str) -> Option<Value> {
    if CHILD.get() {
        return bridge::call(json!({"op": "child_subagent", "session_id": session_id}))
            .await
            .ok()
            .filter(|value| !value.is_null());
    }
    #[cfg(not(nanocode_gates_only))]
    {
        let subagents = current()?.subagents.clone()?;
        let lineage = subagents.lineage(session_id).await;
        let budgets = subagents.budgets(session_id).await;
        return Some(json!({
            "id": lineage.first()?,
            "parent": lineage.get(1),
            "tree": lineage.last()?,
            "lineage": lineage,
            "budgets": budgets
                .iter()
                .map(|(id, usd)| json!({"id": id, "usd": usd.as_f64()}))
                .collect::<Vec<_>>(),
        }));
    }
    #[cfg(nanocode_gates_only)]
    None
}

fn described(record: &TurnRecord) -> Result<Value, String> {
    Ok(json!({
        "report": record.report().map_err(text)?,
        "first_seq": record.first_seq,
        "last_seq": record.last_seq,
        "cancel_requested": record.cancel_requested,
        "metadata": record.metadata,
    }))
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one session setting of the Claude harness"
)]
#[inline(never)]
fn claude_harness(
    endpoint: Endpoint,
    hedging: Arc<Hedging>,
    stream_tool_input: bool,
    auto_compact_window_tokens: Option<u64>,
    environment: Option<ClaudeEnvironment>,
    orchestration: ClaudeOrchestration,
    refusal_fallback: RefusalFallback,
    levers: FinishLevers,
    escalation: Option<nanocode::claude::Escalation>,
    tool_result_tokens: Option<std::num::NonZeroU64>,
    instructions: &dyn Fn(Option<&str>) -> String,
) -> (ClaudeHarness, ClaudeClient) {
    let http = nanocode::claude::transport::HttpClient::new(
        nanocode::claude::transport::SenderTransport(transport::WorkerTransport::CLAUDE),
    );
    let mut client = ClaudeClient::with_auth_headers(
        http,
        endpoint.endpoint,
        nanocode_http::header::HeaderMap::new(),
    );
    if endpoint.subscription {
        client = client.subscription_compatibility();
    }
    let max_tokens = endpoint.max_tokens;
    let harness = match orchestration {
        ClaudeOrchestration::CodeMode => ClaudeHarness::new(client.clone()),
        ClaudeOrchestration::Direct => {
            ClaudeHarness::new(client.clone()).direct_tools_for(|_| true)
        }
    };
    let harness = harness.configure(move |claude| {
        nanocode_sync::install_external_store(Arc::new(bridge::HostChunkStore));
        let claude = claude
            .hedging(Arc::clone(&hedging))
            .wire_chunk_store(Arc::new(bridge::HostChunkStore))
            .tool_input_deltas(stream_tool_input);
        let mut claude = match auto_compact_window_tokens {
            Some(tokens) => claude.auto_compact_window_tokens(tokens),
            None => claude,
        }
        .refusal_fallback_scope(match refusal_fallback {
            RefusalFallback::ReturnOnce => nanocode::claude::RefusalFallbackScope::ReturnOnce,
            RefusalFallback::Session => nanocode::claude::RefusalFallbackScope::Session,
        })
        .brief_final(levers.brief_final)
        .brief_finish(levers.brief_finish)
        .finish_ambiguity(levers.finish_ambiguity)
        .finish_check(levers.finish_check)
        .fold_finish(levers.fold_finish)
        .lean_cells(levers.lean_cells)
        .low_effort_rounds(levers.low_effort_rounds)
        .persist_finish(levers.persist_finish)
        .omit_media_on_empty_cut(levers.omit_media_on_empty_cut)
        .skip_finish_check(levers.skip_finish_check)
        .stop_at_target(levers.stop_at_target);
        if let Some(min_left) = levers.late_finish_check {
            claude = claude.late_finish_check(min_left);
        }
        if let Some(min) = levers.finish_check_min_requests {
            claude = claude.finish_check_min_requests(min);
        }
        if let Some(retries) = levers.finish_retries {
            claude = claude.finish_retries(retries);
        }
        if let Some(effort) = levers.result_effort {
            claude = claude.result_effort(effort);
        }
        if let Some(floor) = levers.yield_floor {
            claude = claude.yield_floor(floor);
        }
        if let Some(percent) = levers.yield_share {
            claude = claude.yield_share(percent);
        }
        if let Some(every) = levers.stall_nudge {
            claude = claude.stall_nudge(every);
        }
        if let Some(escalation) = &escalation {
            claude = claude.escalate(escalation.clone());
        }
        if let Some(limit) = tool_result_tokens {
            claude = claude.tool_result_tokens(limit);
        }
        if let Some(environment) = &environment {
            claude = claude.environment(environment.clone());
        }
        Ok(match max_tokens {
            Some(max_tokens) => claude.max_tokens(max_tokens),
            None => claude,
        })
    });
    let harness = match endpoint.instructions.as_deref() {
        Some(application) => harness.instructions(instructions(Some(application))),
        None => harness,
    };
    (harness, client)
}

#[cfg(feature = "full")]
fn antigravity_harness(
    endpoint: Endpoint,
    google: Google,
    model: &ModelSelection,
    workspace: Option<&str>,
) -> Result<nanocode::antigravity::AntigravityHarness, Opening> {
    use nanocode::antigravity::{Auth, AuthMethod, Route};
    let plan = matches!(google.auth, GoogleRoute::Antigravity);
    if endpoint.subscription && !plan {
        return Err(configuration(
            "the antigravity harness takes a Gemini API key, a Vertex AI token or key, or a gateway the host authorizes, not a plan sign-in, unless google.auth is antigravity",
        ));
    }
    if plan && !endpoint.subscription {
        return Err(configuration(
            "google.auth antigravity serves an Antigravity plan sign-in: set subscription, and let the host add the plan's credential",
        ));
    }
    if endpoint.gateway.is_some() {
        return Err(configuration(
            "the antigravity harness speaks Gemini generateContent: point endpoint at the Gemini API, Vertex AI or a gateway that serves it, without gateway",
        ));
    }
    let base = endpoint.endpoint.trim().trim_end_matches('/');
    let given = (!base.is_empty()).then(|| base.to_owned());
    let location = google
        .location
        .filter(|location| !location.trim().is_empty())
        .unwrap_or_else(|| nanocode::antigravity::VERTEX_GLOBAL_LOCATION.to_owned());
    let (base_url, route) = match google.auth {
        GoogleRoute::Antigravity => (
            given.unwrap_or_else(|| nanocode::antigravity::SUBSCRIPTION_BASE_URL.to_owned()),
            Route::Antigravity {
                project: google.project.unwrap_or_default(),
            },
        ),
        GoogleRoute::ApiKey => (
            given.unwrap_or_else(|| GEMINI_API_BASE_URL.to_owned()),
            Route::GeminiApi,
        ),
        GoogleRoute::VertexExpress => (
            given.unwrap_or_else(|| nanocode::antigravity::vertex_base_url("global")),
            Route::VertexExpress,
        ),
        GoogleRoute::Vertex => {
            let Some(project) = google.project.filter(|project| !project.trim().is_empty()) else {
                return Err(configuration(
                    "google.auth vertex needs google.project, the Google Cloud project to bill",
                ));
            };
            (
                given.unwrap_or_else(|| nanocode::antigravity::vertex_base_url(&location)),
                Route::Vertex { project, location },
            )
        }
        GoogleRoute::Gateway => {
            let Some(base) = given else {
                return Err(configuration(
                    "google.auth gateway needs endpoint, the gateway's base URL",
                ));
            };
            (base, Route::Gateway)
        }
    };
    let method = route.method();
    let harness = nanocode::antigravity::AntigravityHarness::new()
        .google(nanocode::antigravity::GoogleConfig {
            method: Some(method),
            ..nanocode::antigravity::GoogleConfig::default()
        })
        .endpoint(nanocode::antigravity::Endpoint {
            base_url,
            auth: Auth::None,
            user_agent: format!("nanocode-ts ({})", AuthMethod::name(method)),
            route,
            notice: None,
        })
        .sender(Arc::new(transport::WorkerTransport::ANTIGRAVITY))
        .model(model.as_str());
    Ok(match workspace {
        Some(root) => harness.app_data(
            std::path::Path::new(root)
                .join(".nanocode")
                .join("antigravity"),
        ),
        None => harness,
    })
}

#[cfg(feature = "full")]
const GEMINI_API_BASE_URL: &str = "https://generativelanguage.googleapis.com";

#[cfg(feature = "full")]
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one session setting of the Codex harness"
)]
fn codex_harness(
    endpoint: Endpoint,
    hedging: Arc<Hedging>,
    model: Model,
    stream_tool_input: bool,
    codesign: bool,
    auto_compact_window_tokens: Option<u64>,
    environment: Option<ExecutionEnvironment>,
    orchestration: CodexOrchestration,
    finish_check: bool,
    persist_finish: bool,
    options: CodexOptions,
    instructions: &dyn Fn(Option<&str>) -> String,
) -> Result<CodexHarness, Opening> {
    let openai = match (endpoint.subscription, endpoint.gateway) {
        (true, Some(Gateway::Vercel)) => {
            return Err(configuration(
                "the Vercel AI Gateway serves Codex API-key sessions, not ChatGPT subscriptions",
            ));
        }
        (true, Some(Gateway::WorkersAi)) => {
            return Err(configuration(
                "Workers AI serves Codex API-key sessions, not ChatGPT subscriptions",
            ));
        }
        (false, Some(Gateway::WorkersAi)) => {
            let Some(account_id) = endpoint
                .cloudflare_account_id
                .as_deref()
                .filter(|account| !account.trim().is_empty())
            else {
                return Err(configuration(
                    "the Workers AI gateway needs cloudflare_account_id",
                ));
            };
            OpenAi::builder(OpenAiAuth::gateway_managed())
                .chat_gateway(ChatGateway::workers_ai(account_id))
        }
        (true, None) => OpenAi::builder(OpenAiAuth::host_managed_chatgpt())
            .transport(ResponsesTransport::WebSocket)
            .websocket_warmup(false),
        (false, Some(Gateway::Vercel)) => OpenAi::builder(OpenAiAuth::gateway_managed())
            .responses_gateway(ResponsesGateway::vercel()),
        (false, None) => {
            OpenAi::builder(OpenAiAuth::gateway_managed()).transport(ResponsesTransport::Https)
        }
    };
    let openai = match endpoint.gateway {
        Some(Gateway::WorkersAi) => openai,
        _ => openai.api_base_url(endpoint.endpoint),
    };
    let openai = openai
        .hedging(hedging)
        .model(model)
        .tool_input_deltas(stream_tool_input)
        .host_transport(transport::WorkerTransport::CODEX);
    let openai = match MEMORY_BUDGET.with_borrow(Clone::clone) {
        Some(budget) => openai.memory_budget(budget),
        None => openai,
    };
    let openai = match auto_compact_window_tokens {
        Some(window) => openai
            .context_window_tokens(window)
            .auto_compact_token_limit(window.saturating_mul(9) / 10),
        None => openai,
    };
    let openai = match options.cyber_access_program {
        Some(program) => openai.cyber_access_program(Some(program.into_sdk())),
        None => openai,
    };
    let client = openai.build().map_err(configuration)?;
    let harness = CodexHarness::new(client).codesign(codesign);
    let harness = match orchestration {
        CodexOrchestration::CodeMode | CodexOrchestration::Jobs => harness,
        CodexOrchestration::Direct => harness.direct_tools_for(|_| true).direct_subagents(true),
    };
    let compact_instructions = options.compact_instructions && endpoint.instructions.is_none();
    let harness = harness.configure(move |codex| {
        let codex = codex
            .per_session_prompt_cache_key()
            .finish_check(finish_check)
            .persist_finish(persist_finish)
            .lean_custom_tool_arguments(options.lean_tool_arguments)
            .verification_requested(options.verification_requested)
            .single_verification(options.single_verification);
        let codex = match options.max_output_tokens {
            Some(tokens) => codex.max_output_tokens(tokens.get()),
            None => codex,
        };
        let custom = !Model::ALL.contains(&codex.selected_model());
        let codex = if compact_instructions && custom {
            codex.compact_instructions()
        } else {
            codex
        };
        Ok(match &environment {
            Some(environment) => codex.execution_environment(environment.clone()),
            None => codex,
        })
    });
    Ok(match endpoint.instructions.as_deref() {
        Some(application) => harness.instructions(instructions(Some(application))),
        None => harness,
    })
}

#[cfg(not(nanocode_gates_only))]
#[cold]
#[inline(never)]
async fn load_mcp(
    servers: Vec<mcp::Server>,
    log: &Arc<Log>,
    shared: &mut Vec<Arc<dyn Tool>>,
) -> Result<Vec<String>, Opening> {
    let mcp = mcp::tools(servers).await.map_err(configuration)?;
    for tool in &mcp.tools {
        log.declare(tool.definition().name(), tool.effect());
    }
    shared.extend(
        mcp.tools
            .into_iter()
            .map(|tool| Arc::new(tool) as Arc<dyn Tool>),
    );
    Ok(mcp.unavailable)
}

#[cfg(not(nanocode_gates_only))]
#[cold]
#[inline(never)]
fn build_workspace_tools(
    root: &str,
    selection: WorkspaceTools,
    family: Provider,
) -> Result<Tools, Opening> {
    match (selection, family) {
        (WorkspaceTools::All, Provider::Claude) => nanocode::claude::host_tools(
            root.into(),
            Arc::new(workspace::HostFiles),
            Arc::new(workspace::HostShell),
        ),
        #[cfg(feature = "full")]
        (WorkspaceTools::All, Provider::Codex) => nanocode::codex_tools::host_tools(
            root.into(),
            Arc::new(workspace::HostFiles),
            Arc::new(workspace::HostShell),
        ),
        #[cfg(feature = "full")]
        (WorkspaceTools::All, Provider::Pi) => nanocode::pi::host_tools(
            root.into(),
            Arc::new(workspace::HostFiles),
            Arc::new(workspace::HostShell),
        ),
        #[cfg(feature = "full")]
        (WorkspaceTools::All, Provider::Antigravity) => nanocode::antigravity::host_tools(
            root.into(),
            std::path::Path::new(root)
                .join(".nanocode")
                .join("antigravity"),
            Arc::new(workspace::HostFiles),
            Arc::new(workspace::HostShell),
        ),
        (WorkspaceTools::Files, Provider::Claude) => {
            nanocode::claude::host_file_tools(root.into(), Arc::new(workspace::HostFiles))
        }
        #[cfg(feature = "full")]
        (WorkspaceTools::Files, Provider::Codex) => {
            nanocode::codex_tools::host_file_tools(root.into(), Arc::new(workspace::HostFiles))
        }
        _ => Tools::builder().without_defaults().build(),
    }
    .map_err(configuration)
}

#[cfg(not(nanocode_gates_only))]
#[cold]
#[inline(never)]
fn attach_code_mode_tools(
    tools: Tools,
    executors: &CodeModeExecutors,
    local: bool,
    has_hands: bool,
    has_workspace: bool,
) -> Result<Tools, Opening> {
    #[cfg(not(feature = "full"))]
    let _ = (local, has_hands, has_workspace);
    #[cfg(feature = "full")]
    let aliases = ["exec_command", "write_stdin", "apply_patch"]
        .into_iter()
        .filter(|name| {
            tools
                .registered_tools()
                .any(|tool| tool.definition().name() == *name)
        })
        .collect::<Vec<_>>();
    let builder = tools
        .into_builder()
        .without_defaults()
        .code_mode_host(executors.clone());
    #[cfg(feature = "full")]
    let builder = match local && !has_hands {
        true => builder.code_tools_heading(cells::globals(has_workspace, &aliases)),
        false => builder,
    };
    builder.build().map_err(configuration)
}

#[cfg(not(nanocode_gates_only))]
#[cold]
#[inline(never)]
#[expect(
    clippy::too_many_arguments,
    reason = "outlined executor and remote hand wiring for session open"
)]
async fn setup_executors(
    executors: &CodeModeExecutors,
    hand_tools: &Arc<remote::ToolSelections>,
    scope: &str,
    session_id: &str,
    executor_name: Option<&str>,
    workspace: Option<&str>,
    prompt_hand: Option<&str>,
    is_remote: bool,
    local: bool,
    has_hands: bool,
    attached_hands: Vec<AttachedHand>,
    log: &Arc<Log>,
) -> Result<HashMap<String, Hand>, Opening> {
    #[cfg(not(feature = "full"))]
    let _ = (workspace, log);
    if is_remote || local {
        let name: Arc<str> = executor_name
            .unwrap_or(if local { "local" } else { "default" })
            .into();
        #[cfg(feature = "full")]
        let host: Arc<dyn CodeModeHost> = if local {
            Arc::new(cells::host(workspace).journals(log.journals()))
        } else {
            let host = remote::host(None, scope).await?;
            Arc::new(host.with_tool_selection(hand_tools.clone()))
        };
        #[cfg(not(feature = "full"))]
        let host: Arc<dyn CodeModeHost> = Arc::new(
            remote::host(None, scope)
                .await?
                .with_tool_selection(hand_tools.clone()),
        );
        executors.insert(Arc::clone(&name), host);
        if local && has_hands {
            executors.set_fallback(Some(name));
        } else {
            executors.set_default(Some(name));
        }
    }
    if has_hands {
        executors.await_replacement(true);
    }
    let mut hands = HashMap::new();
    for attached in attached_hands {
        let Ok(host) = remote::host(Some(attached.connection.clone()), scope).await else {
            continue;
        };
        let host: Arc<dyn CodeModeHost> = Arc::new(host.with_tool_selection(hand_tools.clone()));
        executors.insert(attached.hand.as_str(), Arc::clone(&host));
        hands.insert(attached.connection, (attached.hand, host));
    }
    if !hands.is_empty() {
        executors.select_prompt_hand(session_id, prompt_hand);
    }
    Ok(hands)
}

async fn open(mut config: Configuration) -> Result<Session, Opening> {
    let coalesce = Duration::from_millis(config.event_coalesce_ms);
    let model = config.model().map_err(configuration)?;
    #[cfg(not(nanocode_gates_only))]
    let subagent_models = config.subagent_models().map_err(configuration)?;
    #[cfg(nanocode_gates_only)]
    let _ = config.subagent_models().map_err(configuration)?;
    let thinking = config.thinking().map_err(configuration)?;
    let code_mode = config
        .code_mode
        .unwrap_or(cfg!(feature = "full") && !config.remote);
    if code_mode && config.remote {
        return Err(configuration(
            "code_mode runs cells in this host; leave remote unset",
        ));
    }
    let attached_hands: Vec<AttachedHand> =
        parse_raw_or_default(config.attached_hands.take()).map_err(configuration)?;
    #[cfg(not(nanocode_gates_only))]
    let hand_tools_policy: Option<HashMap<String, remote::ToolSelection>> =
        parse_raw_opt(config.hand_tools.take()).map_err(configuration)?;
    #[cfg(not(nanocode_gates_only))]
    if let Some(policy) = &hand_tools_policy
        && let Some(backend) = policy
            .keys()
            .find(|backend| !matches!(backend.as_str(), "codex" | "claude"))
    {
        return Err(configuration(format!(
            "unsupported hand_tools backend: {backend}"
        )));
    }
    #[cfg(nanocode_gates_only)]
    let _ = config.hand_tools.take();
    let placement = config.remote || config.hands;
    let local = code_mode;
    #[cfg(nanocode_gates_only)]
    if placement || !attached_hands.is_empty() {
        return Err(configuration(
            "this module runs Claude gate-log sessions without remote hands",
        ));
    }
    let instructions = |application: Option<&str>| application.unwrap_or_default().to_owned();
    let resolve = |environment: Option<Environment>| {
        environment
            .map(|environment| environment.resolve(config.workspace.as_deref()))
            .transpose()
            .map_err(configuration)
    };
    let parsed_environment: Option<Environment> =
        parse_raw_opt(config.environment.take()).map_err(configuration)?;
    #[cfg(feature = "full")]
    let codex_environment = resolve(match &parsed_environment {
        Some(environment) => Some(environment.clone()),
        None => placement.then(Environment::default),
    })?;
    #[cfg(not(nanocode_gates_only))]
    let mut environment = parsed_environment;
    #[cfg(nanocode_gates_only)]
    let environment = parsed_environment;
    #[cfg(not(nanocode_gates_only))]
    let claude_direct = matches!(config.claude_orchestration, ClaudeOrchestration::Direct);
    #[cfg(not(nanocode_gates_only))]
    if placement {
        let environment = environment.get_or_insert_with(Environment::default);
        if !claude_direct {
            environment.project_instructions =
                Some(match environment.project_instructions.take() {
                    Some(text) => format!("{text}\n\n{PLACEMENT_INSTRUCTIONS}"),
                    None => PLACEMENT_INSTRUCTIONS.to_owned(),
                });
        }
    }
    let environment = resolve(environment)?;
    let (claude, codex, antigravity, pi_endpoint) = config.endpoints().map_err(configuration)?;
    #[cfg(not(feature = "full"))]
    if codex.is_some() || antigravity.is_some() || pi_endpoint.is_some() || code_mode {
        return Err(configuration(
            "this module runs Claude sessions without Code Mode cells: leave providers.codex unset and code_mode unset or false",
        ));
    }
    #[cfg(feature = "full")]
    let antigravity = antigravity
        .map(|endpoint| {
            let google: Google =
                parse_raw_or_default(config.google.take()).map_err(configuration)?;
            antigravity_harness(endpoint, google, &model, config.workspace.as_deref())
        })
        .transpose()?;
    let hedge: Hedge = parse_raw_or_default(config.hedge.take()).map_err(configuration)?;
    let hedging = hedging(&hedge)?;
    let claude_search_tokens = claude.as_ref().map(|endpoint| endpoint.max_tokens);
    let escalation = parse_raw_opt::<Escalate>(config.escalate.take())
        .map_err(configuration)?
        .map(Escalate::escalation)
        .transpose()?;
    let deadline: Option<Deadline> =
        parse_raw_opt(config.deadline.take()).map_err(configuration)?;
    let claude = claude.map(|endpoint| {
        let (harness, client) = claude_harness(
            endpoint,
            Arc::clone(&hedging),
            config.stream_tool_input,
            config.auto_compact_window_tokens,
            environment.as_ref().map(Environment::claude),
            config.claude_orchestration,
            config.refusal_fallback,
            FinishLevers {
                brief_final: config.brief_final,
                brief_finish: config.brief_finish,
                finish_ambiguity: config.finish_ambiguity,
                finish_check: config.finish_check,
                finish_check_min_requests: config.finish_check_min_requests,
                finish_retries: config.finish_retries,
                fold_finish: config.fold_finish,
                lean_cells: config.lean_cells,
                late_finish_check: config
                    .late_finish_check_ms
                    .map(|ms| Duration::from_millis(ms.get())),
                low_effort_rounds: config.low_effort_rounds,
                persist_finish: config.persist_finish,
                omit_media_on_empty_cut: config.omit_media_on_empty_cut,
                result_effort: config.result_effort,
                skip_finish_check: config.skip_finish_check,
                stop_at_target: config.stop_at_target,
                yield_floor: config
                    .yield_floor_ms
                    .map(|ms| Duration::from_millis(ms.get())),
                yield_share: config.yield_share,
                stall_nudge: config
                    .stall_nudge_ms
                    .map(|ms| Duration::from_millis(ms.get())),
            },
            escalation,
            config.tool_result_tokens,
            &instructions,
        );
        let harness = harness.codesign(config.codesign);
        match deadline {
            Some(deadline) => (
                harness.deadline(nanocode::claude::Deadline::new(
                    deadline.at_ms,
                    Duration::from_millis(deadline.limit_ms),
                )),
                client,
            ),
            None => (harness, client),
        }
    });
    let log = gate_log(&config.scope, &config.session_id).await?;
    #[cfg(not(nanocode_gates_only))]
    if placement || code_mode {
        for name in gates::CODE_MODE_TOOLS {
            log.declare(name, nanocode_turnlog::EffectClass::External);
        }
    }
    let store = log.session_store()?;
    #[cfg(feature = "full")]
    let codex_search = codex
        .as_ref()
        .filter(|endpoint| {
            !matches!(endpoint.gateway, Some(Gateway::WorkersAi))
                || !endpoint.endpoint.trim().is_empty()
        })
        .map(|endpoint| {
            (
                endpoint.endpoint.clone(),
                matches!(endpoint.gateway, Some(Gateway::Vercel))
                    .then(|| ResponsesGateway::vercel().model_id_prefix())
                    .flatten(),
                endpoint.subscription,
            )
        });
    #[cfg(feature = "full")]
    let codex_options: CodexOptions =
        parse_raw_or_default(config.codex_options.take()).map_err(configuration)?;
    #[cfg(feature = "full")]
    let codex = match codex {
        Some(endpoint) => {
            let default = match config.provider {
                Provider::Codex => model.as_codex(),
                Provider::Claude | Provider::Antigravity | Provider::Pi => Some(Model::Sol),
            };
            let Some(default) = default else {
                return Err(configuration(format!("{model} is not a Codex model")));
            };
            let harness = codex_harness(
                endpoint,
                hedging,
                default,
                config.stream_tool_input,
                config.codesign,
                config.auto_compact_window_tokens,
                codex_environment.as_ref().map(Environment::codex),
                config.codex_orchestration,
                config.finish_check,
                config.persist_finish,
                codex_options,
                &instructions,
            )?;
            Some(match deadline {
                Some(deadline) => harness.deadline(nanocode::claude::Deadline::new(
                    deadline.at_ms,
                    Duration::from_millis(deadline.limit_ms),
                )),
                None => harness,
            })
        }
        None => None,
    };
    #[cfg(not(nanocode_gates_only))]
    let executors = CodeModeExecutors::new();
    #[cfg(not(nanocode_gates_only))]
    let hand_tools = Arc::new(remote::ToolSelections::new(
        hand_tools_policy.unwrap_or_default(),
        claude_direct,
    ));
    #[cfg(not(nanocode_gates_only))]
    let hands = placement.then(|| Arc::new(executors.tool()) as Arc<dyn Tool>);
    let mut shared: Vec<Arc<dyn Tool>> = Vec::new();
    #[cfg(not(nanocode_gates_only))]
    let mcp_servers: Vec<mcp::Server> =
        parse_raw_or_default(config.mcp_servers.take()).map_err(configuration)?;
    #[cfg(not(nanocode_gates_only))]
    let mcp_unavailable = if mcp_servers.is_empty() {
        Vec::new()
    } else {
        load_mcp(mcp_servers, &log, &mut shared).await?
    };
    #[cfg(nanocode_gates_only)]
    if config.mcp_servers.as_deref().is_some_and(|raw| raw.get() != "[]" && raw.get() != "null") {
        return Err(configuration(
            "this module runs Claude gate-log sessions without MCP servers",
        ));
    }
    let claude_client = claude.as_ref().map(|(_, client)| client.clone());
    let host_tool = |name: &str| {
        config
            .tools
            .iter()
            .any(|tool| tool.name() == name || tool.name() == "web_search")
    };
    let host_search = [host_tool("WebSearch"), host_tool("web__run")];
    #[cfg(feature = "full")]
    let host_image = config
        .tools
        .iter()
        .any(|tool| tool.name() == "image_gen__imagegen");
    for tool in &config.tools {
        if let Some(effect) = tool.effect() {
            log.declare(tool.name(), effect);
        }
    }
    shared.extend(tools::tools(config.tools));
    #[cfg(not(nanocode_gates_only))]
    if config.log_query {
        let Log::Gates(gates) = log.as_ref();
        let tool = gates
            .log_query(&config.session_id)
            .await
            .map_err(configuration)?;
        log.declare(tool.definition().name(), nanocode_turnlog::EffectClass::None);
        shared.push(tool);
    }
    #[cfg(feature = "full")]
    let codex_hosted_search = model
        .as_codex()
        .is_some_and(|model| !model.uses_responses_lite());
    let web_search: WebSearch =
        parse_raw_or_default(config.web_search.take()).map_err(configuration)?;
    let search = |family: Provider| -> Option<Arc<dyn Tool>> {
        let replaced = match family {
            Provider::Claude => host_search[0],
            #[cfg(feature = "full")]
            Provider::Codex => host_search[1] || codex_hosted_search,
            #[cfg(feature = "full")]
            Provider::Antigravity | Provider::Pi => true,
        };
        if !web_search.enabled(family) || replaced {
            return None;
        }
        match family {
            Provider::Claude => claude_client.as_ref().map(|client| {
                Arc::new(nanocode::claude::web_search_tool(
                    client.clone(),
                    claude_search_tokens.flatten(),
                )) as Arc<dyn Tool>
            }),
            #[cfg(feature = "full")]
            Provider::Codex => codex_search
                .as_ref()
                .map(|(endpoint, prefix, subscription)| {
                    let transport = Arc::new(transport::WorkerTransport::CODEX);
                    Arc::new(if *subscription {
                        nanocode::codex_tools::chatgpt_web_search_tool(endpoint, transport)
                    } else {
                        nanocode::codex_tools::web_search_tool(endpoint, *prefix, transport)
                    }) as Arc<dyn Tool>
                }),
            #[cfg(feature = "full")]
            Provider::Antigravity | Provider::Pi => None,
        }
    };
    #[cfg(feature = "full")]
    let image_root = config.workspace.clone();
    #[cfg(not(feature = "full"))]
    let image = |_: Provider| -> Option<Arc<dyn Tool>> { None };
    #[cfg(feature = "full")]
    let image = |family: Provider| -> Option<Arc<dyn Tool>> {
        if !matches!(family, Provider::Codex) || host_image {
            return None;
        }
        let root = image_root.as_deref()?;
        codex_search.as_ref().map(|(endpoint, _, _)| {
            let images = if BLOB_THRESHOLD.get().is_some() {
                nanocode::ImageHistory::default().with_blob_store(Arc::new(store::WorkerBlobs))
            } else {
                nanocode::ImageHistory::default()
            };
            Arc::new(nanocode::codex_tools::image_generation_tool_with_images(
                endpoint,
                Arc::new(transport::WorkerTransport::CODEX),
                Arc::new(workspace::HostFiles),
                root.into(),
                images,
            )) as Arc<dyn Tool>
        })
    };
    #[cfg(not(nanocode_gates_only))]
    let workspace_tools_selection: Option<WorkspaceToolSelection> =
        parse_raw_opt(config.workspace_tools.take()).map_err(configuration)?;
    #[cfg(nanocode_gates_only)]
    if config.workspace.is_some() {
        return Err(configuration(
            "this module runs Claude gate-log sessions without workspace tools",
        ));
    }
    #[cfg(not(nanocode_gates_only))]
    let workspace_tools = |family: Provider| {
        workspace_tools_selection
            .as_ref()
            .and_then(|selection| selection.get(family))
            .unwrap_or(WorkspaceTools::All)
    };
    let selected = |family: Provider| -> Result<Tools, Opening> {
        #[cfg(not(nanocode_gates_only))]
        let base = match config.workspace.as_deref() {
            Some(root) => build_workspace_tools(root, workspace_tools(family), family)?,
            None => Tools::builder()
                .without_defaults()
                .build()
                .map_err(configuration)?,
        };
        #[cfg(nanocode_gates_only)]
        let base = Tools::builder()
            .without_defaults()
            .build()
            .map_err(configuration)?;
        #[cfg(not(nanocode_gates_only))]
        let tools = base
            .add_shared_tools(
                hands
                    .iter()
                    .filter(|_| !(claude_direct && matches!(family, Provider::Claude)))
                    .chain(shared.iter())
                    .cloned()
                    .chain(search(family))
                    .chain(image(family)),
            )
            .map_err(configuration)?;
        #[cfg(nanocode_gates_only)]
        let tools = base
            .add_shared_tools(shared.iter().cloned().chain(search(family)).chain(image(family)))
            .map_err(configuration)?;
        #[cfg(not(nanocode_gates_only))]
        if placement || local {
            return attach_code_mode_tools(
                tools,
                &executors,
                local,
                config.hands,
                config.workspace.is_some(),
            );
        }
        Ok(tools)
    };
    let gated = |tools: Tools,
                 settings: nanocode::tool_contract::ToolSettings,
                 family: Provider,
                 extract: &dyn Fn(Vec<String>) -> Option<Arc<dyn nanocode::gates::Extract>>| {
        #[cfg(feature = "full")]
        let own = matches!(
            (family, config.provider),
            (Provider::Claude, Provider::Claude)
                | (Provider::Codex, Provider::Codex)
                | (Provider::Antigravity, Provider::Antigravity)
                | (Provider::Pi, Provider::Pi)
        );
        #[cfg(not(feature = "full"))]
        let own = matches!((family, config.provider), (Provider::Claude, Provider::Claude));
        if own {
            let Log::Gates(gates) = log.as_ref();
            let names = gates::CODE_MODE_TOOLS
                .iter()
                .filter(|_| local || placement)
                .map(|name| (*name).to_owned())
                .chain(
                    tools
                        .registered_tools()
                        .map(|tool| tool.definition().name().to_owned()),
                )
                .collect();
            let extract = extract(names)
                .ok_or_else(|| configuration("this model's harness reads no gate log output"))?;
            gates.extract(extract).map_err(configuration)?;
        }
            let builder = tools
                .into_builder()
                .effect_gate(log.gate())
                .tool_settings(settings);
            match config.cell_yield_ms {
                Some(after) => builder.cell_yield(Duration::from_millis(after)),
                None => builder,
            }
            .build()
            .map_err(configuration)
        };
    let mut builder = Nanocode::builder();
    if BLOB_THRESHOLD.get().is_some() {
        builder = builder.images(
            nanocode::ImageHistory::default().with_blob_store(Arc::new(store::WorkerBlobs)),
        );
    }
    #[cfg(feature = "full")]
    if let Some(harness) = antigravity {
        let tools = gated(
            selected(Provider::Antigravity)?,
            nanocode::tool_contract::ToolSettings::DEFAULT,
            Provider::Antigravity,
            &|names| nanocode::RuntimeBackend::gate_extract(&harness, names),
        )?;
        builder = builder.google(harness).tools(tools);
    }
    #[cfg(feature = "full")]
    if let Some(root) = pi_endpoint {
        use nanocode::pi::PiBuilder;
        let is_claude_model = matches!(
            nanocode::pi::ProviderKind::for_model(model.as_str()),
            nanocode::pi::ProviderKind::Anthropic
        );
        let claude_url = if is_claude_model && !root.endpoint.trim().is_empty() {
            root.endpoint.clone()
        } else if root.subscription {
            "https://api.anthropic.com/v1/messages?beta=true".to_owned()
        } else {
            "https://api.anthropic.com/v1/messages".to_owned()
        };
        let pi_http = nanocode::claude::transport::HttpClient::new(
            nanocode::claude::transport::SenderTransport(transport::WorkerTransport::CLAUDE),
        );
        let mut pi_claude = nanocode::ClaudeClient::with_auth_headers(
            pi_http,
            claude_url,
            nanocode_http::header::HeaderMap::new(),
        );
        if root.subscription {
            pi_claude = pi_claude.subscription_compatibility();
        }
        let openai_url = if !is_claude_model && !root.endpoint.trim().is_empty() {
            root.endpoint.clone()
        } else if root.subscription {
            nanocode::pi::DEFAULT_CODEX_BASE_URL.to_owned()
        } else {
            nanocode::pi::DEFAULT_OPENAI_BASE_URL.to_owned()
        };
        let mut harness = nanocode::pi::PiHarness::new()
            .claude(pi_claude)
            .claude_subscription(root.subscription)
            .openai(nanocode::pi::OpenAiEndpoint {
                base_url: openai_url,
                api_key: None,
                subscription: root.subscription,
                model_prefix: None,
            })
            .sender(Arc::new(transport::WorkerTransport::CODEX))
            .auto_compact_window_tokens(config.auto_compact_window_tokens);
        if let Some(max_tokens) = root.max_tokens {
            harness = harness.max_output_tokens(max_tokens);
        }
        if let Some(workspace_root) = config.workspace.as_deref() {
            harness = harness.workspace(workspace_root);
        }
        let application = instructions(root.instructions.as_deref());
        if !application.trim().is_empty() {
            harness = harness.instructions(application);
        }
        let tools = gated(
            selected(Provider::Pi)?,
            nanocode::tool_contract::ToolSettings::DEFAULT,
            Provider::Pi,
            &|names| nanocode::RuntimeBackend::gate_extract(&harness, names),
        )?;
        builder = builder.pi(harness.tools(tools));
    }
    if let Some((harness, _)) = claude {
        builder = builder.claude(harness.tools(gated(
            selected(Provider::Claude)?,
            nanocode::tool_contract::ToolSettings::DEFAULT,
            Provider::Claude,
            &|names| Some(Arc::new(nanocode::gates::ClaudeExtract::new(names))),
        )?));
    }
    #[cfg(feature = "full")]
    if let Some(harness) = codex {
        let hosted_search =
            codex_hosted_search && web_search.enabled(Provider::Codex) && !host_search[1];
        let tools = gated(
            selected(Provider::Codex)?,
            codex_options.tool_settings(),
            Provider::Codex,
            &|names| nanocode::RuntimeBackend::gate_extract(&harness, names),
        )?
        .into_builder()
        .web_search(hosted_search)
        .build()
        .map_err(configuration)?;
        builder = builder.openai(harness.tools(tools));
    }
    #[cfg(not(nanocode_gates_only))]
    {
    if !config.subagents.unwrap_or(true) {
        builder = builder.without_subagents();
    } else if config.remote_children {
        builder = builder.child_host(children::HostChildren);
    }
    }
    builder = builder
        .workspace(config.workspace.as_deref().unwrap_or("/"))
        .durability(store.clone());
    if let Some(budget) = MEMORY_BUDGET.with_borrow(Clone::clone) {
        builder = builder.memory_budget(budget);
    }
    #[cfg(not(nanocode_gates_only))]
    let hands = if config.remote || local || config.hands || !attached_hands.is_empty() {
        setup_executors(
            &executors,
            &hand_tools,
            &config.scope,
            &config.session_id,
            config.executor.as_deref(),
            config.workspace.as_deref(),
            config.prompt_hand.as_deref(),
            config.remote,
            local,
            config.hands,
            attached_hands,
            &log,
        )
        .await?
    } else {
        HashMap::new()
    };
    let session_instructions = instructions(config.instructions.as_deref());
    if !session_instructions.is_empty() {
        builder = builder.instructions(session_instructions);
    }
    let runtime = builder
        .build()
        .map_err(|error| configuration(format!("build runtime: {error}")))?;
    #[cfg(not(nanocode_gates_only))]
    let subagents = runtime.subagents().cloned();
    #[cfg(not(nanocode_gates_only))]
    let remote_children = runtime.remote_children().cloned();
    #[cfg(not(nanocode_gates_only))]
    {
        if let (Some(limit), Some(subagents)) = (config.max_resident_subagents, &subagents) {
            subagents.set_max_resident(limit);
        }
        if let (Some(limit), Some(subagents)) = (config.max_concurrent_subagents, &subagents) {
            subagents.set_max_concurrency(limit);
            subagents.set_queued_spawns(true);
        }
    }
    #[cfg(feature = "full")]
    {
        nanocode_code_mode::code_mode::set_snapshot_store(Some(Arc::new(bridge::HostSnapshots)));
        if let Some(checks) = config.cell_interrupt_checks {
            nanocode_code_mode::code_mode::set_interrupt_checks(checks);
        }
        if let Some(bytes) = config.cell_memory_bytes {
            nanocode_code_mode::code_mode::set_cell_memory(bytes);
        }
    }
    #[cfg(not(nanocode_gates_only))]
    {
        if config.subagent_budgets
            && let Some(subagents) = &subagents
        {
            subagents.update_spawn_policy(|policy| policy.budgets = true);
        }
        if let (Some(models), Some(subagents)) = (subagent_models, &subagents) {
            subagents.update_spawn_policy(|policy| policy.models = Some(models.clone()));
        }
    }
    #[cfg(not(nanocode_gates_only))]
    let host = Arc::new(events::WorkerInbox::new(
        config.runtime_id,
        config.started_ms,
        executors.clone(),
        config.live_deltas,
    ));
    #[cfg(nanocode_gates_only)]
    let host = Arc::new(events::WorkerInbox::new(
        config.runtime_id,
        config.started_ms,
        config.live_deltas,
    ));
    let child_lineage: Option<nanocode::Lineage> =
        parse_raw_opt(config.child_lineage.take()).map_err(configuration)?;
    let mut record = SessionRecord::root(&config.session_id, model.clone(), None);
    CHILD.set(child_lineage.is_some());
    if let Some(lineage) = child_lineage {
        record.lineage = lineage;
    }
    record.initial =
        (thinking.is_some() || config.service_tier.is_some()).then(|| InitialSettings {
            thinking: thinking.unwrap_or_else(|| model.default_thinking()),
            service_tier: config.service_tier.unwrap_or_default(),
        });
    let Log::Gates(gates) = log.as_ref();
    gates
        .open(&config.session_id)
        .await
        .map_err(|error| Opening::Failed(error.to_string()))?;
    #[cfg(not(nanocode_gates_only))]
    let direct_without_subagents = !CHILD.get()
        && match config.provider {
            Provider::Codex => false,
            Provider::Claude => {
                matches!(config.claude_orchestration, ClaudeOrchestration::Direct)
                    && !(config.remote || local)
            }
            Provider::Antigravity | Provider::Pi => false,
        };
    #[cfg(not(nanocode_gates_only))]
    let subagent_facts: Option<SubagentFacts> =
        parse_raw_opt(config.subagent_facts.take()).map_err(configuration)?;
    #[cfg(not(nanocode_gates_only))]
    let reopen = match (subagent_facts, &subagents) {
        (Some(mode), Some(subagents)) if !direct_without_subagents => {
            subagents.keep_facts(
                &config.session_id,
                nanocode::gates::gate_children(gates.facts()),
            );
            Some((subagents.clone(), matches!(mode, SubagentFacts::Resume)))
        }
        (Some(_) | None, _) => None,
    };
    match TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        host,
        coalesce,
    )
    .await
    {
        Ok((inbox, pump)) => {
            bridge::spawn(pump);
            #[cfg(not(nanocode_gates_only))]
            if let Some((subagents, resume)) = reopen {
                subagents
                    .reopen_facts(&config.session_id, resume)
                    .await
                    .map_err(|error| Opening::Failed(error.to_string()))?;
            }
            Ok(Session {
                activity: Cell::new(Activity::Idle),
                #[cfg(not(nanocode_gates_only))]
                executors,
                #[cfg(not(nanocode_gates_only))]
                hand_tools,
                #[cfg(not(nanocode_gates_only))]
                hands: RefCell::new(hands),
                inbox,
                #[cfg(not(nanocode_gates_only))]
                mcp_unavailable,
                model,
                scope: config.scope,
                #[cfg(not(nanocode_gates_only))]
                remote_children,
                store,
                #[cfg(not(nanocode_gates_only))]
                subagents,
            })
        }
        Err(error) => {
            let _ = runtime.shutdown().await;
            Err(match error {
                InboxError::Agent(NanocodeError::InvalidRequest(_)) => {
                    Opening::Configuration(error.to_string())
                }
                error => Opening::Failed(error.to_string()),
            })
        }
    }
}

#[cfg(not(nanocode_gates_only))]
struct Migrating {
    code_mode: bool,
    merge: bool,
    provider: Provider,
    placement: bool,
    remerge: bool,
    unfinished: bool,
    workspace: Option<String>,
}

#[cfg(feature = "full")]
struct MigrationExtract(Arc<dyn nanocode::gates::Extract>);

#[cfg(feature = "full")]
impl nanocode::gates::Extract for MigrationExtract {
    fn blocks(&self, response: &RawValue) -> Result<nanocode::gates::Extracted, String> {
        self.0.blocks(response)
    }

    fn response(&self, blocks: &[nanocode::gates::log::Block]) -> Result<Box<RawValue>, String> {
        self.0.response(blocks)
    }

    fn intended(
        &self,
        blocks: &[nanocode::gates::log::Block],
        block: usize,
    ) -> Option<nanocode::gates::Intended> {
        self.0.intended(blocks, block)
    }

    fn native(
        &self,
        blocks: &[nanocode::gates::log::Block],
        block: usize,
    ) -> Option<nanocode::gates::Used> {
        self.0.native(blocks, block)
    }

    fn tools(&self) -> Option<&[String]> {
        self.0.tools()
    }

    fn unlisted(
        &self,
        id: &str,
        tool: &str,
        input: &[u8],
    ) -> Result<nanocode::gates::log::Block, String> {
        self.0.unlisted(id, tool, input)
    }
}

#[cfg(feature = "full")]
const CLEARED: &str = "[Old tool result content cleared]";

#[cfg(feature = "full")]
fn uncleared(decision: &serde_json::Value) -> Option<serde_json::Value> {
    let splice = &decision["splice"];
    let messages = splice["messages"].as_array()?;
    let from = splice["from"].as_u64()?;
    let to = splice["to"].as_u64()?;
    let last = messages.iter().rposition(|message| {
        message["content"].as_array().is_some_and(|blocks| {
            blocks
                .iter()
                .any(|block| block["type"] == "tool_result" && block["content"] == CLEARED)
        })
    })?;
    let start = from + u64::try_from(last).ok()? + 1;
    (start <= to)
        .then(|| json!({"splice": {"from": start, "to": to, "messages": messages[last + 1..]}}))
}

#[cfg(feature = "full")]
fn harnessed(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    kept: &[&str],
    workspace: Option<&str>,
) -> Result<Vec<(u64, nanocode_durability_core::StoredFact)>, String> {
    use nanocode_durability_core::{Decision, Fact, Input, InputKind, Marker, Value};

    let raw = |value: &serde_json::Value| serde_json::value::to_raw_value(value).map_err(text);
    let mut turn = String::new();
    let mut last_session_id: Option<String> = None;
    let mut last_item_id: Option<String> = None;
    let mut context = workspace.is_none();
    let mut harnessed = Vec::with_capacity(facts.len() + 1);
    for (seq, fact) in facts {
        match &fact {
            Fact::Input(input) => {
                turn.clone_from(&input.turn);
                last_session_id.clone_from(&input.session_id);
                last_item_id.clone_from(&input.item_id);
            }
            Fact::Marker(Marker::Status { turn: status, .. }) => turn.clone_from(status),
            _ => {}
        }
        let Fact::Decision(Decision::Backend(body)) = &fact else {
            harnessed.push((seq, fact));
            continue;
        };
        let decision: serde_json::Value = serde_json::from_str(body.get()).map_err(text)?;
        let tag = match &decision {
            serde_json::Value::String(tag) => tag.as_str(),
            serde_json::Value::Object(tagged) => tagged.keys().next().map_or("", String::as_str),
            _ => "",
        };
        if tag == "context" {
            context = true;
        }
        if kept.contains(&tag) {
            harnessed.push((seq, fact));
            continue;
        }
        let body = match uncleared(&decision) {
            Some(splice) => raw(&splice)?,
            None => body.clone(),
        };
        let item = (!context)
            .then(|| {
                decision["splice"]["items"].as_array()?.iter().find(|item| {
                    item["type"] == "message" && item["role"] == "user"
                })
            })
            .flatten()
            .cloned();
        harnessed.push((
            seq,
            Fact::Input(Input {
                turn: turn.clone(),
                kind: InputKind::Harness,
                value: Value::Inline(body),
                metadata: Value::Inline(raw(&serde_json::Value::Null)?),
                hand: None,
                first: None,
                item_id: last_item_id.clone(),
                session_id: last_session_id.clone(),            }),
        ));
        if let (Some(item), Some(workspace)) = (item, workspace) {
            context = true;
            harnessed.push((
                seq,
                Fact::Input(Input {
                    turn: turn.clone(),
                    kind: InputKind::Harness,
                    value: Value::Inline(raw(
                        &json!({"context": {"workspace": workspace, "item": item}}),
                    )?),
                    metadata: Value::Inline(raw(&serde_json::Value::Null)?),
                    hand: None,
                    first: None,
                    item_id: last_item_id.clone(),
                    session_id: last_session_id.clone(),                }),
            ));
        }
    }
    Ok(harnessed)
}

#[cfg(feature = "full")]
fn inline_blobs(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    blobs: &std::collections::BTreeMap<nanocode_durability_core::Digest, Box<RawValue>>,
) -> Result<Vec<(u64, nanocode_durability_core::StoredFact)>, String> {
    use nanocode_durability_core::{Digest, Fact, Marker, Value};

    let mut known: Vec<Digest> = Vec::new();
    let mut out = Vec::with_capacity(facts.len());
    for (seq, fact) in facts {
        if let Fact::Marker(Marker::Blob { digest, .. }) = &fact {
            known.push(*digest);
            continue;
        }
        let mapped = fact.try_map::<_, _, String>(
            |value| match value {
                Value::Inline(raw) => Ok(Value::Inline(raw.clone())),
                Value::Blob(blob) => {
                    let digest = known
                        .get(blob.index() as usize)
                        .ok_or_else(|| format!("blob ref {} out of bounds", blob.index()))?;
                    let raw = blobs
                        .get(digest)
                        .ok_or_else(|| format!("blob {} missing", blob.index()))?;
                    Ok(Value::Inline(raw.clone()))
                }
            },
            |decision| Ok(decision.clone()),
        )?;
        out.push((seq, mapped));
    }
    Ok(out)
}

#[cfg(feature = "full")]
fn uuidv7_millis(id: &str) -> Option<u64> {
    let bytes = id.as_bytes();
    if bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
        || bytes[14] != b'7'
        || !matches!(bytes[19], b'8' | b'9' | b'a' | b'b' | b'A' | b'B')
    {
        return None;
    }
    let hi = u64::from_str_radix(&id[0..8], 16).ok()?;
    let lo = u64::from_str_radix(&id[9..13], 16).ok()?;
    Some((hi << 16) | lo)
}

#[cfg(feature = "full")]
fn natural_cmp(left: &str, right: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    let a = left.as_bytes();
    let b = right.as_bytes();
    let mut i = 0;
    let mut j = 0;
    while i < a.len() && j < b.len() {
        if a[i].is_ascii_digit() && b[j].is_ascii_digit() {
            let a_start = i;
            while i < a.len() && a[i].is_ascii_digit() {
                i += 1;
            }
            let b_start = j;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            let a_trim = a[a_start..i]
                .iter()
                .position(|byte| *byte != b'0')
                .map_or(&a[i..i], |pos| &a[a_start + pos..i]);
            let b_trim = b[b_start..j]
                .iter()
                .position(|byte| *byte != b'0')
                .map_or(&b[j..j], |pos| &b[b_start + pos..j]);
            let ord = a_trim
                .len()
                .cmp(&b_trim.len())
                .then_with(|| a_trim.cmp(b_trim))
                .then_with(|| (i - a_start).cmp(&(j - b_start)));
            if ord != Ordering::Equal {
                return ord;
            }
        } else {
            let ord = a[i].cmp(&b[j]);
            if ord != Ordering::Equal {
                return ord;
            }
            i += 1;
            j += 1;
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(feature = "full")]
struct TurnChunk {
    turn: String,
    at: Option<u64>,
    facts: Vec<nanocode_durability_core::StoredFact>,
    messages: u64,
}

#[cfg(feature = "full")]
fn is_template_fact(fact: &nanocode_durability_core::StoredFact) -> bool {
    use nanocode_durability_core::{Decision, Fact};

    let Fact::Decision(Decision::Backend(body)) = fact else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body.get()) else {
        return false;
    };
    let tag = match &value {
        serde_json::Value::String(tag) => tag.as_str(),
        serde_json::Value::Object(tagged) => tagged.keys().next().map_or("", String::as_str),
        _ => "",
    };
    matches!(tag, "template" | "rendering" | "render")
}

#[cfg(feature = "full")]
fn count_turn_messages(facts: &[nanocode_durability_core::StoredFact]) -> u64 {
    use nanocode_durability_core::{Fact, Input, InputKind, Value};

    let mut count = 0u64;
    let mut in_results = false;
    for fact in facts {
        let is_result = matches!(fact, Fact::EffectResult(_));
        if in_results && !is_result {
            count += 1;
            in_results = false;
        }
        match fact {
            Fact::EffectResult(_) => in_results = true,
            Fact::ModelOut(_) => count += 1,
            Fact::Input(Input {
                kind: InputKind::Harness,
                value: Value::Inline(raw),
                ..
            }) => {
                if let Ok(serde_json::Value::Object(map)) =
                    serde_json::from_str::<serde_json::Value>(raw.get())
                {
                    if map.contains_key("admitted")
                        || map.contains_key("admit")
                        || map.contains_key("message")
                    {
                        count += 1;
                    } else if let Some(splice) = map.get("splice") {
                        let from = splice["from"].as_u64().unwrap_or(0);
                        let to = splice["to"].as_u64().unwrap_or(from);
                        let added = splice["messages"]
                            .as_array()
                            .map_or(0, |items| items.len() as u64);
                        count = count.saturating_sub(to.saturating_sub(from)).saturating_add(added);
                    }
                }
            }
            _ => {}
        }
    }
    if in_results {
        count += 1;
    }
    count
}

#[cfg(feature = "full")]
fn shift_splice(
    fact: nanocode_durability_core::StoredFact,
    min_from: u64,
    delta: u64,
) -> Result<nanocode_durability_core::StoredFact, String> {
    use nanocode_durability_core::{Fact, InputKind, Value};

    if delta == 0 {
        return Ok(fact);
    }
    let Fact::Input(mut input) = fact else {
        return Ok(fact);
    };
    if input.kind != InputKind::Harness {
        return Ok(Fact::Input(input));
    }
    let Value::Inline(raw) = &input.value else {
        return Ok(Fact::Input(input));
    };
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(raw.get()) else {
        return Ok(Fact::Input(input));
    };
    let Some(splice) = value.get_mut("splice").and_then(serde_json::Value::as_object_mut) else {
        return Ok(Fact::Input(input));
    };
    let Some(from) = splice.get("from").and_then(serde_json::Value::as_u64) else {
        return Ok(Fact::Input(input));
    };
    let Some(to) = splice.get("to").and_then(serde_json::Value::as_u64) else {
        return Ok(Fact::Input(input));
    };
    if from >= min_from {
        splice.insert("from".to_owned(), json!(from + delta));
        splice.insert("to".to_owned(), json!(to + delta));
        input.value = Value::Inline(serde_json::value::to_raw_value(&value).map_err(text)?);
    }
    Ok(Fact::Input(input))
}

#[cfg(feature = "full")]
fn group_turns(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    turn_times: &std::collections::BTreeMap<String, u64>,
) -> (Vec<nanocode_durability_core::StoredFact>, Vec<TurnChunk>) {
    use nanocode_durability_core::{Decision, Fact, Marker, TurnStatus};

    let mut preamble = Vec::new();
    let mut pending = Vec::new();
    let mut turns: Vec<TurnChunk> = Vec::new();
    let mut current: Option<usize> = None;

    for (_, mut fact) in facts {
        if let Fact::Input(input) = &mut fact {
            input.first = None;
        }
        let named = match &fact {
            Fact::Input(input) => Some(input.turn.as_str()),
            Fact::ModelOut(out) => Some(out.turn.as_str()),
            Fact::Intent(intent) => intent.turn.as_deref(),
            Fact::Marker(Marker::Status { turn, .. } | Marker::Recovery { turn, .. }) => {
                Some(turn.as_str())
            }
            _ => None,
        };
        if let Some(turn_id) = named {
            let index = match current {
                Some(idx) if turns[idx].turn == turn_id => idx,
                _ => match turns.iter().position(|chunk| chunk.turn == turn_id) {
                    Some(idx) => idx,
                    None => {
                        let at = turn_times.get(turn_id).copied().or_else(|| uuidv7_millis(turn_id));
                        let mut chunk_facts = Vec::new();
                        if turns.is_empty() {
                            preamble.append(&mut pending);
                        } else {
                            chunk_facts.append(&mut pending);
                        }
                        turns.push(TurnChunk {
                            turn: turn_id.to_owned(),
                            at,
                            facts: chunk_facts,
                            messages: 0,
                        });
                        turns.len() - 1
                    }
                },
            };
            current = Some(index);
            let finished = matches!(
                &fact,
                Fact::Marker(Marker::Status {
                    status: TurnStatus::Finished { .. },
                    ..
                })
            );
            turns[index].facts.push(fact);
            if finished {
                current = None;
            }
        } else if let Some(idx) = current {
            if let Fact::Decision(Decision::Time { unix_millis }) = &fact {
                turns[idx].at = Some(turns[idx].at.map_or(*unix_millis, |cur| cur.min(*unix_millis)));
            }
            turns[idx].facts.push(fact);
        } else {
            pending.push(fact);
        }
    }
    if !pending.is_empty() {
        if let Some(last) = turns.last_mut() {
            last.facts.append(&mut pending);
        } else {
            preamble.append(&mut pending);
        }
    }
    for chunk in &mut turns {
        chunk.messages = count_turn_messages(&chunk.facts);
    }
    (preamble, turns)
}

#[cfg(feature = "full")]
fn split_index(
    log_turns: &[TurnChunk],
    gate_only: &[TurnChunk],
    last_overlap_in_log: Option<usize>,
    gate_window: Option<(u64, u64)>,
) -> usize {
    use std::cmp::Ordering;

    if let Some(idx) = last_overlap_in_log {
        return idx + 1;
    }
    let first_gate = &gate_only[0];
    let last_gate = &gate_only[gate_only.len() - 1];
    let gate_start = first_gate.at.or_else(|| gate_window.map(|(created, _)| created));
    let gate_end = last_gate.at.or_else(|| gate_window.map(|(_, updated)| updated));

    let resolve_ids = |lo: usize, hi: usize| -> Option<usize> {
        let slice = &log_turns[lo..hi];
        let monotonic = slice
            .windows(2)
            .all(|pair| natural_cmp(&pair[0].turn, &pair[1].turn) == Ordering::Less);
        if !monotonic {
            return None;
        }
        Some(
            lo + slice
                .iter()
                .position(|chunk| natural_cmp(&chunk.turn, &first_gate.turn) == Ordering::Greater)
                .unwrap_or(slice.len()),
        )
    };

    if let (Some(start), Some(end)) = (gate_start, gate_end)
        && log_turns.iter().all(|chunk| chunk.at.is_some())
    {
        let pre_end = log_turns
            .iter()
            .take_while(|chunk| chunk.at.unwrap_or(0) < start)
            .count();
        let post_start = pre_end
            + log_turns[pre_end..]
                .iter()
                .position(|chunk| chunk.at.unwrap_or(0) > end)
                .unwrap_or(log_turns.len() - pre_end);
        if pre_end == post_start {
            return pre_end;
        }
        if let Some(at) = resolve_ids(pre_end, post_start) {
            return at;
        }
        if start < end {
            let boundary = pre_end
                + log_turns[pre_end..post_start]
                    .iter()
                    .take_while(|chunk| chunk.at.unwrap_or(0) <= start)
                    .count();
            return boundary;
        }
        return post_start;
    }

    resolve_ids(0, log_turns.len()).unwrap_or(log_turns.len())
}

#[cfg(feature = "full")]
fn merge_turns(
    mut log_preamble: Vec<nanocode_durability_core::StoredFact>,
    mut log_turns: Vec<TurnChunk>,
    gate_preamble: Vec<nanocode_durability_core::StoredFact>,
    gate_turns: Vec<TurnChunk>,
    gate_window: Option<(u64, u64)>,
) -> Result<Vec<(u64, nanocode_durability_core::StoredFact)>, String> {
    use std::collections::HashSet;

    let log_ids: HashSet<String> = log_turns.iter().map(|chunk| chunk.turn.clone()).collect();
    let mut last_overlap_in_log: Option<usize> = None;
    let mut gate_overlap_before = 0u64;
    let mut seen_gate_only = false;
    let mut gate_only = Vec::new();

    for chunk in gate_turns {
        if log_ids.contains(&chunk.turn) {
            if !seen_gate_only {
                if let Some(idx) = log_turns.iter().position(|held| held.turn == chunk.turn) {
                    last_overlap_in_log = Some(last_overlap_in_log.map_or(idx, |prev| prev.max(idx)));
                }
                gate_overlap_before += chunk.messages;
            }
        } else {
            seen_gate_only = true;
            gate_only.push(chunk);
        }
    }

    let earliest_template = log_preamble
        .iter()
        .chain(gate_preamble.iter())
        .chain(log_turns.iter().flat_map(|chunk| chunk.facts.iter()))
        .chain(gate_only.iter().flat_map(|chunk| chunk.facts.iter()))
        .find(|fact| is_template_fact(fact))
        .cloned();

    let mut ordered: Vec<TurnChunk> = Vec::with_capacity(log_turns.len() + gate_only.len());
    if gate_only.is_empty() {
        ordered = log_turns;
    } else if log_turns.is_empty() {
        log_preamble = gate_preamble;
        ordered = gate_only;
    } else {
        let at = split_index(&log_turns, &gate_only, last_overlap_in_log, gate_window);
        let post_turns = log_turns.split_off(at);
        let pre_messages: u64 = log_turns.iter().map(|chunk| chunk.messages).sum();
        let gate_messages: u64 = gate_only.iter().map(|chunk| chunk.messages).sum();
        let gate_shift = pre_messages.saturating_sub(gate_overlap_before);

        ordered.extend(log_turns);
        for mut chunk in gate_only {
            if gate_shift > 0 {
                chunk.facts = chunk
                    .facts
                    .into_iter()
                    .map(|fact| shift_splice(fact, 0, gate_shift))
                    .collect::<Result<Vec<_>, _>>()?;
            }
            ordered.push(chunk);
        }
        for mut chunk in post_turns {
            if gate_messages > 0 {
                chunk.facts = chunk
                    .facts
                    .into_iter()
                    .map(|fact| shift_splice(fact, pre_messages, gate_messages))
                    .collect::<Result<Vec<_>, _>>()?;
            }
            ordered.push(chunk);
        }
    }

    let has_initial_template = log_preamble.iter().any(is_template_fact)
        || ordered
            .first()
            .is_some_and(|chunk| chunk.facts.iter().any(is_template_fact));
    if !has_initial_template
        && let Some(template) = earliest_template
    {
        log_preamble.insert(0, template);
    }

    let mut merged = Vec::new();
    let mut seq = 1u64;
    for fact in log_preamble {
        merged.push((seq, fact));
        seq += 1;
    }
    for chunk in ordered {
        for fact in chunk.facts {
            merged.push((seq, fact));
            seq += 1;
        }
    }
    Ok(merged)
}

#[cfg(feature = "full")]
const REMERGE_BACKUP: [&str; 7] = [
    "CREATE TABLE IF NOT EXISTS mws_spill (gate INTEGER NOT NULL, piece INTEGER NOT NULL, body BLOB NOT NULL, PRIMARY KEY (gate, piece)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS mws_gate_remerge (id INTEGER PRIMARY KEY, body BLOB NOT NULL, chunks BLOB)",
    "INSERT OR IGNORE INTO mws_gate_remerge (id, body, chunks) SELECT id, body, chunks FROM mws_gate",
    "CREATE TABLE IF NOT EXISTS mws_root_remerge (session INTEGER PRIMARY KEY, slot INTEGER NOT NULL, root INTEGER NOT NULL, id TEXT NOT NULL)",
    "INSERT OR IGNORE INTO mws_root_remerge (session, slot, root, id) SELECT session, slot, root, id FROM mws_root",
    "CREATE TABLE IF NOT EXISTS mws_spill_remerge (gate INTEGER NOT NULL, piece INTEGER NOT NULL, body BLOB NOT NULL, PRIMARY KEY (gate, piece)) WITHOUT ROWID",
    "INSERT OR IGNORE INTO mws_spill_remerge (gate, piece, body) SELECT gate, piece, body FROM mws_spill",
];

#[cfg(feature = "full")]
fn finished_turn(chunk: &TurnChunk) -> bool {
    use nanocode_durability_core::{Fact, Marker, TurnStatus};

    chunk.facts.iter().any(|fact| {
        matches!(
            fact,
            Fact::Marker(Marker::Status {
                status: TurnStatus::Finished { .. },
                ..
            })
        )
    })
}

#[cfg(feature = "full")]
struct Stranded {
    moved: Vec<TurnChunk>,
    requeued: Vec<Value>,
}

#[cfg(feature = "full")]
fn prompted(chunk: &TurnChunk) -> bool {
    use nanocode_durability_core::{Fact, Input, InputKind};

    chunk.facts.iter().all(|fact| match fact {
        Fact::Input(Input { kind, .. }) => matches!(kind, InputKind::Prompt | InputKind::Harness),
        Fact::EffectResult(_) | Fact::Intent(_) | Fact::ModelOut(_) => false,
        Fact::Base(_) | Fact::Decision(_) | Fact::Marker(_) => true,
    })
}

#[cfg(feature = "full")]
fn requeue(chunk: &TurnChunk) -> Result<Value, String> {
    use nanocode_durability_core::{Fact, Input, InputKind, Value as Stored};

    chunk
        .facts
        .iter()
        .find_map(|fact| match fact {
            Fact::Input(Input {
                kind: InputKind::Prompt,
                value: Stored::Inline(raw),
                hand,
                ..
            }) => serde_json::from_str::<Value>(raw.get())
                .ok()
                .and_then(|value| nanocode_durability_core::prompt_text(&value))
                .map(|prompt| json!({"hand": hand, "prompt": prompt, "request_id": chunk.turn})),
            _ => None,
        })
        .ok_or_else(|| format!("turn {} holds no prompt text to queue again", chunk.turn))
}

#[cfg(feature = "full")]
fn stranded(
    log_turns: &mut Vec<TurnChunk>,
    gate_turns: &mut Vec<TurnChunk>,
) -> Result<Stranded, String> {
    let gate_only = |chunk: &TurnChunk, log_turns: &[TurnChunk]| {
        log_turns.iter().all(|log| log.turn != chunk.turn)
    };
    let mut moved = Vec::new();
    if !gate_turns.iter().any(|chunk| gate_only(chunk, log_turns)) {
        return Ok(Stranded {
            moved,
            requeued: Vec::new(),
        });
    }
    while log_turns.last().is_some_and(|chunk| !finished_turn(chunk)) {
        moved.extend(log_turns.pop());
    }
    moved.reverse();
    if let Some(chunk) = log_turns.iter().find(|chunk| !finished_turn(chunk)) {
        return Err(format!(
            "turn log re-merge found unfinished turn {} before a finished turn log turn",
            chunk.turn
        ));
    }
    if moved.is_empty() {
        return Ok(Stranded {
            moved,
            requeued: Vec::new(),
        });
    }
    let start: u64 = log_turns.iter().map(|chunk| chunk.messages).sum();
    let rewrites = moved
        .iter()
        .flat_map(|chunk| chunk.facts.iter())
        .filter_map(splice_from)
        .any(|from| from < start);
    let open = gate_turns
        .last()
        .filter(|chunk| !finished_turn(chunk) && gate_only(chunk, log_turns));
    let queued: Vec<TurnChunk> = match open {
        Some(chunk) if prompted(chunk) && !rewrites => gate_turns.pop().into_iter().collect(),
        Some(_) => std::mem::take(&mut moved),
        None if rewrites => std::mem::take(&mut moved),
        None => Vec::new(),
    };
    Ok(Stranded {
        moved,
        requeued: queued.iter().map(requeue).collect::<Result<_, _>>()?,
    })
}

#[cfg(feature = "full")]
fn causal_results(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
) -> Vec<(u64, nanocode_durability_core::StoredFact)> {
    use nanocode_durability_core::{BlockRef, Fact, IntentTarget};

    let outputs: Vec<u64> = facts
        .iter()
        .filter(|(_, fact)| matches!(fact, Fact::ModelOut(_)))
        .map(|(seq, _)| *seq)
        .collect();
    let answers = |fact: &nanocode_durability_core::StoredFact| match fact {
        Fact::Intent(intent) => match &intent.target {
            IntentTarget::ToolUse(BlockRef { model_out, .. }) if outputs.contains(model_out) => {
                Some(*model_out)
            }
            _ => None,
        },
        _ => None,
    };
    let (rounds, rest): (Vec<_>, Vec<_>) = facts
        .into_iter()
        .partition(|(_, fact)| answers(fact).is_some());
    let called: Vec<String> = rounds
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Intent(intent) => Some(intent.call_id.clone()),
            _ => None,
        })
        .collect();
    let (mut results, rest): (Vec<_>, Vec<_>) = rest.into_iter().partition(
        |(_, fact)| matches!(fact, Fact::EffectResult(result) if called.contains(&result.call_id)),
    );
    let mut ordered = Vec::with_capacity(rest.len() + rounds.len() + results.len());
    for (seq, fact) in rest {
        let output = matches!(fact, Fact::ModelOut(_)).then_some(seq);
        ordered.push((seq, fact));
        let Some(output) = output else {
            continue;
        };
        for intent in rounds
            .iter()
            .filter(|(_, fact)| answers(fact) == Some(output))
        {
            ordered.push(intent.clone());
        }
        for (_, fact) in rounds
            .iter()
            .filter(|(_, fact)| answers(fact) == Some(output))
        {
            let Fact::Intent(intent) = fact else {
                continue;
            };
            let (own, other): (Vec<_>, Vec<_>) = std::mem::take(&mut results).into_iter().partition(
                |(_, fact)| matches!(fact, Fact::EffectResult(result) if result.call_id == intent.call_id),
            );
            results = other;
            ordered.extend(own);
        }
    }
    ordered.extend(results);
    ordered
}

#[cfg(feature = "full")]
fn unknown_outcomes(
    facts: Vec<(u64, nanocode_durability_core::StoredFact)>,
    effects: &nanocode_turnlog::Effects,
) -> Result<Vec<(u64, nanocode_durability_core::StoredFact)>, String> {
    use nanocode_durability_core::{EffectResult, Fact, Marker, TurnStatus, Value};

    let finished: Vec<String> = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Marker(Marker::Status {
                turn,
                status: TurnStatus::Finished { .. },
            }) => Some(turn.clone()),
            _ => None,
        })
        .collect();
    let resulted: Vec<String> = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::EffectResult(result) => Some(result.call_id.clone()),
            _ => None,
        })
        .collect();
    let mut output = nanocode_tool_host::ToolOutput::text(nanocode::gates::UNKNOWN_OUTCOME);
    output.success = false;
    let unknown =
        serde_json::value::to_raw_value(&output.into_wire().map_err(text)?).map_err(text)?;

    let mut turn = String::new();
    let mut open: Vec<(String, String)> = Vec::new();
    let mut settled = Vec::with_capacity(facts.len());
    let mut facts = facts.into_iter().peekable();
    while let Some((seq, fact)) = facts.next() {
        match &fact {
            Fact::Input(input) => turn.clone_from(&input.turn),
            Fact::Intent(intent)
                if !finished.contains(intent.turn.as_ref().unwrap_or(&turn))
                    && !effects.of(&intent.tool).needs_row()
                    && !resulted.contains(&intent.call_id) =>
            {
                open.push((intent.call_id.clone(), intent.tool.clone()));
            }
            _ => {}
        }
        settled.push((seq, fact));
        let round = facts
            .peek()
            .is_some_and(|(_, next)| matches!(next, Fact::Intent(_) | Fact::EffectResult(_)));
        if !round {
            for (call_id, tool) in open.drain(..) {
                settled.push((
                    seq,
                    Fact::EffectResult(EffectResult {
                        call_id,
                        output: Value::Inline(unknown.clone()),
                        duration_ns: None,
                        status: Some("failed".to_owned()),
                        tool: Some(tool),
                        structured_result: None,
                    }),
                ));
            }
        }
    }
    Ok(settled)
}

#[cfg(feature = "full")]
fn resplice(
    fact: nanocode_durability_core::StoredFact,
    moved: &dyn Fn(u64) -> u64,
) -> Result<nanocode_durability_core::StoredFact, String> {
    use nanocode_durability_core::{Fact, InputKind, Value};

    let Fact::Input(mut input) = fact else {
        return Ok(fact);
    };
    if input.kind != InputKind::Harness {
        return Ok(Fact::Input(input));
    }
    let Value::Inline(raw) = &input.value else {
        return Ok(Fact::Input(input));
    };
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(raw.get()) else {
        return Ok(Fact::Input(input));
    };
    let Some(splice) = value
        .get_mut("splice")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return Ok(Fact::Input(input));
    };
    let (Some(from), Some(to)) = (
        splice.get("from").and_then(serde_json::Value::as_u64),
        splice.get("to").and_then(serde_json::Value::as_u64),
    ) else {
        return Ok(Fact::Input(input));
    };
    let at = moved(from);
    if at == from {
        return Ok(Fact::Input(input));
    }
    splice.insert("from".to_owned(), json!(at));
    splice.insert("to".to_owned(), json!(at + to.saturating_sub(from)));
    input.value = Value::Inline(serde_json::value::to_raw_value(&value).map_err(text)?);
    Ok(Fact::Input(input))
}

#[cfg(feature = "full")]
fn splice_from(fact: &nanocode_durability_core::StoredFact) -> Option<u64> {
    use nanocode_durability_core::{Fact, InputKind, Value};

    let Fact::Input(input) = fact else {
        return None;
    };
    let Value::Inline(raw) = &input.value else {
        return None;
    };
    if input.kind != InputKind::Harness {
        return None;
    }
    serde_json::from_str::<serde_json::Value>(raw.get())
        .ok()?
        .get("splice")?
        .get("from")?
        .as_u64()
}

#[cfg(feature = "full")]
fn starts(chunks: &[TurnChunk]) -> Vec<u64> {
    chunks
        .iter()
        .scan(0u64, |total, chunk| {
            let start = *total;
            *total += chunk.messages;
            Some(start)
        })
        .collect()
}

#[cfg(feature = "full")]
fn mapped(starts: &[u64], merged: &[u64], index: u64) -> u64 {
    match starts
        .partition_point(|start| *start <= index)
        .checked_sub(1)
    {
        Some(chunk) => merged[chunk] + (index - starts[chunk]),
        None => index,
    }
}

#[cfg(feature = "full")]
fn increasing(chunks: &[TurnChunk]) -> bool {
    chunks
        .windows(2)
        .all(|pair| natural_cmp(&pair[0].turn, &pair[1].turn) == std::cmp::Ordering::Less)
}

#[cfg(feature = "full")]
fn remerge_turns(
    mut log_preamble: Vec<nanocode_durability_core::StoredFact>,
    log_turns: Vec<TurnChunk>,
    gate_preamble: Vec<nanocode_durability_core::StoredFact>,
    gate_turns: Vec<TurnChunk>,
) -> Result<Vec<(u64, nanocode_durability_core::StoredFact)>, String> {
    use std::cmp::Ordering;
    use std::collections::BTreeMap;

    let held: BTreeMap<&str, usize> = log_turns
        .iter()
        .enumerate()
        .map(|(index, chunk)| (chunk.turn.as_str(), index))
        .collect();
    let anchors: Vec<Option<usize>> = gate_turns
        .iter()
        .map(|chunk| held.get(chunk.turn.as_str()).copied())
        .collect();
    let ordered = increasing(&log_turns) && increasing(&gate_turns);

    let mut upper = vec![log_turns.len(); gate_turns.len()];
    let mut next = log_turns.len();
    for index in (0..gate_turns.len()).rev() {
        upper[index] = next;
        if let Some(at) = anchors[index] {
            next = next.min(at);
        }
    }

    let log_starts = starts(&log_turns);
    let log_total: u64 = log_turns.iter().map(|chunk| chunk.messages).sum();
    let rewrites: Vec<Option<u64>> = log_turns
        .iter()
        .map(|chunk| chunk.facts.iter().filter_map(splice_from).min())
        .collect();
    let start = |slot: usize| log_starts.get(slot).copied().unwrap_or(log_total);

    let mut slots: Vec<Option<usize>> = vec![None; gate_turns.len()];
    let mut lower = 0usize;
    let mut previous = 0usize;
    for (index, chunk) in gate_turns.iter().enumerate() {
        if let Some(at) = anchors[index] {
            lower = lower.max(at + 1);
            continue;
        }
        let from = lower.max(previous);
        let span = &log_turns[from..upper[index].max(from)];
        let before = match chunk.at {
            Some(time) if span.iter().all(|turn| turn.at.is_some()) => span
                .iter()
                .take_while(|turn| turn.at.is_some_and(|at| at <= time))
                .count(),
            _ if ordered => span
                .iter()
                .take_while(|turn| natural_cmp(&turn.turn, &chunk.turn) == Ordering::Less)
                .count(),
            _ => span.len(),
        };
        previous = from + before;
        while let Some(rewritten) = (previous..log_turns.len())
            .rev()
            .find(|held| rewrites[*held].is_some_and(|at| at < start(previous)))
        {
            previous = rewritten + 1;
        }
        slots[index] = Some(previous);
    }

    let mut placed: Vec<Vec<usize>> = vec![Vec::new(); log_turns.len() + 1];
    for (index, slot) in slots.iter().enumerate() {
        if let Some(slot) = slot {
            placed[*slot].push(index);
        }
    }
    let gate_starts = starts(&gate_turns);
    let mut log_merged = vec![0u64; log_turns.len()];
    let mut gate_merged = vec![0u64; gate_turns.len()];
    let mut total = 0u64;
    for (slot, inserted) in placed.iter().enumerate() {
        for index in inserted {
            gate_merged[*index] = total;
            total += gate_turns[*index].messages;
        }
        if let Some(chunk) = log_turns.get(slot) {
            log_merged[slot] = total;
            total += chunk.messages;
        }
    }
    for (index, anchor) in anchors.iter().enumerate() {
        if let Some(at) = anchor {
            gate_merged[index] = log_merged[*at];
        }
    }

    let earliest_template = log_preamble
        .iter()
        .chain(gate_preamble.iter())
        .chain(log_turns.iter().flat_map(|chunk| chunk.facts.iter()))
        .chain(
            gate_turns
                .iter()
                .zip(anchors.iter())
                .filter(|(_, anchor)| anchor.is_none())
                .flat_map(|(chunk, _)| chunk.facts.iter()),
        )
        .find(|fact| is_template_fact(fact))
        .cloned();

    let from_log = |index: u64| mapped(&log_starts, &log_merged, index);
    let from_gate = |index: u64| mapped(&gate_starts, &gate_merged, index);
    let mut gate_turns: Vec<Option<TurnChunk>> = gate_turns.into_iter().map(Some).collect();
    let mut ordered: Vec<Vec<nanocode_durability_core::StoredFact>> =
        Vec::with_capacity(log_turns.len() + gate_turns.len());
    let mut log_turns = log_turns.into_iter();
    for inserted in placed {
        for index in inserted {
            let Some(chunk) = gate_turns[index].take() else {
                continue;
            };
            ordered.push(
                chunk
                    .facts
                    .into_iter()
                    .map(|fact| resplice(fact, &from_gate))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        if let Some(chunk) = log_turns.next() {
            ordered.push(
                chunk
                    .facts
                    .into_iter()
                    .map(|fact| resplice(fact, &from_log))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
    }

    let has_initial_template = log_preamble.iter().any(is_template_fact)
        || ordered
            .first()
            .is_some_and(|facts| facts.iter().any(is_template_fact));
    if !has_initial_template
        && let Some(template) = earliest_template
    {
        log_preamble.insert(0, template);
    }

    Ok(log_preamble
        .into_iter()
        .chain(ordered.into_iter().flatten())
        .enumerate()
        .map(|(index, fact)| (index as u64 + 1, fact))
        .collect())
}

#[cfg(feature = "full")]
fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(feature = "full")]
fn template_tool_names(body: &[u8]) -> Vec<String> {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Vec::new();
    };
    let tools = value
        .get("rendering")
        .and_then(|v| v.get("request"))
        .and_then(|v| v.get("tools"))
        .or_else(|| value.get("template").and_then(|v| v.get("request")).and_then(|v| v.get("tools")))
        .or_else(|| value.get("render").and_then(|v| v.get("tools")))
        .or_else(|| value.get("template").and_then(|v| v.get("tools")));
    let Some(items) = tools.and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    for item in items {
        if let Some(name) = item.get("name").and_then(serde_json::Value::as_str)
            && !names.iter().any(|known: &String| known == name)
        {
            names.push(name.to_owned());
        }
    }
    names
}

#[cfg(feature = "full")]
async fn migrate_onelog(
    scope: Option<String>,
    session_id: String,
    migrating: Migrating,
) -> Result<Value, String> {
    use nanocode::gates::{
        CodexExtract, Extract, GateConfig, GateFacts, Messages, Policy, Window,
        log::{AtRisk, Codec, GateStore, Session, SqlGates, ThinkingRetention},
        migrate,
    };
    use nanocode_durability_core::{
        Fact, Marker, Sql, SqlAccess, SqlStatement, StateSummary, StoredFact,
    };
    use nanocode_turnlog::legacy_read;
    use std::collections::BTreeMap;

    let migrated = store::log_migrated().await.map_err(text)?;
    let host: Arc<dyn legacy_read::LogHost> = Arc::new(legacy_read::SqlLog::new(
        Arc::new(store::WorkerStore::log()),
        &migrated,
    ));
    let log_scope = scope.as_deref().unwrap_or(&session_id);
    let (raw_facts, raw_blobs) =
        legacy_read::migration_facts(Arc::clone(&host), log_scope)
            .await
            .map_err(text)?;
    if raw_facts.is_empty() && !migrating.merge {
        return Ok(json!({"migrated": false, "reason": "no facts"}));
    }
    if let Some(digest) =
        nanocode_durability_core::referenced(raw_facts.iter().map(|(_, fact)| fact))
            .into_iter()
            .find(|digest| !raw_blobs.contains_key(digest))
    {
        return Err(nanocode_durability_core::FoldError::MissingBlob { digest }.to_string());
    }
    let extract = |names: Vec<String>| -> Result<Arc<dyn Extract>, String> {
        match migrating.provider {
            Provider::Claude => Ok(Arc::new(Messages::new(names))),
            Provider::Codex => Ok(Arc::new(CodexExtract::new(false, names))),
            _ => Err(format!(
                "session {session_id} runs a model whose turn log has no gate log migration"
            )),
        }
    };
    let effects = gates::CODE_MODE_TOOLS
        .iter()
        .fold(nanocode_turnlog::Effects::builtin(), |e, name| {
            e.declare(
                *name,
                if migrating.placement {
                    nanocode_turnlog::EffectClass::External
                } else {
                    nanocode_turnlog::EffectClass::None
                },
            )
        });
    struct MigrationTools(nanocode_turnlog::Effects);
    impl nanocode::gates::Tools for MigrationTools {
        fn effect(&self, tool: &str) -> nanocode_turnlog::EffectClass {
            self.0.of(tool)
        }
    }
    let harness_facts = |items: Vec<(u64, StoredFact)>| -> Result<Vec<(u64, StoredFact)>, String> {
        match migrating.provider {
            Provider::Codex => harnessed(
                items,
                &["template", "render"],
                Some(migrating.workspace.as_deref().unwrap_or("/")),
            ),
            _ => harnessed(items, &["template", "rendering", "compacted"], None),
        }
    };
    let mut requeued = Vec::new();
    let (facts, blobs) = if migrating.merge {
        let stored = host
            .scan(log_scope, 0, nanocode_turnlog::SCAN_END)
            .await
            .map_err(text)?;
        let decoded = legacy_read::rows(&stored).map_err(text)?;
        let mut log_turn_times: BTreeMap<String, u64> = BTreeMap::new();
        for row in &decoded {
            for record in row.records().map_err(text)? {
                if let nanocode_turnlog::Record::Event {
                    at,
                    turn: Some(turn),
                    ..
                } = record
                {
                    log_turn_times.entry(turn).or_insert(at);
                }
            }
        }
        let log_facts = harness_facts(causal_results(inline_blobs(raw_facts, &raw_blobs)?))?;

        let sql = store::WorkerStore::log();
        let has_root = sql
            .run(
                SqlAccess::Read,
                "merge_root_check",
                &[SqlStatement {
                    sql: "SELECT id FROM mws_root WHERE id = ?1 LIMIT 1",
                    params: vec![&session_id],
                }],
            )
            .await
            .map_err(text)?;
        if has_root.first().is_none_or(Vec::is_empty) {
            let min_rows = sql
                .run(
                    SqlAccess::Read,
                    "merge_gate_slot",
                    &[SqlStatement {
                        sql: "SELECT CAST(min(id) AS TEXT) FROM mws_gate",
                        params: vec![],
                    }],
                )
                .await
                .map_err(text)?;
            if let Some(Some(min_text)) = min_rows
                .first()
                .and_then(|rows| rows.first())
                .and_then(|row| row.first())
                && let Ok(min_id) = min_text.parse::<i64>()
            {
                let slot = min_id / (1_i64 << 32);
                let key = i64::from_ne_bytes(Session::new(&session_id).key().to_ne_bytes());
                let key_s = key.to_string();
                let slot_s = slot.to_string();
                sql.transaction(
                    "merge_root_synth",
                    &[SqlStatement {
                        sql: "INSERT OR IGNORE INTO mws_root (session, slot, root, id) VALUES (CAST(?1 AS INTEGER), CAST(?2 AS INTEGER), 0, ?3)",
                        params: vec![&key_s, &slot_s, &session_id],
                    }],
                )
                .await
                .map_err(text)?;
            }
        }

        let read_store: Arc<dyn GateStore + Send + Sync> =
            Arc::new(SqlGates::sole(Arc::new(store::GateWorker::log())).await.map_err(text)?);
        let gate_session = Session::new(&session_id);
        let mut gate_tool_names: Vec<String> = Vec::new();
        {
            let mut resume = nanocode::gates::log::Resume::new(gate_session.key());
            if let Ok(head) = read_store.live(&gate_session, &mut resume).await
                && let Ok(live) = resume.finish(head)
            {
                if let Some(names) = live.tools() {
                    gate_tool_names = names.to_vec();
                } else {
                    let mut seen_digests = Vec::new();
                    for entry in live.entries() {
                        if let nanocode::gates::log::Entry::Template(digest) = &entry.entry
                            && !seen_digests.contains(digest)
                        {
                            seen_digests.push(*digest);
                            if let Ok(Some(body)) = read_store.template(digest).await {
                                for name in template_tool_names(&body) {
                                    if !gate_tool_names.contains(&name) {
                                        gate_tool_names.push(name);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if (migrating.code_mode || migrating.placement)
            && !gate_tool_names
                .iter()
                .map(String::as_str)
                .take(gates::CODE_MODE_TOOLS.len())
                .eq(gates::CODE_MODE_TOOLS)
        {
            gate_tool_names.splice(0..0, gates::CODE_MODE_TOOLS.map(str::to_owned));
        }
        let gate_window = read_store
            .records()
            .await
            .ok()
            .and_then(|records| {
                records.into_iter().find(|(id, _)| id == &session_id).and_then(|(_, body)| {
                    let summary: Option<StateSummary> = serde_json::from_slice(&body).ok()?;
                    let summary = summary?;
                    let created = serde_json::from_str::<serde_json::Value>(&summary.value)
                        .ok()
                        .and_then(|value| value.get("created_at_ms")?.as_u64())
                        .unwrap_or(summary.updated_at_ms);
                    Some((created, summary.updated_at_ms))
                })
            });
        let read_facts = Arc::new(GateFacts::new(GateConfig {
            store: Arc::clone(&read_store),
            policy: Policy {
                codec: Codec::Plain,
                seen: Window::Turns(8),
                at_risk: AtRisk { max: None },
                thinking: ThinkingRetention::default(),
            },
            extract: extract(gate_tool_names)?,
            tools: Arc::new(MigrationTools(effects.clone())),
            workspace: None,
        }));
        let raw_gate_facts: Vec<(u64, StoredFact)> = read_facts
            .log(&session_id)
            .visit(|iter| {
                iter.cloned()
                    .enumerate()
                    .map(|(index, fact)| (index as u64 + 1, fact))
                    .collect()
            })
            .await
            .map_err(text)?;
        let gate_facts = harness_facts(raw_gate_facts)?;
        let (log_preamble, mut log_turns) = group_turns(log_facts, &log_turn_times);
        let (gate_preamble, mut gate_turns) = group_turns(gate_facts, &BTreeMap::new());
        let merged = if migrating.remerge {
            let open: Vec<&str> = log_turns
                .iter()
                .filter(|chunk| !finished_turn(chunk))
                .map(|chunk| chunk.turn.as_str())
                .collect();
            if !open.is_empty() && !migrating.unfinished {
                return Ok(json!({
                    "migrated": false,
                    "reason": "unfinished turns",
                    "unfinished": open,
                }));
            }
            let held = stranded(&mut log_turns, &mut gate_turns)?;
            requeued = held.requeued;
            let start: u64 = log_turns.iter().map(|chunk| chunk.messages).sum();
            let total = start
                + gate_turns
                    .iter()
                    .filter(|gate| log_turns.iter().all(|log| log.turn != gate.turn))
                    .map(|chunk| chunk.messages)
                    .sum::<u64>();
            let mut merged = remerge_turns(log_preamble, log_turns, gate_preamble, gate_turns)?;
            let moved = |index: u64| {
                if index >= start {
                    total + index - start
                } else {
                    index
                }
            };
            for fact in held.moved.into_iter().flat_map(|chunk| chunk.facts) {
                merged.push((merged.len() as u64 + 1, resplice(fact, &moved)?));
            }
            merged
        } else {
            merge_turns(log_preamble, log_turns, gate_preamble, gate_turns, gate_window)?
        };
        if merged.is_empty() {
            return Ok(json!({"migrated": false, "reason": "no facts"}));
        }
        (merged, BTreeMap::new())
    } else {
        let ordered = harness_facts(causal_results(inline_blobs(raw_facts, &raw_blobs)?))?;
        let (preamble, turns) = group_turns(ordered, &BTreeMap::new());
        let facts = preamble
            .into_iter()
            .chain(turns.into_iter().flat_map(|chunk| chunk.facts))
            .enumerate()
            .map(|(index, fact)| (index as u64 + 1, fact))
            .collect();
        (facts, BTreeMap::new())
    };
    let facts = unknown_outcomes(facts, &effects)?;
    let source_statuses = facts
        .iter()
        .filter(|(_, fact)| matches!(fact, Fact::Marker(Marker::Status { .. })))
        .count() as u64;
    let source_inputs = facts
        .iter()
        .filter(|(_, fact)| matches!(fact, Fact::Input(_)))
        .count() as u64;
    let source_count = facts.len() as u64;
    let source_turns: Vec<String> = {
        let mut turns = Vec::new();
        for (_, fact) in &facts {
            if let Fact::Input(input) = fact {
                if !turns.iter().any(|t: &String| *t == input.turn) {
                    turns.push(input.turn.clone());
                }
            }
        }
        turns
    };
    let tools_list = migrate::tool_names(&facts);
    let source_input_hashes: Vec<u64> = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Input(input) => {
                let bytes = match &input.value {
                    nanocode_durability_core::Value::Inline(json) => json.get().as_bytes(),
                    _ => return None,
                };
                Some(bytes.iter().fold(0xcbf29ce484222325u64, |h, b| {
                    (h ^ *b as u64).wrapping_mul(0x100000001b3)
                }))
            }
            _ => None,
        })
        .collect();
    let tools: Arc<dyn nanocode::gates::Tools> = Arc::new(MigrationTools(effects.clone()));
    let mut source_history = MigrationHistory::default();
    for (_, fact) in &facts {
        source_history.record(fact);
    }
    let (source_history, source_unfinished) = source_history.finish();
    if !source_unfinished.is_empty() && !migrating.unfinished && !migrating.remerge {
        return Ok(json!({
            "migrated": false,
            "reason": "unfinished turns",
            "unfinished": source_unfinished,
        }));
    }
    let listed = if nanocode::gates::log::formats::writable()
        >= nanocode::gates::log::formats::VERSION
    {
        tools_list
    } else {
        Vec::new()
    };
    let verify_extract = extract(listed.clone())?;
    if migrating.merge {
        let sql = store::WorkerStore::log();
        let mut snap_key = Vec::with_capacity(19 + session_id.len());
        snap_key.extend_from_slice(b"\0nanocode-snapshot\0");
        snap_key.extend_from_slice(session_id.as_bytes());
        let snap_hex = hex_encode(&snap_key);
        let mut statements = Vec::new();
        if migrating.remerge {
            statements.extend(REMERGE_BACKUP.map(|sql| SqlStatement { sql, params: vec![] }));
        }
        statements.extend([
            SqlStatement { sql: "DELETE FROM mws_gate", params: vec![] },
            SqlStatement { sql: "DELETE FROM mws_root", params: vec![] },
            SqlStatement { sql: "DELETE FROM mws_spill", params: vec![] },
            SqlStatement {
                sql: "DELETE FROM mws_template WHERE digest = unhex(?1)",
                params: vec![&snap_hex],
            },
        ]);
        sql.transaction("merge_clear_gates", &statements)
            .await
            .map_err(text)?;
        gates::reset_store();
    }
    let gate_store = gates::store().await.map_err(text)?;
    let result = match migrating.provider {
        Provider::Claude => {
            migrate::migrate_facts(facts, blobs, Arc::clone(&gate_store), &session_id, tools).await
        }
        _ => {
            migrate::write_facts(
                Arc::new(GateConfig {
                    store: Arc::clone(&gate_store),
                    policy: Policy {
                        codec: Codec::Plain,
                        seen: Window::Turns(8),
                        at_risk: AtRisk { max: None },
                        thinking: ThinkingRetention::default(),
                    },
                    extract: Arc::new(MigrationExtract(extract(listed.clone())?)),
                    tools,
                    workspace: None,
                }),
                &session_id,
                facts,
                blobs,
            )
            .await
        }
    }
    .map_err(text)?;
    if result.gates == 0 {
        return Err(format!(
            "migration of session {session_id} wrote 0 gate records from {} facts",
            result.facts
        ));
    }
    let verify_tools: Arc<dyn nanocode::gates::Tools> =
        Arc::new(MigrationTools(effects));
    let verify_facts = Arc::new(GateFacts::new(GateConfig {
        store: gate_store,
        policy: Policy {
            codec: Codec::Plain,
            seen: Window::Turns(8),
            at_risk: AtRisk { max: None },
            thinking: ThinkingRetention::default(),
        },
        extract: verify_extract,
        tools: verify_tools,
        workspace: None,
    }));
    let verify_log = verify_facts.log(&session_id);
    let (verified_count, verified_turns, verified_inputs, verified_statuses, replay_input_hashes, replay_history) =
        verify_log
            .visit(|iter| {
                let mut count = 0u64;
                let mut turns: Vec<String> = Vec::new();
                let mut inputs = 0u64;
                let mut statuses = 0u64;
                let mut hashes: Vec<u64> = Vec::new();
                let mut history = MigrationHistory::default();
                for fact in iter {
                    history.record(fact);
                    count += 1;
                    match fact {
                        Fact::Input(input) => {
                            inputs += 1;
                            if !turns.iter().any(|t| *t == input.turn) {
                                turns.push(input.turn.clone());
                            }
                            if let nanocode_durability_core::Value::Inline(json) = &input.value {
                                let bytes = json.get().as_bytes();
                                hashes.push(bytes.iter().fold(0xcbf29ce484222325u64, |h, b| {
                                    (h ^ *b as u64).wrapping_mul(0x100000001b3)
                                }));
                            }
                        }
                        Fact::Marker(Marker::Status { .. }) => statuses += 1,
                        _ => {}
                    }
                }
                (count, turns, inputs, statuses, hashes, history.finish().0)
            })
            .await
            .map_err(text)?;
    let running: Vec<String> = source_unfinished
        .iter()
        .map(|turn| format!("status {turn} running"))
        .collect();
    let source_history: Vec<String> = source_history
        .into_iter()
        .filter(|entry| !running.contains(entry))
        .collect();
    let resulted = |entry: &String| {
        entry
            .strip_prefix("result ")
            .and_then(|rest| rest.split(' ').next())
            .map(str::to_owned)
    };
    let replay_history: Vec<String> = replay_history
        .into_iter()
        .filter(|entry| {
            source_unfinished.is_empty()
                || resulted(entry).is_none_or(|call| {
                    source_history
                        .iter()
                        .any(|held| resulted(held).as_deref() == Some(call.as_str()))
                })
        })
        .collect();
    let inputs_match = source_input_hashes == replay_input_hashes;
    let mismatch = source_history
        .iter()
        .zip(replay_history.iter())
        .position(|(source, replay)| source != replay)
        .or((source_history.len() != replay_history.len())
            .then(|| source_history.len().min(replay_history.len())));
    let verified = verified_inputs == source_inputs && inputs_match && mismatch.is_none();
    if migrating.merge {
        gates::reset_store();
    }
    Ok(json!({
        "migrated": true,
        "merged": migrating.merge,
        "verified": verified,
        "inputs_match": inputs_match,
        "history": {
            "entries": source_history.len(),
            "mismatch": mismatch.map(|at| json!({
                "at": at,
                "source": source_history.get(at),
                "replay": replay_history.get(at),
            })),
        },
        "facts": result.facts,
        "gates": result.gates,
        "requeued": requeued,
        "source": {
            "facts": source_count,
            "turns": source_turns.len(),
            "inputs": source_inputs,
            "statuses": source_statuses,
        },
        "verified_counts": {
            "facts": verified_count,
            "turns": verified_turns.len(),
            "inputs": verified_inputs,
            "statuses": verified_statuses,
        },
    }))
}

#[cfg(feature = "full")]
#[derive(Default)]
struct MigrationHistory {
    entries: Vec<String>,
    statuses: Vec<(String, String)>,
    turns: Vec<String>,
}

#[cfg(feature = "full")]
impl MigrationHistory {
    fn record(&mut self, fact: &nanocode_durability_core::StoredFact) {
        use nanocode_durability_core::{Fact, Marker, TurnStatus, Value};

        let hashed = |value: &Value| match value {
            Value::Inline(json) => format!(
                "{:016x}",
                json.get().bytes().fold(0xcbf29ce484222325u64, |h, b| {
                    (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
                })
            ),
            Value::Blob(_) => "blob".to_owned(),
        };
        match fact {
            Fact::Input(input) => {
                if !self.turns.contains(&input.turn) {
                    self.turns.push(input.turn.clone());
                }
                self.entries.push(format!(
                    "input {} {:?} {}",
                    input.turn,
                    input.kind,
                    hashed(&input.value)
                ));
            }
            Fact::ModelOut(out) => self.entries.push(format!("model {}", out.turn)),
            Fact::Intent(intent) => self.entries.push(format!(
                "intent {} {} {}",
                intent.turn.as_deref().unwrap_or(""),
                intent.call_id,
                intent.tool
            )),
            Fact::EffectResult(result) => self.entries.push(format!(
                "result {} {}",
                result.call_id,
                hashed(&result.output)
            )),
            Fact::Marker(Marker::Status { turn, status }) => {
                let label = match status {
                    TurnStatus::Running => "running".to_owned(),
                    TurnStatus::Cancelling => "cancelling".to_owned(),
                    TurnStatus::Interrupted { .. } => "interrupted".to_owned(),
                    TurnStatus::Retrying { .. } => "retrying".to_owned(),
                    TurnStatus::Finished { outcome, .. } => format!("finished {outcome:?}"),
                };
                match self.statuses.iter_mut().find(|(seen, _)| seen == turn) {
                    Some(entry) => entry.1 = label,
                    None => self.statuses.push((turn.clone(), label)),
                }
            }
            Fact::Base(_) | Fact::Decision(_) | Fact::Marker(_) => {}
        }
    }

    fn finish(mut self) -> (Vec<String>, Vec<String>) {
        let unfinished = self
            .turns
            .iter()
            .filter(|turn| {
                !self
                    .statuses
                    .iter()
                    .any(|(seen, label)| seen == *turn && label.starts_with("finished"))
            })
            .cloned()
            .collect();
        for (turn, label) in self.statuses {
            self.entries.push(format!("status {turn} {label}"));
        }
        (self.entries, unfinished)
    }
}

// The migration reads the session's turn log, which only the full module
// links; a gates module refuses the session rather than open it without its
// history, and the full module migrates it on its next open.
#[cfg(all(not(feature = "full"), not(nanocode_gates_only)))]
async fn migrate_onelog(
    _scope: Option<String>,
    session_id: String,
    _migrating: Migrating,
) -> Result<Value, String> {
    Err(format!(
        "session {session_id} still holds a turn log (nanocode_log) with no gate log; \
         nanocode_wasm_gates.wasm does not migrate it, so open it once with nanocode_wasm.wasm"
    ))
}

async fn init(config: Box<RawValue>) -> Result<Value, String> {
    let config = match serde_json::from_str::<Configuration>(config.get()) {
        Ok(config) => config,
        Err(error) => {
            return Ok(
                json!({"rejected": {"error": format!("configuration: {error}"), "kind": "configuration"}}),
            );
        }
    };
    let admitted = PHASE.with_borrow_mut(|phase| {
        matches!(phase, Phase::Empty | Phase::Closed) && {
            *phase = Phase::Starting;
            true
        }
    });
    if !admitted {
        return Err("agent runtime is already initialized".into());
    }
    match open(config).await {
        Ok(session) => {
            #[cfg(not(nanocode_gates_only))]
            let summary = json!({
                "session_id": session.inbox.session_id(),
                "model": session.inbox.model(),
                "mcp_unavailable": session.mcp_unavailable,
                "attached_hands": session.hands.borrow().keys().collect::<Vec<_>>(),
            });
            #[cfg(nanocode_gates_only)]
            let summary = json!({
                "session_id": session.inbox.session_id(),
                "model": session.inbox.model(),
                "mcp_unavailable": [],
                "attached_hands": [],
            });
            let session = Rc::new(session);
            PHASE.set(Phase::Ready(Rc::clone(&session)));
            bridge::spawn(async move { session.inbox.deliver_completions().await });
            Ok(summary)
        }
        Err(Opening::Configuration(error)) => {
            PHASE.set(Phase::Closed);
            Ok(json!({"rejected": {"error": error, "kind": "configuration"}}))
        }
        Err(Opening::Failed(error)) => {
            PHASE.set(Phase::Closed);
            Err(error)
        }
    }
}

impl Session {
    #[cfg(not(nanocode_gates_only))]
    async fn attach(&self, hand: String, connection: String) -> Result<Value, String> {
        let host = remote::host(Some(connection.clone()), &self.scope).await?;
        let host: Arc<dyn CodeModeHost> =
            Arc::new(host.with_tool_selection(self.hand_tools.clone()));
        self.executors.insert(hand.as_str(), Arc::clone(&host));
        self.hands.borrow_mut().insert(connection, (hand, host));
        Ok(Value::Null)
    }

    #[cfg(not(nanocode_gates_only))]
    fn detach(&self, connection: &str) -> Value {
        if let Some((hand, host)) = self.hands.borrow_mut().remove(connection) {
            self.executors.remove_host(&hand, &host);
        }
        Value::Null
    }

    #[cfg(not(nanocode_gates_only))]
    fn remote_children(&self) -> Result<Arc<nanocode::RemoteChildren>, String> {
        self.remote_children
            .clone()
            .ok_or_else(|| "the session has no remote children".into())
    }

    #[cfg(not(nanocode_gates_only))]
    fn subagents(&self) -> Result<&SubagentControl, String> {
        self.subagents
            .as_ref()
            .ok_or_else(|| "the session has no subagents".into())
    }

    async fn drive(&self, next: Option<&str>) -> Result<Value, String> {
        if self.activity.get() != Activity::Idle {
            return Ok(json!({"waiting": true, "busy": true}));
        }
        self.activity.set(Activity::Driving);
        #[cfg(not(nanocode_gates_only))]
        if next.is_none() {
            self.executors.await_replacement(false);
        }
        let driven = self.inbox.drive(next).await;
        self.activity.set(Activity::Idle);
        Ok(match driven.map_err(text)? {
            Driven::Idle => json!({"idle": true}),
            Driven::Busy => json!({"waiting": true, "busy": true}),
            Driven::Finished(record) => json!({"finished": described(&record)?}),
            Driven::Resumed(request_id) => json!({"resumed": request_id}),
            Driven::Waiting(request_id) => json!({"waiting": true, "request_id": request_id}),
            Driven::Interrupted(request_id) => json!({"retry": true, "request_id": request_id}),
        })
    }
}

impl Session {
    async fn compact(&self) -> Result<Value, String> {
        if self.activity.get() != Activity::Idle {
            return Ok(json!({"busy": true}));
        }
        self.activity.set(Activity::Compacting);
        let compacted = self.compacting().await;
        self.activity.set(Activity::Idle);
        compacted
    }

    async fn snapshot(&self, gates: u64, bytes: u64) -> Result<Value, String> {
        if self.activity.get() != Activity::Idle {
            return Ok(json!({"busy": true}));
        }
        let written = self
            .inbox
            .agent()
            .snapshot(gates, bytes)
            .await
            .map_err(text)?;
        Ok(json!({"snapshot": written}))
    }

    async fn compacting(&self) -> Result<Value, String> {
        let admitted = !self.inbox.log().pending().await.map_err(text)?.is_empty();
        if admitted || !self.inbox.settle().await.map_err(text)? {
            return Ok(json!({"busy": true}));
        }
        self.inbox.agent().compact().await.map_err(text)?;
        self.inbox.settle().await.map_err(text)?;
        Ok(json!({"compacted": true}))
    }
}

fn submitted_prompt(
    prompt: String,
    images: Vec<String>,
    instruction_revision: Option<u64>,
) -> Prompt {
    let prompt = if images.is_empty() {
        Prompt::from(prompt)
    } else {
        Prompt::content(std::iter::once(UserInput::Text { text: prompt }).chain(
            images.into_iter().map(|image_url| UserInput::Image {
                image_url,
                detail: None,
            }),
        ))
    };
    match instruction_revision {
        Some(revision) => prompt.with_instruction_revision(revision),
        None => prompt,
    }
}

async fn submit(scope: &str, submission: Submission, buffered: bool) -> Result<Value, String> {
    let log = log(scope).await?;
    let submitted = if buffered {
        log.submit_buffered(&submission).await
    } else {
        log.submit(&submission).await
    };
    let (status, record) = match submitted.map_err(text)? {
        Submitted::Accepted { record, event } => {
            events::publish(log.withhold(event).into_iter().collect()).await?;
            ("accepted", record)
        }
        Submitted::Existing(record) => ("existing", record),
        Submitted::Conflict(record) => ("conflict", record),
        Submitted::TooLarge { bytes, limit } => {
            return Ok(json!({"submitted": "too_large", "bytes": bytes, "limit": limit}));
        }
    };
    Ok(json!({"submitted": status, "turn": described(&record)?}))
}

async fn append(scope: &str, events: Vec<Annotation>) -> Result<Value, String> {
    let log = log(scope).await?;
    let mut entries = Vec::with_capacity(events.len());
    for Annotation { request_id, event } in events {
        let described = serde_json::from_str::<Value>(event.get()).map_err(text)?;
        match described.get("source").and_then(Value::as_str) {
            Some("agent" | "subagent") => {
                return Err("sources agent and subagent belong to the SDK's events".into());
            }
            Some(_) => {}
            None => return Err("a host event is an object with a string source".into()),
        }
        if let Some(request_id) = &request_id
            && log.turn(request_id).await.map_err(text)?.is_none()
        {
            return Err(format!("turn {request_id} is not in the log"));
        }
        entries.push(LogEntry { request_id, event });
    }
    let logged = log.append(&entries).await.map_err(text)?;
    events::publish(logged.clone()).await?;
    Ok(json!({"appended": logged}))
}

async fn replace(
    scope: &str,
    request_id: &str,
    edit_id: &str,
    edited: &str,
) -> Result<Value, String> {
    let status = match log(scope)
        .await?
        .replace_queued(request_id, edit_id, edited)
        .await
        .map_err(text)?
    {
        Replaced::Applied(Some(event)) => {
            events::publish(vec![event]).await?;
            "applied"
        }
        Replaced::Applied(None) => "already_applied",
        Replaced::NotQueued => "not_queued",
        Replaced::Conflict => "conflict",
        Replaced::TooLarge { bytes, limit } => {
            return Ok(json!({"replaced": "too_large", "bytes": bytes, "limit": limit}));
        }
    };
    Ok(json!({"replaced": status}))
}

async fn cancel(
    scope: &str,
    request_id: &str,
    fields: &Map<String, Value>,
) -> Result<Value, String> {
    let cancelled = match current() {
        Some(session) if session.scope == scope => session
            .inbox
            .cancel(request_id, fields)
            .await
            .map_err(text)?,
        _ => match log(scope)
            .await?
            .cancel(request_id, fields)
            .await
            .map_err(text)?
        {
            Some((record, event)) => {
                let dequeued = event.is_some();
                if let Some(event) = event {
                    events::publish(vec![event]).await?;
                }
                Some((record, dequeued))
            }
            None => None,
        },
    };
    Ok(match cancelled {
        Some((record, dequeued)) => json!({"turn": described(&record)?, "dequeued": dequeued}),
        None => json!({"turn": null}),
    })
}

async fn retry(
    scope: &str,
    request_id: &str,
    error: &str,
    kind: &str,
    retry_at: u64,
) -> Result<Value, String> {
    let retried = log(scope)
        .await?
        .retry(request_id, error, kind, retry_at)
        .await
        .map_err(text)?;
    let Some((record, event)) = retried else {
        return Ok(json!({"turn": null}));
    };
    if let Some(event) = event {
        events::publish(vec![event]).await?;
    }
    Ok(json!({"turn": described(&record)?}))
}

async fn finish(
    scope: &str,
    request_id: &str,
    status: &str,
    fields: &Map<String, Value>,
) -> Result<Value, String> {
    let state = TurnState::parse(status).map_err(text)?;
    if let Some((_, event)) = log(scope)
        .await?
        .finish(request_id, state, fields)
        .await
        .map_err(text)?
    {
        events::publish(vec![event]).await?;
    }
    Ok(Value::Null)
}

async fn import(scope: &str, turns: Vec<Legacy>) -> Result<Value, String> {
    let turns = turns
        .into_iter()
        .map(|turn| {
            Ok(ImportedTurn {
                request_id: turn.request_id,
                state: TurnState::parse(&turn.status).map_err(text)?,
                prompt: Prompt::from(turn.prompt),
                hand: turn.hand,
                metadata: serde_json::value::to_raw_value(&turn.metadata).map_err(text)?,
                cancel_requested: turn.cancel_requested,
                note: turn.note,
                first_seq: turn.first_seq,
                last_seq: turn.last_seq,
                result: turn.result,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    log(scope)
        .await?
        .import(&turns)
        .await
        .map(Value::from)
        .map_err(text)
}

async fn dispose() -> Result<Value, String> {
    let previous = PHASE.with_borrow_mut(|phase| match phase {
        Phase::Starting | Phase::Closing => None,
        _ => Some(std::mem::replace(phase, Phase::Closing)),
    });
    let Some(previous) = previous else {
        return Err("agent runtime is changing state".into());
    };
    let Phase::Ready(session) = previous else {
        PHASE.set(Phase::Closed);
        return Ok(Value::Null);
    };
    let scope = session.scope.clone();
    let shutdown = session.inbox.shutdown().await.map_err(text);
    drop(session);
    PHASE.set(Phase::Closed);
    drop_object(&scope);
    shutdown.map(|()| Value::Null)
}

fn raw(value: &impl Serialize) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(value).map_err(text)
}

type Executed = Pin<Box<dyn Future<Output = Result<Box<RawValue>, String>>>>;

fn models() -> Value {
    let entry = |id: &str,
                 model: ModelSelection,
                 gateways: Vec<&str>,
                 context_window_tokens: u64,
                 auto_compact_limit: Option<u64>| {
        let model = ModelInfo::of(&model);
        json!({
            "id": id,
            "name": model.name,
            "efforts": model.efforts,
            "effort": model.effort,
            "priority": model.fast,
            "service_tiers": model.service_tiers,
            "reasoning_modes": model.reasoning_modes,
            "gateways": gateways,
            "context_window_tokens": context_window_tokens,
            "auto_compact_token_limit": auto_compact_limit,
        })
    };
    let claude = HarnessFamily::Claude
        .models()
        .map(|model| {
            let window = nanocode::claude::default_context_window_tokens(model.as_str());
            entry(
                model.as_str(),
                model.clone(),
                vec!["direct", "vercel"],
                window,
                Some(window.saturating_sub(nanocode::claude::DEFAULT_COMPACTION_RESERVED_TOKENS)),
            )
        })
        .collect::<Vec<_>>();
    #[cfg(feature = "full")]
    let vercel = ResponsesGateway::vercel();
    #[cfg(feature = "full")]
    let workers_ai = ChatGateway::workers_ai("catalog");
    #[cfg(feature = "full")]
    let codex = Model::ALL
        .into_iter()
        .chain([Model::Glm53, Model::Kimi, Model::Mimo])
        .map(|model| {
            let gateways = [
                (Model::ALL.contains(&model), "direct"),
                (vercel.serves(model), "vercel"),
                (workers_ai.serves_model(model), "workers_ai"),
            ]
            .into_iter()
            .filter_map(|(serves, gateway)| serves.then_some(gateway))
            .collect();
            let id = match model {
                Model::Glm53 => "glm-5.3",
                _ => model.as_str(),
            };
            let default_window = match model {
                Model::Sol62 | Model::Sol | Model::Terra => 500_000,
                _ => CONTEXT_WINDOW_TOKENS,
            };
            let window = default_window.min(model.max_context_window_tokens());
            entry(
                id,
                ModelSelection::Codex(model),
                gateways,
                window,
                auto_compact_token_limit(model.as_str(), window),
            )
        })
        .collect::<Vec<_>>();
    #[cfg(feature = "full")]
    let antigravity = [nanocode::antigravity::DEFAULT_MODEL]
        .into_iter()
        .map(|model| {
            let window = nanocode::antigravity::Profile::for_model(model).compaction_limit;
            entry(
                model,
                nanocode::antigravity::AntigravityHarness::selection(model),
                vec!["direct"],
                window,
                None,
            )
        })
        .collect::<Vec<_>>();
    #[cfg(feature = "full")]
    let harnesses = json!({"harnesses": [
        {"id": "claude", "models": claude},
        {"id": "codex", "models": codex},
        {"id": "antigravity", "models": antigravity},
    ]});
    #[cfg(not(feature = "full"))]
    let harnesses = json!({"harnesses": [{"id": "claude", "models": claude}]});
    harnesses
}

#[derive(Deserialize)]
struct ConfigureArgs {
    #[serde(default)]
    acknowledges: bool,
    #[serde(default)]
    at_risk: Option<u64>,
    #[serde(default)]
    blob_threshold: Option<usize>,
    #[serde(default)]
    gate_shard: bool,
    #[serde(default)]
    live: Option<bool>,
    #[serde(default)]
    memory_budget: Option<u64>,
    #[serde(default)]
    model_boundaries: bool,
    #[serde(default)]
    published: Option<bool>,
    #[serde(default)]
    restarts: Option<u64>,
    #[serde(default)]
    retain_finished: Option<usize>,
    #[serde(default)]
    row_reads: bool,
    #[serde(default)]
    sole_writer: bool,
    #[serde(default)]
    value_limit: Option<usize>,
}

fn apply_configure(args: ConfigureArgs) {
    #[cfg(feature = "agents")]
    if args.row_reads {
        nanocode_sync::install_row_source(Arc::new(bridge::HostRowSource));
    }
    #[cfg(not(feature = "agents"))]
    let _ = args.row_reads;
    BLOB_THRESHOLD.set(args.blob_threshold);
    gates::configure_acknowledges(args.acknowledges);
    gates::configure_at_risk(args.at_risk);
    gates::configure_pins(args.model_boundaries);
    gates::configure_shard(args.gate_shard);
    gates::configure_sole_writer(args.sole_writer);
    store::configure_pg(!args.gate_shard && !args.sole_writer);
    events::configure(args.live.unwrap_or(true), args.published.unwrap_or(true));
    MEMORY_BUDGET.set(args.memory_budget.map(nanocode_sync::Budget::bounded));
    RESTARTS.set(args.restarts);
    RETAIN_FINISHED.set(args.retain_finished);
    store::configure_value_limit(args.value_limit);
}

#[derive(Deserialize)]
struct InitArgs {
    config: Box<RawValue>,
    #[serde(default)]
    host: Option<ConfigureArgs>,
}

#[derive(Deserialize)]
struct SubmitArgs {
    #[serde(default)]
    buffered: bool,
    scope: String,
    request_id: String,
    prompt: String,
    #[serde(default)]
    images: Vec<String>,
    #[serde(default)]
    hand: Option<String>,
    #[serde(default)]
    instruction_revision: Option<u64>,
    metadata: Box<RawValue>,
}

#[derive(Deserialize)]
struct DriveArgs {
    #[serde(default)]
    next: Option<String>,
}

#[derive(Deserialize)]
struct SnapshotArgs {
    #[serde(default)]
    gates: u64,
    #[serde(default)]
    bytes: u64,
}

#[derive(Deserialize)]
struct ScopeArgs {
    scope: String,
}

#[derive(Deserialize)]
struct TurnArgs {
    scope: String,
    request_id: String,
}

#[derive(Deserialize)]
struct PageArgs {
    scope: String,
    after: u64,
    limit: usize,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    max_bytes: Option<usize>,
}

#[derive(Deserialize)]
struct EmptyArgs {}

struct Envelope<'a> {
    op: std::borrow::Cow<'a, str>,
    payload: &'a RawValue,
}

impl<'de> serde::Deserialize<'de> for Envelope<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Envelope<'de>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a single-entry command object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let (op, payload) = map
                    .next_entry::<std::borrow::Cow<'de, str>, &'de RawValue>()?
                    .ok_or_else(|| serde::de::Error::custom("empty command"))?;
                if map.next_key::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::custom("command has multiple entries"));
                }
                Ok(Envelope { op, payload })
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

fn parse_payload<T: serde::de::DeserializeOwned>(payload: &str) -> Result<T, String> {
    serde_json::from_str(payload).map_err(|error| error.to_string())
}

enum Dispatch {
    Ready(Result<Box<RawValue>, String>),
    Pending(Executed),
}

fn ready_null() -> Dispatch {
    Dispatch::Ready(RawValue::from_string("null".into()).map_err(text))
}

fn ready_value(value: Result<Value, String>) -> Dispatch {
    Dispatch::Ready(value.and_then(|value| raw(&value)))
}

async fn wrap_value(
    future: Pin<Box<dyn Future<Output = Result<Value, String>>>>,
) -> Result<Box<RawValue>, String> {
    raw(&future.await?)
}

fn pending_value(future: impl Future<Output = Result<Value, String>> + 'static) -> Dispatch {
    Dispatch::Pending(Box::pin(wrap_value(Box::pin(future))))
}

fn pending_raw(future: impl Future<Output = Result<Box<RawValue>, String>> + 'static) -> Dispatch {
    Dispatch::Pending(Box::pin(future))
}

fn dispatch_bytes(bytes: &[u8]) -> Dispatch {
    let envelope = match serde_json::from_slice::<Envelope<'_>>(bytes) {
        Ok(envelope) => envelope,
        Err(error) => return Dispatch::Ready(Err(error.to_string())),
    };
    let payload = envelope.payload.get();
    match envelope.op.as_ref() {
        "configure" => match parse_payload::<ConfigureArgs>(payload) {
            Ok(args) => {
                apply_configure(args);
                ready_null()
            }
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "init" => match parse_payload::<InitArgs>(payload) {
            Ok(args) => {
                if let Some(host) = args.host {
                    apply_configure(host);
                }
                pending_value(init(args.config))
            }
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "submit" => match parse_payload::<SubmitArgs>(payload) {
            Ok(args) => pending_raw(async move {
                let submission = Submission {
                    request_id: args.request_id,
                    prompt: submitted_prompt(args.prompt, args.images, args.instruction_revision),
                    hand: args.hand,
                    metadata: args.metadata,
                };
                let submitted = submit(&args.scope, submission, args.buffered).await?;
                raw(&submitted)
            }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "drive" => match parse_payload::<DriveArgs>(payload) {
            Ok(args) => pending_value(async move { ready()?.drive(args.next.as_deref()).await }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "dispose" => match parse_payload::<EmptyArgs>(payload) {
            Ok(_) => pending_value(dispose()),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "snapshot" => match parse_payload::<SnapshotArgs>(payload) {
            Ok(args) => pending_value(async move { ready()?.snapshot(args.gates, args.bytes).await }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "turn" => match parse_payload::<TurnArgs>(payload) {
            Ok(args) => pending_value(async move {
                let record = log(&args.scope)
                    .await?
                    .turn(&args.request_id)
                    .await
                    .map_err(text)?;
                Ok(json!({"turn": record.as_ref().map(described).transpose()?}))
            }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "pending" => match parse_payload::<ScopeArgs>(payload) {
            Ok(args) => pending_value(async move {
                let records = log(&args.scope).await?.pending().await.map_err(text)?;
                Ok(json!({"turns": records.iter().map(described).collect::<Result<Vec<_>, _>>()?}))
            }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        "page" => match parse_payload::<PageArgs>(payload) {
            Ok(args) => pending_raw(async move {
                let log = log(&args.scope).await?;
                let page = match (args.request_id, args.max_bytes) {
                    (Some(request_id), Some(bytes)) => {
                        log.turn_page_bounded(&request_id, args.after, args.limit, bytes)
                            .await
                    }
                    (Some(request_id), None) => {
                        log.turn_page(&request_id, args.after, args.limit).await
                    }
                    (None, Some(bytes)) => log.page_bounded(args.after, args.limit, bytes).await,
                    (None, None) => log.page(args.after, args.limit).await,
                }
                .map_err(text)?;
                raw(&page)
            }),
            Err(error) => Dispatch::Ready(Err(error)),
        },
        op => dispatch_cold(op, payload),
    }
}

#[cold]
#[inline(never)]
fn dispatch_cold(op: &str, payload: &str) -> Dispatch {
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Cold {
        #[cfg(feature = "full")]
        Board(board::Request),
        #[cfg(feature = "full")]
        HandOpen {
            #[serde(default)]
            name: Option<String>,
            #[serde(default)]
            workspace: Option<String>,
            #[serde(default)]
            max_frame_bytes: Option<usize>,
            #[serde(default)]
            runtime_id: Option<String>,
            #[serde(default)]
            tools: Vec<tools::HostTool>,
            #[serde(default)]
            mcp_servers: Vec<mcp::Server>,
            #[serde(default)]
            environment: Option<nanocode_code_mode::remote::HandEnvironment>,
            #[serde(default)]
            capabilities: Vec<hand::CapabilitySpec>,
            #[serde(default)]
            tools_only: bool,
        },
        #[cfg(feature = "full")]
        HandConnect {},
        #[cfg(feature = "full")]
        HandFrame {
            text: String,
        },
        #[cfg(feature = "full")]
        HandClosed {},
        #[cfg(not(nanocode_gates_only))]
        MigrateOneLog {
            #[serde(default)]
            code_mode: bool,
            #[serde(default)]
            merge: bool,
            #[serde(default)]
            scope: Option<String>,
            session_id: String,
            #[serde(default)]
            provider: Option<Provider>,
            #[serde(default)]
            placement: bool,
            #[serde(default)]
            remerge: bool,
            #[serde(default)]
            unfinished: bool,
            #[serde(default)]
            workspace: Option<String>,
        },
        Append {
            scope: String,
            events: Vec<Annotation>,
        },
        Cancel {
            scope: String,
            request_id: String,
            #[serde(default)]
            fields: Map<String, Value>,
        },
        Interrupted {
            scope: String,
            request_id: String,
            note: String,
        },
        Retry {
            scope: String,
            request_id: String,
            error: String,
            kind: String,
            retry_at: u64,
        },
        Finish {
            scope: String,
            request_id: String,
            status: String,
            #[serde(default)]
            fields: Map<String, Value>,
        },
        Import {
            scope: String,
            turns: Vec<Legacy>,
        },
        #[cfg(not(nanocode_gates_only))]
        Attach {
            hand: String,
            connection: String,
        },
        #[cfg(not(nanocode_gates_only))]
        Detach {
            connection: String,
        },
        Settle {},
        Compact {},
        Flush {},
        Preconnect {},
        Settings {
            #[serde(default)]
            thinking: Option<String>,
            #[serde(default)]
            service_tier: Option<ServiceTier>,
            apply: bool,
        },
        Steer {
            request_id: String,
            prompt: String,
            #[serde(default)]
            into: Option<String>,
            #[serde(default)]
            instruction_revision: Option<u64>,
        },
        Replace {
            scope: String,
            request_id: String,
            edit_id: String,
            text: String,
        },
        MoveQueued {
            request_id: String,
            #[serde(default)]
            into: Option<String>,
        },
        #[cfg(not(nanocode_gates_only))]
        Agents {},
        #[cfg(not(nanocode_gates_only))]
        AgentsPage {
            #[serde(default)]
            after_agent_id: Option<u64>,
            limit: std::num::NonZeroUsize,
        },
        #[cfg(not(nanocode_gates_only))]
        SendUserMessage {
            agent_id: u64,
            message: String,
            #[serde(default)]
            priority: nanocode::subagents::MessagePriority,
        },
        #[cfg(not(nanocode_gates_only))]
        Interrupt {
            agent_id: u64,
        },
        #[cfg(not(nanocode_gates_only))]
        Close {
            agent_id: u64,
        },
        #[cfg(not(nanocode_gates_only))]
        SideQuestion {
            #[serde(default)]
            agent_id: Option<u64>,
            question: String,
        },
        #[cfg(not(nanocode_gates_only))]
        SetBudget {
            agent_id: u64,
            #[serde(default)]
            budget_usd: Option<f64>,
        },
        #[cfg(not(nanocode_gates_only))]
        ChildEvents {
            session_id: String,
            events: Vec<ChildEvent>,
        },
        #[cfg(not(nanocode_gates_only))]
        ChildSubagent {
            session_id: String,
        },
        #[cfg(not(nanocode_gates_only))]
        ChildTool {
            session_id: String,
            name: String,
            input: Box<RawValue>,
            context: ChildToolContext,
        },
        #[cfg(not(nanocode_gates_only))]
        CompletionOrigin {
            request_id: String,
        },
        #[cfg(not(nanocode_gates_only))]
        Catalog {
            frame: String,
            max_frame_bytes: usize,
            #[serde(default)]
            definitions: bool,
        },
        Admit {
            request_id: String,
            recorded: Option<Provider>,
            requested: Provider,
        },
        Models {},
        #[cfg(not(nanocode_gates_only))]
        ExportBranch {
            session_id: String,
            at: branch::At,
        },
        #[cfg(not(nanocode_gates_only))]
        ExportPage {
            session_id: String,
            export: BranchExport,
            cursor: BranchCursor,
            max_bytes: usize,
        },
        #[cfg(not(nanocode_gates_only))]
        ImportBranch {
            session_id: String,
            export: BranchExport,
        },
        #[cfg(not(nanocode_gates_only))]
        ImportPage {
            session_id: String,
            export: BranchExport,
            page: BranchPage,
        },
        #[cfg(not(nanocode_gates_only))]
        PublishBranch {
            session_id: String,
            export: BranchExport,
        },
        ImportEvents {
            scope: String,
            after: u64,
            events: Vec<LoggedEvent>,
        },
    }

    let wrapped = format!(r#"{{"{op}":{payload}}}"#);
    let command = match serde_json::from_str::<Cold>(&wrapped) {
        Ok(command) => command,
        Err(error) => return Dispatch::Ready(Err(error.to_string())),
    };
    match command {
        #[cfg(feature = "full")]
        Cold::Board(request) => pending_value(board::execute(request)),
        #[cfg(feature = "full")]
        Cold::HandOpen {
            name,
            workspace,
            max_frame_bytes,
            runtime_id,
            tools,
            mcp_servers,
            environment,
            capabilities,
            tools_only,
        } => pending_value(async move {
            hand::open_hand(hand::Opening {
                tools_only,
                name,
                workspace,
                max_frame_bytes,
                runtime_id,
                host_tools: tools,
                mcp_servers,
                environment,
                capabilities,
            })
            .await
        }),
        #[cfg(feature = "full")]
        Cold::HandConnect {} => pending_value(hand::connect()),
        #[cfg(feature = "full")]
        Cold::HandFrame { text } => ready_value(hand::receive(&text)),
        #[cfg(feature = "full")]
        Cold::HandClosed {} => pending_value(hand::closed()),
        #[cfg(not(nanocode_gates_only))]
        Cold::MigrateOneLog {
            code_mode,
            merge,
            scope,
            session_id,
            provider,
            placement,
            remerge,
            unfinished,
            workspace,
        } => pending_value(migrate_onelog(
            scope,
            session_id,
            Migrating {
                code_mode,
                merge,
                provider: provider.unwrap_or(Provider::Claude),
                placement,
                remerge,
                unfinished,
                workspace,
            },
        )),
        Cold::Append { scope, events } => pending_value(async move { append(&scope, events).await }),
        Cold::Cancel {
            scope,
            request_id,
            fields,
        } => pending_value(async move { cancel(&scope, &request_id, &fields).await }),
        Cold::Interrupted {
            scope,
            request_id,
            note,
        } => pending_value(async move {
            log(&scope)
                .await?
                .interrupted(&request_id, &note)
                .await
                .map_err(text)?;
            Ok(Value::Null)
        }),
        Cold::Retry {
            scope,
            request_id,
            error,
            kind,
            retry_at,
        } => pending_value(async move { retry(&scope, &request_id, &error, &kind, retry_at).await }),
        Cold::Finish {
            scope,
            request_id,
            status,
            fields,
        } => pending_value(async move { finish(&scope, &request_id, &status, &fields).await }),
        Cold::Import { scope, turns } => pending_value(async move { import(&scope, turns).await }),
        #[cfg(not(nanocode_gates_only))]
        Cold::Attach { hand, connection } => {
            pending_value(async move { ready()?.attach(hand, connection).await })
        }
        #[cfg(not(nanocode_gates_only))]
        Cold::Detach { connection } => ready_value(Ok(match current() {
            Some(session) => session.detach(&connection),
            None => Value::Null,
        })),
        Cold::Settle {} => pending_raw(async move {
            let settled = ready()?.inbox.settle().await.map_err(text)?;
            raw(&settled)
        }),
        Cold::Compact {} => pending_value(async move { ready()?.compact().await }),
        Cold::Flush {} => ready_null(),
        Cold::Models {} => ready_value(Ok(models())),
        Cold::Preconnect {} => pending_value(async move {
            ready()?.inbox.agent().preconnect().await.map_err(text)?;
            Ok(Value::Null)
        }),
        Cold::Settings {
            thinking,
            service_tier,
            apply,
        } => pending_value(async move {
            let thinking = thinking
                .map(|thinking| thinking.parse::<Thinking>())
                .transpose()
                .map_err(text)?;
            let session = ready()?;
            let capabilities = session.model.capabilities(ModelTransport::Native);
            if let Some(thinking) = thinking {
                capabilities.check_thinking(thinking).map_err(text)?;
            }
            if let Some(service_tier) = service_tier {
                capabilities
                    .check_service_tier(service_tier)
                    .map_err(text)?;
            }
            if apply {
                let agent = session.inbox.agent();
                if let Some(thinking) = thinking {
                    agent.set_thinking(thinking).await.map_err(text)?;
                }
                if let Some(service_tier) = service_tier {
                    agent.set_service_tier(service_tier).await.map_err(text)?;
                }
            }
            Ok(Value::Null)
        }),
        Cold::Steer {
            request_id,
            prompt,
            into,
            instruction_revision,
        } => pending_value(async move {
            let prompt = Prompt::from(prompt);
            let prompt = match instruction_revision {
                Some(revision) => prompt.with_instruction_revision(revision),
                None => prompt,
            };
            let steered = ready()?
                .inbox
                .steer(into.as_deref(), &request_id, prompt)
                .await
                .map_err(text)?;
            Ok(Value::Bool(steered))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::Agents {} => pending_raw(async move {
            let session = ready()?;
            let agents = session
                .subagents()?
                .agents(session.inbox.session_id())
                .await
                .map_err(text)?;
            raw(&agents)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::AgentsPage {
            after_agent_id,
            limit,
        } => pending_value(async move {
            let session = ready()?;
            let (agents, next) = session
                .subagents()?
                .agents_page(
                    session.inbox.session_id(),
                    after_agent_id.map(AgentId::new),
                    limit,
                )
                .await
                .map_err(text)?;
            Ok(json!({"agents": agents, "next_after_agent_id": next}))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::SendUserMessage {
            agent_id,
            message,
            priority,
        } => pending_raw(async move {
            let session = ready()?;
            let sent = session
                .subagents()?
                .send_user_message(
                    session.inbox.session_id(),
                    AgentId::new(agent_id),
                    priority,
                    message,
                )
                .await
                .map_err(text)?;
            raw(&sent)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::Interrupt { agent_id } => pending_raw(async move {
            let session = ready()?;
            let interrupted = session
                .subagents()?
                .interrupt(session.inbox.session_id(), AgentId::new(agent_id))
                .await
                .map_err(text)?;
            raw(&interrupted)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::Close { agent_id } => pending_raw(async move {
            let session = ready()?;
            let closed = session
                .subagents()?
                .close(session.inbox.session_id(), AgentId::new(agent_id))
                .await
                .map_err(text)?;
            raw(&closed)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::SideQuestion { agent_id, question } => pending_value(async move {
            let session = ready()?;
            let answer = match agent_id {
                Some(agent_id) => session
                    .subagents()?
                    .side_question(session.inbox.session_id(), AgentId::new(agent_id), question)
                    .await
                    .map_err(text)?,
                None => session
                    .inbox
                    .agent()
                    .side_question(question)
                    .await
                    .map_err(text)?,
            };
            Ok(json!({"text": answer.text(), "usage": answer.usage()}))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::SetBudget {
            agent_id,
            budget_usd,
        } => pending_value(async move {
            let budget = match budget_usd {
                Some(usd) if !usd.is_finite() || usd <= 0.0 => {
                    return Err("budget_usd must be a positive number of USD or null".into());
                }
                Some(usd) => {
                    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                    let nano = (usd * 1e9).round() as u64;
                    Some(nanocode::UsdAmount::from_nano_usd(nano))
                }
                None => None,
            };
            let session = ready()?;
            let summary = session
                .subagents()?
                .set_budget(session.inbox.session_id(), AgentId::new(agent_id), budget)
                .await
                .map_err(text)?;
            serde_json::to_value(summary).map_err(text)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::ChildEvents { session_id, events } => pending_value(async move {
            let remote = ready()?.remote_children()?;
            let published = events
                .into_iter()
                .filter(|event| remote.publish(&session_id, event.kind, Arc::clone(&event.payload)))
                .count();
            Ok(json!(published))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::ChildSubagent { session_id } => pending_value(async move {
            ready()?;
            Ok(subagent(&session_id).await.unwrap_or(Value::Null))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::ChildTool {
            session_id,
            name,
            input,
            context,
        } => pending_value(async move {
            let remote = ready()?.remote_children()?;
            let output = remote
                .call_tool(
                    &session_id,
                    nanocode::ChildToolCall {
                        call_id: &context.call_id,
                        host_context: context.origin.as_deref(),
                        input: nanocode::tool_contract::ToolInput::Function(input),
                        instruction_revision: context.instruction_revision,
                        name: &name,
                        output_budget: context.output_token_budget,
                        turn_id: context.turn_id.as_deref(),
                    },
                )
                .await
                .map_err(text)?;
            serde_json::to_value(output.into_wire().map_err(text)?).map_err(text)
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::CompletionOrigin { request_id } => pending_value(async move {
            let origin = match &ready()?.subagents {
                Some(subagents) => subagents.completion_origin(&request_id).await,
                None => None,
            };
            Ok(json!(origin.as_deref()))
        }),
        Cold::Replace {
            scope,
            request_id,
            edit_id,
            text: edited,
        } => pending_raw(async move {
            let replaced = replace(&scope, &request_id, &edit_id, &edited).await?;
            raw(&replaced)
        }),
        Cold::MoveQueued { request_id, into } => pending_value(async move {
            let moved = ready()?
                .inbox
                .move_queued(&request_id, into.as_deref())
                .await
                .map_err(text)?;
            Ok(json!({"moved": match moved {
                MovedQueued::Moved => "moved",
                MovedQueued::NotQueued => "not_queued",
                MovedQueued::NotRunning => "not_running",
                MovedQueued::Conflict => "conflict",
                MovedQueued::Unknown => "unknown",
            }}))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::Catalog {
            frame,
            max_frame_bytes,
            definitions,
        } => ready_value(remote::catalog(&frame, max_frame_bytes, definitions)),
        Cold::Admit {
            request_id,
            recorded,
            requested,
        } => ready_value(Ok(
            match nanocode::admit_prompt(
                recorded.map(|provider| provider.model().family()).as_ref(),
                &requested.model().family(),
                &request_id,
            ) {
                Ok(()) => Value::Null,
                Err(PromptRejection::ReservedRequestId(_)) => {
                    json!({"rejected": "reserved_request_id"})
                }
                Err(PromptRejection::HarnessChanged { .. }) => {
                    json!({"rejected": "provider_changed"})
                }
            },
        )),
        #[cfg(not(nanocode_gates_only))]
        Cold::ExportBranch { session_id, at } => {
            pending_raw(async move { raw(&branch::export(&session_id, at).await?) })
        }
        #[cfg(not(nanocode_gates_only))]
        Cold::ExportPage {
            session_id,
            export,
            cursor,
            max_bytes,
        } => pending_raw(async move { raw(&branch::page(&session_id, &export, cursor, max_bytes).await?) }),
        #[cfg(not(nanocode_gates_only))]
        Cold::ImportBranch { session_id, export } => pending_value(async move {
            let next = branch::import(&session_id, export, None).await?;
            Ok(json!({"next": next}))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::ImportPage {
            session_id,
            export,
            page,
        } => pending_value(async move {
            let next = branch::import(&session_id, export, Some(&page)).await?;
            Ok(json!({"next": next}))
        }),
        #[cfg(not(nanocode_gates_only))]
        Cold::PublishBranch { session_id, export } => {
            pending_raw(async move { raw(&branch::publish(&session_id, &export).await?) })
        }
        Cold::ImportEvents {
            scope,
            after,
            events,
        } => pending_value(async move {
            log(&scope)
                .await?
                .import_events(after, &events)
                .await
                .map(Value::from)
                .map_err(text)
        }),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Reply {
    Ok(Box<RawValue>),
    Error(String),
}

fn respond_result(id: u32, result: Result<Box<RawValue>, String>) {
    bridge::respond(
        id,
        &match result {
            Ok(value) => Reply::Ok(value),
            Err(error) => Reply::Error(error),
        },
    );
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn command(id: u32, pointer: *mut u8, length: usize) {
    let bytes = unsafe { bridge::take_bytes(pointer, length) };
    bridge::install();
    match dispatch_bytes(&bytes) {
        Dispatch::Ready(result) => respond_result(id, result),
        Dispatch::Pending(future) => {
            bridge::spawn(async move {
                let result = future.await;
                respond_result(id, result);
            });
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn activate(pointer: *mut u8, length: usize) {
    let bytes = unsafe { bridge::take_bytes(pointer, length) };
    let scope = std::str::from_utf8(&bytes).expect("activate scope is not UTF-8");
    activate_object(scope);
}

#[unsafe(no_mangle)]
pub extern "C" fn deactivate() {
    deactivate_object();
}
