use std::sync::{Arc, OnceLock};

use nanocode::{
    durability::{SessionStore, StoreError},
    gates::{
        Decided, Extract, Extracted, GateConfig, GateEffects, GateFactLog, GateFacts, GateLog,
        GateStateStore, Intended, Policy, SharedGates, Summarized, Tools, Window,
        log::{
            AtRisk, Block, Codec, Dictionary, LEVEL_MIN, Level, SqlGates, Status, ThinkingRetention,
        },
    },
    tool_contract::ToolOutput,
    turnlog::{EffectClass, EffectGate, Effects},
};
use nanocode_sync::Atom;
use serde_json::value::RawValue;

use super::{shard::HostShards, store::GateWorker};

pub const CODE_MODE_TOOLS: [&str; 2] = ["exec", "wait"];

const UNSET: &str = "the gate log reads no model output before its session opens";

#[derive(Default)]
pub struct HostExtract(OnceLock<Box<dyn Extract>>);

impl HostExtract {
    fn inner(&self) -> Result<&dyn Extract, String> {
        self.0
            .get()
            .map(AsRef::as_ref)
            .ok_or_else(|| UNSET.to_owned())
    }
}

impl Extract for HostExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        self.inner()?.blocks(response)
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        self.inner()?.response(blocks)
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        self.inner().ok()?.intended(blocks, block)
    }

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        self.inner()?.result(output)
    }

    fn output(&self, status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        self.inner()?.output(status, bytes)
    }

    fn content(&self, output: &RawValue) -> Option<(Status, Vec<u8>)> {
        self.inner().ok()?.content(output)
    }

    fn contained(&self, status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        self.inner()?.contained(status, bytes)
    }

    fn recovered(&self, output: &ToolOutput) -> Option<Box<RawValue>> {
        self.inner().ok()?.recovered(output)
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        self.inner()?.failed(text)
    }

    fn decided(&self, decision: &RawValue) -> Decided {
        self.inner()
            .map_or(Decided::Template, |inner| inner.decided(decision))
    }

    fn compaction(&self, decision: &RawValue, response: &RawValue) -> Result<Vec<u8>, String> {
        self.inner()?.compaction(decision, response)
    }

    fn summary(&self, bytes: &[u8]) -> Result<Summarized, String> {
        self.inner()?.summary(bytes)
    }
}

pub struct HostTools(Atom<Effects>);

impl Tools for HostTools {
    fn effect(&self, tool: &str) -> EffectClass {
        self.0.read(|effects| effects.of(tool))
    }
}

pub struct Gates {
    extract: Arc<HostExtract>,
    facts: Arc<GateFacts>,
    log: Arc<GateFactLog>,
    tools: Arc<HostTools>,
    turns: OnceLock<GateLog>,
}

thread_local! {
    static SHARDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SOLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STORE: std::cell::RefCell<Option<SharedGates>> = const { std::cell::RefCell::new(None) };
}

pub(crate) type Saved = (bool, bool, Option<SharedGates>);

pub(crate) fn save() -> Saved {
    let saved = (
        SHARDED.get(),
        SOLE.get(),
        STORE.with(|v| v.borrow_mut().take()),
    );
    SHARDED.set(false);
    SOLE.set(false);
    saved
}

pub(crate) fn restore(saved: Saved) {
    SHARDED.set(saved.0);
    SOLE.set(saved.1);
    STORE.with(|v| *v.borrow_mut() = saved.2);
}

pub fn configure_shard(sharded: bool) {
    SHARDED.set(sharded);
}

pub fn configure_sole_writer(sole: bool) {
    SOLE.set(sole);
}

async fn store() -> Result<SharedGates, StoreError> {
    if let Some(store) = STORE.with_borrow(Clone::clone) {
        return Ok(store);
    }
    let opened: SharedGates = if SHARDED.get() {
        Arc::new(HostShards)
    } else if SOLE.get() {
        Arc::new(SqlGates::sole(Arc::new(GateWorker::log())).await?)
    } else {
        Arc::new(SqlGates::open(Arc::new(GateWorker::log()), 0).await?)
    };
    STORE.with_borrow_mut(|cached| *cached = Some(Arc::clone(&opened)));
    Ok(opened)
}

fn unkept(what: &str) -> StoreError {
    StoreError::NotCommitted(format!("a minimum write set session keeps no {what}"))
}

impl Gates {
    pub async fn new(session_id: &str, resend_turns: u64) -> Result<Self, StoreError> {
        let level = Level::new(LEVEL_MIN).ok_or_else(|| {
            StoreError::Backend("the lowest zstd level is not a level".to_owned())
        })?;
        let extract = Arc::new(HostExtract::default());
        let tools = Arc::new(HostTools(Atom::new(Effects::builtin())));
        let facts = Arc::new(GateFacts::new(GateConfig {
            store: store().await?,
            policy: Policy {
                codec: Codec::Zstd {
                    level,
                    dictionary: Dictionary::NONE,
                },
                at_risk: AtRisk { max: None },
                seen: Window::Turns(resend_turns),
                thinking: ThinkingRetention::Session,
            },
            extract: Arc::clone(&extract) as Arc<dyn Extract>,
            tools: Arc::clone(&tools) as Arc<dyn Tools>,
            workspace: None,
        }));
        let log = facts.log(session_id);
        Ok(Self {
            extract,
            facts,
            log,
            tools,
            turns: OnceLock::new(),
        })
    }

    pub fn declare(&self, tool: impl Into<String>, class: EffectClass) {
        let tool = tool.into();
        self.tools
            .0
            .update(|effects| effects.insert(tool.clone(), class));
    }

    pub fn extract(&self, extract: Box<dyn Extract>) -> Result<(), String> {
        self.extract
            .0
            .set(extract)
            .map_err(|_| "a gate log session reads one provider's model output".to_owned())
    }

    pub fn gate(&self) -> Arc<dyn EffectGate> {
        Arc::new(GateEffects::new(Arc::clone(&self.log)))
    }

    pub fn session_store(&self) -> Result<SessionStore, String> {
        nanocode::session_store(GateStateStore::new(Arc::clone(&self.facts)))
            .map_err(|error| error.to_string())
    }

    pub async fn open(&self, session_id: &str) -> Result<(), StoreError> {
        if let Some(live) = crate::resume::take_resumed() {
            self.log
                .task_resumed(live, Vec::new(), Vec::new())
                .await
                .map_err(|error| StoreError::NotCommitted(error.to_string()))?;
        }
        let turns = GateLog::open(Arc::clone(&self.log), session_id).await?;
        self.turns
            .set(turns)
            .map_err(|_| StoreError::NotCommitted("the gate log session is open".to_owned()))
    }

    pub fn turns(&self) -> Result<&GateLog, StoreError> {
        self.turns
            .get()
            .ok_or_else(|| StoreError::NotCommitted("the gate log session is not open".to_owned()))
    }

    pub fn refused(what: &str) -> StoreError {
        unkept(what)
    }
}
