use std::{sync::Arc, time::Duration};

use nanocode::{
    durability::{SessionStore, StoreError},
    session_host::{
        Dispatch, EventLog, Guarded, ImportedTurn, LogEntry, LogPage, LoggedEvent, Recording, Replaced,
        Started, Submission, Submitted, TurnLog, TurnRecord, TurnState,
    },
};
use nanocode_code_mode::{code_mode::CellJournals, embedded::HostFuture};
use nanocode_tool_host::effects::EffectGate;
use nanocode_turnlog::EffectClass;
use serde_json::{Map, Value, value::RawValue};

use super::gates::Gates;

type Logged<'a, T> = HostFuture<'a, Result<T, StoreError>>;

pub enum Log {
    Gates(Gates),
}

#[expect(
    unused_variables,
    reason = "a gate log refuses the turn log's host rows and reads none of their arguments"
)]
impl Log {
    pub fn declare(&self, tool: impl Into<String>, class: EffectClass) {
        match self {
            Self::Gates(gates) => gates.declare(tool, class),
        }
    }

    pub fn session_store(&self) -> Result<SessionStore, String> {
        match self {
            Self::Gates(gates) => gates.session_store(),
        }
    }

    pub fn gate(&self) -> Arc<dyn EffectGate> {
        match self {
            Self::Gates(gates) => gates.gate(),
        }
    }

    pub async fn journals(&self) -> Result<CellJournals, StoreError> {
        match self {
            Self::Gates(_) => Ok(CellJournals::new()),
        }
    }

    pub async fn effect(&self, key: &str, value: Box<RawValue>) -> Result<u64, StoreError> {
        match self {
            Self::Gates(_) => Ok(0),
        }
    }

    pub async fn submit(&self, submission: &Submission) -> Result<Submitted, StoreError> {
        match self {
            Self::Gates(gates) => gates.turns()?.submit(submission).await,
        }
    }

    pub async fn submit_buffered(&self, submission: &Submission) -> Result<Submitted, StoreError> {
        match self {
            Self::Gates(gates) => gates.turns()?.submit(submission).await,
        }
    }

    pub async fn append(&self, entries: &[LogEntry]) -> Result<Vec<LoggedEvent>, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("host events")),
        }
    }

    pub async fn turn(&self, request_id: &str) -> Result<Option<TurnRecord>, StoreError> {
        match self {
            Self::Gates(gates) => TurnLog::turn(gates.turns()?, request_id).await,
        }
    }

    pub async fn pending(&self) -> Result<Vec<TurnRecord>, StoreError> {
        match self {
            Self::Gates(gates) => TurnLog::pending(gates.turns()?).await,
        }
    }

    pub async fn finish(
        &self,
        request_id: &str,
        state: TurnState,
        fields: &Map<String, Value>,
    ) -> Result<Option<(TurnRecord, LoggedEvent)>, StoreError> {
        match self {
            Self::Gates(gates) => TurnLog::finish(gates.turns()?, request_id, state, fields).await,
        }
    }

    pub async fn cancel(
        &self,
        request_id: &str,
        fields: &Map<String, Value>,
    ) -> Result<Option<(TurnRecord, Option<LoggedEvent>)>, StoreError> {
        match self {
            Self::Gates(gates) => TurnLog::cancel(gates.turns()?, request_id, fields).await,
        }
    }

    pub async fn interrupted(&self, request_id: &str, note: &str) -> Result<(), StoreError> {
        match self {
            Self::Gates(gates) => gates.turns()?.interrupted(request_id, note).await,
        }
    }

    pub async fn retry(
        &self,
        request_id: &str,
        error: &str,
        kind: &str,
        retry_at: u64,
    ) -> Result<Option<(TurnRecord, Option<LoggedEvent>)>, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("turn retries")),
        }
    }

    pub async fn import(&self, turns: &[ImportedTurn]) -> Result<usize, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("imported turns")),
        }
    }

    pub async fn import_events(
        &self,
        after: u64,
        events: &[LoggedEvent],
    ) -> Result<u64, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("imported events")),
        }
    }

    pub async fn replace_queued(
        &self,
        request_id: &str,
        edit_id: &str,
        text: &str,
    ) -> Result<Replaced, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("queued edits")),
        }
    }

    pub async fn page(&self, after: u64, limit: usize) -> Result<LogPage, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("event pages")),
        }
    }

    pub async fn page_bounded(
        &self,
        after: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<LogPage, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("event pages")),
        }
    }

    pub async fn turn_page(
        &self,
        request_id: &str,
        after: u64,
        limit: usize,
    ) -> Result<LogPage, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("event pages")),
        }
    }

    pub async fn turn_page_bounded(
        &self,
        request_id: &str,
        after: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<LogPage, StoreError> {
        match self {
            Self::Gates(_) => Err(Gates::refused("event pages")),
        }
    }
}

impl EventLog for Log {
    fn record<'a>(
        &'a self,
        recording: Recording<'a>,
    ) -> HostFuture<'a, Result<Vec<LoggedEvent>, String>> {
        match self {
            Self::Gates(gates) => match gates.turns() {
                Ok(turns) => EventLog::record(turns, recording),
                Err(error) => Box::pin(async move { Err(error.to_string()) }),
            },
        }
    }

    fn flush(&self) -> Logged<'_, ()> {
        match self {
            Self::Gates(gates) => match gates.turns() {
                Ok(turns) => EventLog::flush(turns),
                Err(error) => Box::pin(async move { Err(error) }),
            },
        }
    }

    fn tick(&self) -> Option<Duration> {
        match self {
            Self::Gates(gates) => gates.turns().ok().and_then(EventLog::tick),
        }
    }
}

fn opened<'a, T: 'a>(
    gates: &'a Gates,
    call: impl FnOnce(&'a nanocode::gates::GateLog) -> Logged<'a, T>,
) -> Logged<'a, T> {
    match gates.turns() {
        Ok(turns) => call(turns),
        Err(error) => Box::pin(async move { Err(error) }),
    }
}

impl TurnLog for Log {
    fn turn<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<TurnRecord>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| TurnLog::turn(turns, request_id)),
        }
    }

    fn pending(&self) -> Logged<'_, Vec<TurnRecord>> {
        match self {
            Self::Gates(gates) => opened(gates, TurnLog::pending),
        }
    }

    fn start<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<Started>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| TurnLog::start(turns, request_id)),
        }
    }

    fn finish<'a>(
        &'a self,
        request_id: &'a str,
        state: TurnState,
        fields: &'a Map<String, Value>,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| {
                TurnLog::finish(turns, request_id, state, fields)
            }),
        }
    }

    fn cancel<'a>(
        &'a self,
        request_id: &'a str,
        fields: &'a Map<String, Value>,
    ) -> Logged<'a, Option<(TurnRecord, Option<LoggedEvent>)>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| TurnLog::cancel(turns, request_id, fields)),
        }
    }

    fn withdraw_steered<'a>(
        &'a self,
        request_id: &'a str,
        digest: &'a str,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| {
                TurnLog::withdraw_steered(turns, request_id, digest)
            }),
        }
    }

    fn replace_queued<'a>(
        &'a self,
        request_id: &'a str,
        edit_id: &'a str,
        text: &'a str,
        steering: bool,
    ) -> Logged<'a, Guarded<Replaced>> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| {
                TurnLog::replace_queued(turns, request_id, edit_id, text, steering)
            }),
        }
    }

    fn dispatch<'a>(&'a self, request_id: &'a str) -> Logged<'a, Dispatch> {
        match self {
            Self::Gates(gates) => opened(gates, |turns| TurnLog::dispatch(turns, request_id)),
        }
    }
}
