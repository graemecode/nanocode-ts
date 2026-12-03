use std::cell::Cell;

use nanocode_code_mode::remote::CodeModeExecutors;
use nanocode::session_host::{InboxHost, LoggedEvent};
use nanocode_code_mode::embedded::HostFuture;
use serde_json::{Map, Value, json};

use super::{
    bridge::{call_binary, call_with, monotonic_ms, encode_tag_u32, OpTag},
    remote,
};

thread_local! {
    static LIVE: Cell<bool> = const { Cell::new(true) };
    static PUBLISHED: Cell<bool> = const { Cell::new(true) };
}

pub(crate) fn save() -> (bool, bool) {
    let saved = (LIVE.get(), PUBLISHED.get());
    LIVE.set(true);
    PUBLISHED.set(true);
    saved
}

pub(crate) fn restore(saved: (bool, bool)) {
    LIVE.set(saved.0);
    PUBLISHED.set(saved.1);
}

pub fn configure(live: bool, published: bool) {
    LIVE.set(live);
    PUBLISHED.set(published);
}

pub struct WorkerInbox {
    runtime_id: String,
    started_ms: f64,
    executors: CodeModeExecutors,
    live_deltas: bool,
}

impl WorkerInbox {
    pub const fn new(
        runtime_id: String,
        started_ms: f64,
        executors: CodeModeExecutors,
        live_deltas: bool,
    ) -> Self {
        Self {
            runtime_id,
            started_ms,
            executors,
            live_deltas,
        }
    }
}

pub async fn publish(events: Vec<LoggedEvent>) -> Result<(), String> {
    if events.is_empty() || !PUBLISHED.get() {
        return Ok(());
    }
    call_binary(encode_tag_u32(OpTag::Events, events.len() as u32))
        .await
        .map(drop)
        .map_err(|error| error.to_string())
}

impl InboxHost for WorkerInbox {
    fn publish(&self, events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(publish(events))
    }

    fn live_deltas(&self) -> bool {
        self.live_deltas && LIVE.get()
    }

    fn live_progress(&self) -> bool {
        LIVE.get()
    }

    fn publish_live(&self, events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if events.is_empty() || !LIVE.get() {
                return Ok(());
            }
            call_binary(encode_tag_u32(OpTag::LiveEvents, events.len() as u32))
                .await
                .map(drop)
                .map_err(|error| error.to_string())
        })
    }

    fn annotate(&self) -> Map<String, Value> {
        let mut annotation = Map::new();
        annotation.insert(
            "host_timing".into(),
            json!({"runtime_id": self.runtime_id, "received_ms": monotonic_ms() - self.started_ms}),
        );
        annotation
    }

    fn finishing(&self, request_id: &str) -> HostFuture<'_, Map<String, Value>> {
        let request = json!({"op": "turn_finished", "request_id": request_id});
        Box::pin(async move {
            match call_with(&request).await {
                Ok(Value::Object(fields)) => fields,
                _ => Map::new(),
            }
        })
    }

    fn place(&self, session_id: &str, hand: Option<&str>) {
        self.executors.select_prompt_hand(session_id, hand);
        self.executors.await_replacement(false);
    }

    fn idle(&self) -> bool {
        !remote::busy()
    }
}
