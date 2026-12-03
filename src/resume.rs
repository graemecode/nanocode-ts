use std::{
    future::Future,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use nanocode::{
    backend::Prompt,
    claude::durability::{Resumed, resumed, spliced_session},
    gates::{
        GateSession, Policy, Tools, Window,
        log::{
            AtRisk, Codec, Dictionary, GateStore, LEVEL_MIN, Level, LiveContext, Session, SqlGates,
            ThinkingRetention,
        },
    },
    turnlog::{EffectClass, Effects},
};
use nanocode_durability_core::{
    Settle, Sql, SqlAccess, SqlParam, SqlQuery, SqlRow, SqlSink, SqlStatement, StoreError,
    StoreFuture,
};
use serde::Deserialize;

#[link(wasm_import_module = "resume")]
unsafe extern "C" {
    fn sql(pointer: *const u8, length: usize) -> usize;
    fn sql_read(pointer: *mut u8);
}

const DECLINED: u8 = 1;
const FAILED: u8 = 2;
const RENDERED: u8 = 0;

#[derive(Deserialize)]
struct HostTool {
    #[serde(default)]
    effect: Option<EffectClass>,
    name: String,
}

#[derive(Deserialize)]
struct Request {
    prompt: String,
    request_id: String,
    resend_turns: u64,
    session_id: String,
    tools: Vec<HostTool>,
}

struct HostSql;

fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn word(bytes: &[u8], at: &mut usize) -> Result<u32, StoreError> {
    let read = bytes
        .get(*at..*at + 4)
        .ok_or_else(|| StoreError::Backend("a resume SQL reply ends early".to_owned()))?;
    *at += 4;
    Ok(u32::from_le_bytes([read[0], read[1], read[2], read[3]]))
}

fn encoded(statements: &[SqlQuery<'_>]) -> Result<Vec<u8>, StoreError> {
    let mut out = Vec::new();
    out.extend_from_slice(&(statements.len() as u32).to_le_bytes());
    for statement in statements {
        put(&mut out, statement.sql.as_bytes());
        out.extend_from_slice(&(statement.params.len() as u32).to_le_bytes());
        for param in &statement.params {
            match param {
                SqlParam::Text(text) => {
                    out.push(0);
                    put(&mut out, text.as_bytes());
                }
                SqlParam::Int(int) => {
                    out.push(0);
                    put(&mut out, int.to_string().as_bytes());
                }
                SqlParam::Bytes(bytes) => {
                    out.push(1);
                    put(&mut out, bytes);
                }
                SqlParam::BytesArray(_) => {
                    return Err(StoreError::Backend(
                        "the resume SQL host binds no byte arrays".to_owned(),
                    ));
                }
            }
        }
    }
    Ok(out)
}

fn streamed(statements: &[SqlQuery<'_>], sink: &mut dyn SqlSink) -> Result<(), StoreError> {
    let request = encoded(statements)?;
    let length = unsafe { sql(request.as_ptr(), request.len()) };
    let mut reply = vec![0u8; length];
    unsafe { sql_read(reply.as_mut_ptr()) };
    let mut at = 0;
    let rows = word(&reply, &mut at)?;
    let mut columns: Vec<Option<std::ops::Range<usize>>> = Vec::new();
    for _ in 0..rows {
        let statement = word(&reply, &mut at)? as usize;
        let count = word(&reply, &mut at)?;
        columns.clear();
        for _ in 0..count {
            let length = word(&reply, &mut at)?;
            if length == u32::MAX {
                columns.push(None);
                continue;
            }
            let end = at + length as usize;
            if end > reply.len() {
                return Err(StoreError::Backend(
                    "a resume SQL column ends early".to_owned(),
                ));
            }
            columns.push(Some(at..end));
            at = end;
        }
        let row: Vec<Option<&[u8]>> = columns
            .iter()
            .map(|range| range.clone().map(|range| &reply[range]))
            .collect();
        sink.row(statement, &row)?;
    }
    Ok(())
}

impl Sql for HostSql {
    fn transaction<'a>(
        &'a self,
        _operation: &'static str,
        _statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async {
            Err(StoreError::Backend(
                "the resume SQL host only streams reads".to_owned(),
            ))
        })
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn binary_rows(&self) -> bool {
        true
    }

    fn stream<'a>(
        &'a self,
        access: SqlAccess,
        _settle: Settle,
        _operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            if access != SqlAccess::Read {
                return Err(StoreError::Backend(
                    "the resume SQL host only reads".to_owned(),
                ));
            }
            streamed(statements, sink)
        })
    }
}

struct HostTools(Effects);

impl Tools for HostTools {
    fn effect(&self, tool: &str) -> EffectClass {
        self.0.of(tool)
    }
}

fn ready<T>(future: impl Future<Output = T>) -> Result<T, String> {
    let mut future = std::pin::pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => Ok(value),
        Poll::Pending => Err("the resume path waited on the host".to_owned()),
    }
}

enum Outcome {
    Declined(&'static str),
    Rendered { body: String, headers: String },
}

#[inline(never)]
fn lean(request: &Request, policy: Policy, prompt: &Prompt) -> Result<Resumed, String> {
    let store: Arc<dyn GateStore> =
        Arc::new(SqlGates::reader(Arc::new(HostSql)).map_err(|error| error.to_string())?);
    let session = Session::new(request.session_id.clone());
    let gates = ready(GateSession::read(store, session, policy))
        .and_then(|result| result.map_err(|error| format!("{error:?}")))?;
    let live = gates.live().map_err(|error| format!("{error:?}"))?.clone();
    let names = request.tools.iter().map(|tool| tool.name.clone()).collect();
    let result = ready(spliced_session(
        gates,
        names,
        &request.request_id,
        prompt,
    ))??;
    if matches!(result, Resumed::Rendered { .. }) {
        RESUMED.with_borrow_mut(|cached| *cached = Some(live));
    }
    Ok(result)
}

#[inline(never)]
fn full(request: Request, policy: Policy, prompt: &Prompt) -> Result<Resumed, String> {
    let store: Arc<dyn GateStore> =
        Arc::new(SqlGates::reader(Arc::new(HostSql)).map_err(|error| error.to_string())?);
    let names = request.tools.iter().map(|tool| tool.name.clone()).collect();
    let mut effects = Effects::builtin();
    for tool in request.tools {
        if let Some(effect) = tool.effect {
            effects.insert(tool.name, effect);
        }
    }
    ready(resumed(
        store,
        Session::new(request.session_id),
        policy,
        None,
        &HostTools(effects),
        names,
        &request.request_id,
        prompt,
    ))?
}

fn render(request: Request) -> Result<Outcome, String> {
    let level = Level::new(LEVEL_MIN).ok_or("the lowest zstd level is not a level")?;
    let policy = Policy {
        codec: Codec::Zstd {
            level,
            dictionary: Dictionary::NONE,
        },
        at_risk: AtRisk { max: None },
        seen: Window::Turns(request.resend_turns),
        thinking: ThinkingRetention::Session,
    };
    let prompt = Prompt::from(request.prompt.clone());
    let resumed = match lean(&request, policy, &prompt)? {
        Resumed::Declined(_) => full(request, policy, &prompt)?,
        rendered @ Resumed::Rendered { .. } => rendered,
    };
    let (body, headers) = match resumed {
        Resumed::Declined(reason) => return Ok(Outcome::Declined(reason)),
        Resumed::Rendered { body, headers } => (body, headers),
    };
    let pairs: Vec<(&str, &str)> = headers
        .iter()
        .map(|(name, value)| Ok((name.as_str(), value.to_str().map_err(|e| e.to_string())?)))
        .collect::<Result<_, String>>()?;
    Ok(Outcome::Rendered {
        body,
        headers: serde_json::to_string(&pairs).map_err(|error| error.to_string())?,
    })
}

thread_local! {
    static OUTPUT: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    static RESUMED: std::cell::RefCell<Option<LiveContext>> = const { std::cell::RefCell::new(None) };
}

pub fn take_resumed() -> Option<LiveContext> {
    RESUMED.with_borrow_mut(|cached| cached.take())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn resume(pointer: *mut u8, length: usize) -> usize {
    let bytes = unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(pointer, length)) };
    let outcome = serde_json::from_slice::<Request>(&bytes)
        .map_err(|error| error.to_string())
        .and_then(render);
    let mut out = Vec::new();
    match outcome {
        Ok(Outcome::Rendered { body, headers }) => {
            out.push(RENDERED);
            put(&mut out, headers.as_bytes());
            out.extend_from_slice(body.as_bytes());
        }
        Ok(Outcome::Declined(reason)) => {
            out.push(DECLINED);
            out.extend_from_slice(reason.as_bytes());
        }
        Err(error) => {
            out.push(FAILED);
            out.extend_from_slice(error.as_bytes());
        }
    }
    OUTPUT.with_borrow_mut(|output| *output = out);
    OUTPUT.with_borrow(|output| output.as_ptr() as usize)
}

#[unsafe(no_mangle)]
pub extern "C" fn output_length() -> usize {
    OUTPUT.with_borrow(Vec::len)
}
