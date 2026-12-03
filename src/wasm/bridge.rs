use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::Future,
    rc::Rc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_channel::oneshot;
use futures_executor::{LocalPool, LocalSpawner};
use futures_util::task::LocalSpawnExt;
use nanocode_platform::{Host, LocalFuture};
use serde_json::Value;

#[link(wasm_import_module = "host")]
unsafe extern "C" {
    fn dispatch(id: u32, pointer: *const u8, length: usize);
    fn dispatch_body(
        id: u32,
        pointer: *const u8,
        length: usize,
        body: *const u8,
        body_length: usize,
    );
    fn cancel(id: u32);
    fn clock(monotonic: u32) -> f64;
    fn calendar_date(pointer: *const u8, length: usize) -> u32;
    fn random(pointer: *mut u8, length: usize);
    fn reply(id: u32, pointer: *const u8, length: usize);
    fn panicked(pointer: *const u8, length: usize);
    fn snapshot_length(setup: u64) -> usize;
    fn snapshot_read(setup: u64, pointer: *mut u8, length: usize);
    fn snapshot_write(setup: u64, pointer: *const u8, length: usize);
}

#[cfg(feature = "agents")]
pub struct HostSnapshots;

#[cfg(feature = "agents")]
impl nanocode_code_mode::code_mode::SnapshotStore for HostSnapshots {
    fn load(&self, setup: u64) -> Option<Vec<u8>> {
        let length = unsafe { snapshot_length(setup) };
        if length == 0 {
            return None;
        }
        let mut bytes = vec![0; length];
        unsafe { snapshot_read(setup, bytes.as_mut_ptr(), length) };
        Some(bytes)
    }

    fn save(&self, setup: u64, bytes: Vec<u8>) {
        unsafe { snapshot_write(setup, bytes.as_ptr(), bytes.len()) };
    }
}

thread_local! {
    static POOL: RefCell<LocalPool> = RefCell::new(LocalPool::new());
    static SPAWNER: RefCell<LocalSpawner> = POOL.with(|pool| RefCell::new(pool.borrow().spawner()));
    static PENDING: RefCell<BTreeMap<u32, oneshot::Sender<Reply>>> = const { RefCell::new(BTreeMap::new()) };
    static NEXT: RefCell<u32> = const { RefCell::new(0) };
    static INSTALLED: Cell<bool> = const { Cell::new(false) };
}

pub fn spawn(future: impl Future<Output = ()> + 'static) {
    SPAWNER.with_borrow(|spawner| spawner.spawn_local(future).expect("spawn worker task"));
}

pub(crate) fn save_pool() -> (LocalPool, LocalSpawner) {
    let pool = POOL.with(|p| std::mem::replace(&mut *p.borrow_mut(), LocalPool::new()));
    let fresh = POOL.with(|p| p.borrow().spawner());
    let spawner = SPAWNER.with(|s| std::mem::replace(&mut *s.borrow_mut(), fresh));
    (pool, spawner)
}

pub(crate) fn restore_pool(saved: (LocalPool, LocalSpawner)) {
    POOL.with(|p| *p.borrow_mut() = saved.0);
    SPAWNER.with(|s| *s.borrow_mut() = saved.1);
}

struct Pending(u32);

impl Drop for Pending {
    fn drop(&mut self) {
        if PENDING
            .with_borrow_mut(|pending| pending.remove(&self.0))
            .is_some()
        {
            unsafe { cancel(self.0) };
        }
    }
}

pub enum Reply {
    Json(Value),
    Bytes(Vec<u8>),
}

#[repr(u16)]
#[derive(Clone, Copy)]
pub enum OpTag {
    Wake = 0,
    HttpRead = 1,
    HttpClose = 2,
    Sleep = 10,
    Events = 30,
    LiveEvents = 31,
}

pub fn encode_tag(tag: OpTag) -> Vec<u8> {
    (tag as u16).to_le_bytes().to_vec()
}

pub fn encode_tag_u32(tag: OpTag, value: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(6);
    bytes.extend_from_slice(&(tag as u16).to_le_bytes());
    bytes.extend_from_slice(&value.to_le_bytes());
    bytes
}

pub fn encode_tag_f64(tag: OpTag, value: f64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(10);
    bytes.extend_from_slice(&(tag as u16).to_le_bytes());
    bytes.extend_from_slice(&value.to_le_bytes());
    bytes
}



pub async fn request(request: Value) -> Reply {
    send(encode(&request), None::<&[u8]>).await
}

pub async fn request_binary(bytes: Vec<u8>) -> Reply {
    send(bytes, None::<&[u8]>).await
}

pub async fn call_binary(bytes: Vec<u8>) -> Result<Value, Value> {
    settle(request_binary(bytes).await)
}

pub async fn bytes_binary(bytes: Vec<u8>) -> Result<Option<Vec<u8>>, Value> {
    optional(request_binary(bytes).await)
}

struct Measured(usize);

impl std::io::Write for Measured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn encode(request: &impl serde::Serialize) -> Vec<u8> {
    let mut measured = Measured(0);
    serde_json::to_writer(&mut measured, request).expect("measure host request");
    let mut bytes = Vec::with_capacity(measured.0);
    serde_json::to_writer(&mut bytes, request).expect("encode host request");
    bytes
}

async fn send(bytes: Vec<u8>, body: Option<impl AsRef<[u8]>>) -> Reply {
    let id = NEXT.with_borrow_mut(|next| {
        *next = next
            .checked_add(1)
            .expect("host request identifier overflow");
        *next
    });
    let (sender, receiver) = oneshot::channel();
    PENDING.with_borrow_mut(|pending| pending.insert(id, sender));
    let guard = Pending(id);
    match &body {
        Some(body) => unsafe {
            let body = body.as_ref();
            dispatch_body(id, bytes.as_ptr(), bytes.len(), body.as_ptr(), body.len());
        },
        None => unsafe { dispatch(id, bytes.as_ptr(), bytes.len()) },
    }
    drop(body);
    drop(bytes);
    let response = receiver.await.expect("host request sender dropped");
    drop(guard);
    response
}

pub async fn call(request: Value) -> Result<Value, Value> {
    settle(self::request(request).await)
}

pub async fn call_with(request: &impl serde::Serialize) -> Result<Value, Value> {
    settle(send(encode(request), None::<&[u8]>).await)
}

pub async fn call_bytes_with(
    request: &impl serde::Serialize,
    body: Option<&[u8]>,
) -> Result<Vec<u8>, Value> {
    match send(encode(request), body).await {
        Reply::Bytes(bytes) => Ok(bytes),
        reply => settle(reply).and(Err(Value::from("expected a binary host reply"))),
    }
}

pub async fn call_optional_bytes(request: Value) -> Result<Option<Vec<u8>>, Value> {
    match self::request(request).await {
        Reply::Bytes(bytes) => Ok(Some(bytes)),
        reply => settle(reply).map(|_| None),
    }
}

pub async fn call_with_body(request: Value, body: impl AsRef<[u8]>) -> Result<Value, Value> {
    settle(send(encode(&request), Some(body)).await)
}

pub async fn call_framed(request: Value, body: Option<&[u8]>) -> Result<(Value, Vec<u8>), Value> {
    let mut bytes = match send(encode(&request), body).await {
        Reply::Bytes(bytes) => bytes,
        reply => return settle(reply).and(Err(Value::from("expected a framed host reply"))),
    };
    let start = bytes
        .len()
        .checked_sub(4)
        .and_then(|end| {
            let length = u32::from_le_bytes(bytes[end..].try_into().ok()?) as usize;
            end.checked_sub(length)
        })
        .ok_or_else(|| Value::from("malformed framed host reply"))?;
    let head = serde_json::from_slice(&bytes[start..bytes.len() - 4])
        .map_err(|error| Value::from(format!("malformed framed host reply: {error}")))?;
    bytes.truncate(start);
    Ok((head, bytes))
}

pub fn monotonic_ms() -> f64 {
    unsafe { clock(1) }
}

pub fn local_date(timezone: &str) -> Option<String> {
    let date = unsafe { calendar_date(timezone.as_ptr(), timezone.len()) };
    (date != 0).then(|| {
        format!(
            "{:04}-{:02}-{:02}",
            date / 10_000,
            date / 100 % 100,
            date % 100
        )
    })
}

fn settle(reply: Reply) -> Result<Value, Value> {
    let Reply::Json(mut response) = reply else {
        panic!("expected JSON host response")
    };
    if let Some(error) = response.get_mut("error") {
        Err(error.take())
    } else {
        Ok(response
            .get_mut("ok")
            .expect("host response envelope")
            .take())
    }
}

pub async fn bytes_with(request: Value, body: &[u8]) -> Result<Option<Vec<u8>>, Value> {
    optional(send(encode(&request), Some(body)).await)
}

fn optional(reply: Reply) -> Result<Option<Vec<u8>>, Value> {
    match reply {
        Reply::Bytes(bytes) => Ok(Some(bytes)),
        Reply::Json(response) if response.get("ok") == Some(&Value::Null) => Ok(None),
        Reply::Json(response) => Err(response["error"].clone()),
    }
}

pub fn respond(id: u32, value: &impl serde::Serialize) {
    let bytes = serde_json::to_vec(value).expect("encode command reply");
    unsafe { reply(id, bytes.as_ptr(), bytes.len()) };
}

pub fn install() {
    if INSTALLED.replace(true) {
        return;
    }
    std::panic::set_hook(Box::new(|info| {
        let detail = info.to_string();
        unsafe { panicked(detail.as_ptr(), detail.len()) };
    }));
    nanocode_platform::install(Rc::new(WorkerHost)).expect("install worker host");
}

pub struct WorkerHost;

impl Host for WorkerHost {
    fn spawn_local(&self, future: LocalFuture<'static, ()>) {
        spawn(future);
    }

    fn sleep(&self, duration: Duration) -> LocalFuture<'static, ()> {
        Box::pin(async move {
            call_binary(encode_tag_f64(OpTag::Sleep, duration.as_secs_f64() * 1000.0))
                .await
                .expect("host timer failed");
        })
    }

    fn monotonic_time(&self) -> Duration {
        Duration::from_secs_f64(unsafe { clock(1) } / 1000.0)
    }

    fn system_time(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs_f64(unsafe { clock(0) } / 1000.0)
    }

    fn fill_random(&self, bytes: &mut [u8]) -> std::io::Result<()> {
        unsafe { random(bytes.as_mut_ptr(), bytes.len()) };
        Ok(())
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn allocate(length: usize) -> *mut u8 {
    Box::into_raw(vec![0u8; length].into_boxed_slice()).cast()
}

pub unsafe fn take_bytes(pointer: *mut u8, length: usize) -> Box<[u8]> {
    unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(pointer, length)) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn complete(id: u32, pointer: *mut u8, length: usize) {
    let bytes = unsafe { take_bytes(pointer, length) };
    let response = serde_json::from_slice(&bytes).expect("decode host response");
    if let Some(sender) = PENDING.with_borrow_mut(|pending| pending.remove(&id)) {
        let _ = sender.send(Reply::Json(response));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn complete_bytes(id: u32, pointer: *mut u8, length: usize) {
    let bytes = unsafe { take_bytes(pointer, length) }.into_vec();
    if let Some(sender) = PENDING.with_borrow_mut(|pending| pending.remove(&id)) {
        let _ = sender.send(Reply::Bytes(bytes));
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn poll() {
    POOL.with(|pool| pool.borrow_mut().run_until_stalled());
}
