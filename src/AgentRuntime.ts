import * as Contracts from './Contracts.ts'
import * as Mcp from './Mcp.ts'
import * as Resume from './internal/Resume.ts'
import * as Utf8 from './internal/Utf8.ts'
import * as Timing from './Timing.ts'

type Cold = {
  config: Record<string, unknown>
  endpoint: string
  session_id: string
  tools: readonly Contracts.HostTool[]
  used: boolean
}

type Pending = { resolve(value: unknown): void; reject(reason: unknown): void }

type Speculative = {
  body: Uint8Array
  controller: AbortController
  endpoint: string
  headers: string
  response: Promise<Response>
}

type Upload = { length: number; writer: WritableStreamDefaultWriter<Uint8Array>; written: number }

const NULL_CELL = 0xffffffff

const maxTimerMs = 2 ** 31 - 1

const noop = () => {}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  const length = left.byteLength
  if (length !== right.byteLength) return false
  if (left === right) return true
  const aligned = (left.byteOffset & 3) === 0 && (right.byteOffset & 3) === 0 ? length >>> 2 : 0
  if (aligned > 0) {
    const a = new Uint32Array(left.buffer, left.byteOffset, aligned)
    const b = new Uint32Array(right.buffer, right.byteOffset, aligned)
    for (let index = 0; index < aligned; index++) if (a[index] !== b[index]) return false
  }
  for (let index = aligned << 2; index < length; index++)
    if (left[index] !== right[index]) return false
  return true
}

const binaryOpNames: Record<number, string> = {
  0: 'wake',
  1: 'http_read',
  2: 'http_close',
  10: 'sleep',
  20: 'http_start',
  21: 'turn_finished',
}

const okReply: { ok: unknown } = { ok: null }
const errorReply: { error: unknown } = { error: null }

type Socket = {
  socket: Contracts.MessageSocket
  spare: Contracts.SpareSocket
  idle: number
  frames: (string | null)[]
  state:
    | { phase: 'closed'; reason: string }
    | { phase: 'idle' }
    | { phase: 'waiting'; waiter: { id: number; resolve(value: unknown): void } }
  watchers: (() => void)[]
  timing: Contracts.ModelTiming
}

export type Metrics = {
  wasm_memory_bytes: number
  timing: {
    runtime_id: string
    started_at: number
    elapsed_ms: number
    spans: Timing.Snapshot
    checkpoints: Timing.Snapshot
    models: Contracts.ModelTiming[]
  }
  initializations: number
  runs: number
  completed: number
  failed: number
  cancelled: number
  retries: number
  waits: number
  resumes: number
  rejected_runs: number
  cancellations: number
  host_calls: number
  store_calls: number
  log_calls: number
  resumes_adopted: number
  resumes_declined: number
  resumes_missed: number
  model_requests: number
  model_sockets: number
  socket_sends: number
  socket_frames: number
  tool_calls: number
  body_reads: number
  event_batches: number
  events: number
  host_cancellations: number
  dropped_replies: number
  disposals: number
  bridge_request_bytes: number
  bridge_reply_bytes: number
}

type BodyPusher = {
  begin(slot: number, length: number): void
  drop(slot: number): void
  push(slot: number, pointer: number, length: number): void
  pushCache(slot: number, lo: number, hi: number, pointer: number, length: number): void
  pushCached(slot: number, lo: number, hi: number): number
  take(slot: number): Uint8Array | ReadableStream<Uint8Array>
  chunkPut(lo: number, hi: number, pointer: number, length: number): number
  chunkLength(lo: number, hi: number): number
  chunkGet(lo: number, hi: number, pointer: number, length: number): number
  chunkRead(lo: number, hi: number, at: number, pointer: number, length: number): number
  chunkDrop(lo: number, hi: number): void
  clear(): void
}

function createBodyPusher(readBytes: (pointer: number, length: number) => Uint8Array): BodyPusher {
  const chunks = new Map<number, Uint8Array>()
  const maxPooledBytes = 64 * 1024
  let pool: Uint8Array | undefined
  const poolCached = new Map<number, { length: number; offset: number }>()
  let prefixEnd = 0
  type Slot = {
    bytes: Uint8Array | undefined
    offset: number
    pooled: boolean
    parts: Uint8Array[]
    tail: Uint8Array | undefined
    tailLen: number
    total: number
  }
  const pushed = new Map<number, Slot>()
  const tailBlockBytes = 16384
  const streamThresholdBytes = 64 * 1024
  const streamBlockBytes = 256 * 1024
  const streamCoalesceBytes = 64 * 1024

  const key = (lo: number, hi: number) => (hi >>> 0) * 4294967296 + (lo >>> 0)

  const invalidatePoolFrom = (offset: number) => {
    if (offset >= prefixEnd) return
    for (const [id, entry] of poolCached) {
      if (entry.offset + entry.length > offset) poolCached.delete(id)
    }
    prefixEnd = offset
  }

  const ensurePool = (length: number) => {
    if (pool && pool.byteLength >= length) return pool
    const current = pool ? pool.byteLength : 0
    const grown =
      current === 0
        ? Math.max(length, 16384)
        : Math.min(maxPooledBytes, Math.max(length, current * 2))
    const next = new Uint8Array(grown)
    if (pool && prefixEnd > 0) next.set(pool.subarray(0, prefixEnd))
    pool = next
    return pool
  }

  const flushTail = (slot: Slot) => {
    if (slot.tail && slot.tailLen > 0) {
      slot.parts.push(slot.tail.subarray(0, slot.tailLen))
      slot.tail = undefined
      slot.tailLen = 0
    }
  }

  const spillPooled = (slot: Slot) => {
    if (!slot.pooled) return
    slot.pooled = false
    if (slot.bytes && slot.offset > 0) {
      slot.parts.push(slot.bytes.slice(0, slot.offset))
      slot.total = slot.offset
    }
    slot.bytes = undefined
    slot.offset = 0
    pool = undefined
    poolCached.clear()
    prefixEnd = 0
  }

  return {
    begin: (slot: number, length: number) => {
      if (pushed.size === 0 && length > 0 && length <= maxPooledBytes) {
        const backing = ensurePool(length)
        pushed.set(slot, {
          bytes: new Uint8Array(backing.buffer, 0, length),
          offset: 0,
          parts: [],
          pooled: true,
          tail: undefined,
          tailLen: 0,
          total: 0,
        })
        return
      }
      if (length > maxPooledBytes) {
        pool = undefined
        poolCached.clear()
        prefixEnd = 0
      }
      pushed.set(slot, {
        bytes: undefined,
        offset: 0,
        parts: [],
        pooled: false,
        tail: undefined,
        tailLen: 0,
        total: 0,
      })
    },
    drop: (slot: number) => {
      pushed.delete(slot)
    },
    push: (slot: number, pointer: number, length: number) => {
      const target = pushed.get(slot)
      if (!target || length === 0) return
      const src = readBytes(pointer, length)
      if (target.pooled && target.bytes) {
        const end = target.offset + length
        if (end <= target.bytes.byteLength) {
          if (end <= prefixEnd && bytesEqual(target.bytes.subarray(target.offset, end), src)) {
            target.offset = end
            return
          }
          invalidatePoolFrom(target.offset)
          target.bytes.set(src, target.offset)
          target.offset = end
          if (end > prefixEnd) prefixEnd = end
          return
        }
        spillPooled(target)
      }
      target.total += length
      if (length >= tailBlockBytes) {
        flushTail(target)
        target.parts.push(src.slice())
        return
      }
      if (!target.tail || target.tail.byteLength - target.tailLen < length) {
        flushTail(target)
        target.tail = new Uint8Array(tailBlockBytes)
        target.tailLen = 0
      }
      target.tail.set(src, target.tailLen)
      target.tailLen += length
    },
    pushCache: (slot: number, lo: number, hi: number, pointer: number, length: number) => {
      const target = pushed.get(slot)
      if (!target || length === 0) return
      if (target.pooled && target.bytes) {
        const end = target.offset + length
        if (end <= target.bytes.byteLength) {
          const src = readBytes(pointer, length)
          invalidatePoolFrom(target.offset)
          target.bytes.set(src, target.offset)
          poolCached.set(key(lo, hi), { length, offset: target.offset })
          target.offset = end
          if (end > prefixEnd) prefixEnd = end
          return
        }
        spillPooled(target)
      }
      flushTail(target)
      const copy = readBytes(pointer, length).slice()
      chunks.set(key(lo, hi), copy)
      target.parts.push(copy)
      target.total += length
    },
    pushCached: (slot: number, lo: number, hi: number) => {
      const target = pushed.get(slot)
      if (!target) return 0
      if (target.pooled && target.bytes) {
        const entry = poolCached.get(key(lo, hi))
        if (
          entry &&
          entry.offset === target.offset &&
          target.offset + entry.length <= target.bytes.byteLength
        ) {
          target.offset += entry.length
          return entry.length
        }
        return 0
      }
      const chunk = chunks.get(key(lo, hi))
      if (!chunk) return 0
      flushTail(target)
      target.parts.push(chunk)
      target.total += chunk.byteLength
      return chunk.byteLength
    },
    take: (slot: number) => {
      const target = pushed.get(slot)
      pushed.delete(slot)
      if (!target) return new Uint8Array(0)
      if (target.pooled && target.bytes) {
        return target.bytes.slice(0, target.offset)
      }
      if (target.total === 0) return new Uint8Array(0)
      flushTail(target)
      if (target.parts.length === 1) return target.parts[0]!
      if (target.total <= streamThresholdBytes) {
        const merged = new Uint8Array(target.total)
        let offset = 0
        for (const part of target.parts) {
          merged.set(part, offset)
          offset += part.byteLength
        }
        return merged
      }
      const parts = target.parts
      let index = 0
      return new ReadableStream<Uint8Array>({
        pull(controller) {
          if (index >= parts.length) {
            controller.close()
            return
          }
          const first = parts[index]!
          if (first.byteLength >= streamCoalesceBytes || index + 1 >= parts.length) {
            index++
            controller.enqueue(first)
            return
          }
          let end = index
          let size = 0
          while (end < parts.length) {
            const next = parts[end]!
            if (size > 0 && next.byteLength >= streamCoalesceBytes) break
            if (size > 0 && size + next.byteLength > streamBlockBytes) break
            size += next.byteLength
            end++
            if (size >= streamBlockBytes) break
          }
          if (end - index === 1) {
            index++
            controller.enqueue(first)
            return
          }
          const merged = new Uint8Array(size)
          let offset = 0
          while (index < end) {
            const part = parts[index++]!
            merged.set(part, offset)
            offset += part.byteLength
          }
          controller.enqueue(merged)
        },
      })
    },
    chunkPut: (lo: number, hi: number, pointer: number, length: number) => {
      chunks.set(key(lo, hi), readBytes(pointer, length).slice())
      return 1
    },
    chunkLength: (lo: number, hi: number) => {
      const chunk = chunks.get(key(lo, hi))
      return chunk ? chunk.byteLength : -1
    },
    chunkGet: (lo: number, hi: number, pointer: number, length: number) => {
      const chunk = chunks.get(key(lo, hi))
      if (!chunk || chunk.byteLength !== length) return 0
      readBytes(pointer, length).set(chunk)
      return chunk.byteLength
    },
    chunkRead: (lo: number, hi: number, at: number, pointer: number, length: number) => {
      const chunk = chunks.get(key(lo, hi))
      if (!chunk || at + length > chunk.byteLength) return 0
      readBytes(pointer, length).set(chunk.subarray(at, at + length))
      return 1
    },
    chunkDrop: (lo: number, hi: number) => {
      chunks.delete(key(lo, hi))
    },
    clear: () => {
      chunks.clear()
      pushed.clear()
      pool = undefined
      poolCached.clear()
      prefixEnd = 0
    },
  }
}

const snapshots = new WeakMap<WebAssembly.Module, Map<bigint, Uint8Array>>()

const sharedEncoder = new TextEncoder()

const sharedDecoder = new TextDecoder()

function instantiateModule(
  module: WebAssembly.Module,
  imports: WebAssembly.Imports,
): WebAssembly.Instance | Promise<WebAssembly.Instance> {
  try {
    return new WebAssembly.Instance(module, imports)
  } catch {
    return WebAssembly.instantiate(module, imports)
  }
}

export async function localEngine(
  module: WebAssembly.Module,
  host: Contracts.EngineHost,
): Promise<Contracts.Engine> {
  type Exports = {
    memory: WebAssembly.Memory
    allocate(length: number): number
    output_length(): number
    poll(): void
    resume(pointer: number, length: number): number
  } & Record<Contracts.EngineCall, (id: number, pointer: number, length: number) => void>
  let exports: Exports | undefined
  let sql: ((statements: Uint8Array) => Uint8Array) | undefined
  let reply: Uint8Array = new Uint8Array(0)
  const stored = snapshots.get(module) ?? new Map<bigint, Uint8Array>()
  snapshots.set(module, stored)
  const bytes = (pointer: number, length: number) =>
    new Uint8Array(exports!.memory.buffer, pointer, length)
  const pusher = createBodyPusher(bytes)
  const imports = {
    body_begin: (slot: number, length: number) => pusher.begin(slot, length),
    body_drop: (slot: number) => pusher.drop(slot),
    body_push: (slot: number, pointer: number, length: number) =>
      pusher.push(slot, pointer, length),
    body_push_cache: (slot: number, lo: number, hi: number, pointer: number, length: number) =>
      pusher.pushCache(slot, lo, hi, pointer, length),
    body_push_cached: (slot: number, lo: number, hi: number) => pusher.pushCached(slot, lo, hi),
    chunk_put: (lo: number, hi: number, pointer: number, length: number) =>
      pusher.chunkPut(lo, hi, pointer, length),
    chunk_length: (lo: number, hi: number) => pusher.chunkLength(lo, hi),
    chunk_get: (lo: number, hi: number, pointer: number, length: number) =>
      pusher.chunkGet(lo, hi, pointer, length),
    chunk_read: (lo: number, hi: number, at: number, pointer: number, length: number) =>
      pusher.chunkRead(lo, hi, at, pointer, length),
    chunk_drop: (lo: number, hi: number) => pusher.chunkDrop(lo, hi),
    row_read: (key: number, keyLength: number, pointer: number, length: number) => {
      const body = host.rowRead?.(bytes(key, keyLength).slice(), length)
      if (!body || body.byteLength !== length) return 0
      bytes(pointer, length).set(body)
      return 1
    },
    dispatch: (id: number, pointer: number, length: number) =>
      host.dispatch(id, bytes(pointer, length)),
    dispatch_body: (
      id: number,
      pointer: number,
      length: number,
      body: number,
      bodyLength: number,
    ) => host.dispatch(id, bytes(pointer, length), bytes(body, bodyLength).slice()),
    dispatch_pushed: (id: number, pointer: number, length: number, slot: number) =>
      host.dispatch(id, bytes(pointer, length), pusher.take(slot)),
    cancel: (id: number) => host.cancel(id),
    clock: (monotonic: number) => (monotonic ? performance.now() : Date.now()),
    calendar_date: (pointer: number, length: number) =>
      calendarDate(sharedDecoder.decode(bytes(pointer, length))),
    random: (pointer: number, length: number) => {
      crypto.getRandomValues(bytes(pointer, length))
    },
    reply: (id: number, pointer: number, length: number) => host.reply(id, bytes(pointer, length)),
    panicked: (pointer: number, length: number) => host.panicked(bytes(pointer, length)),
    snapshot_length: (setup: bigint) => stored.get(setup)?.length ?? 0,
    snapshot_read: (setup: bigint, pointer: number, length: number) => {
      bytes(pointer, length).set(stored.get(setup)!)
    },
    snapshot_write: (setup: bigint, pointer: number, length: number) => {
      stored.set(setup, bytes(pointer, length).slice())
    },
  }
  const resume = {
    sql: (pointer: number, length: number) => {
      if (!sql) throw new Error('the resume path reads SQL only while it renders')
      reply = sql(bytes(pointer, length).slice())
      return reply.byteLength
    },
    sql_read: (pointer: number) => {
      bytes(pointer, reply.byteLength).set(reply)
    },
  }
  const instance = await instantiateModule(module, { host: imports, resume })
  const wasm = instance.exports as unknown as Exports
  exports = wasm
  return {
    close() {
      exports = undefined
      sql = undefined
      reply = new Uint8Array(0)
      pusher.clear()
    },
    get memoryBytes() {
      return wasm.memory.buffer.byteLength
    },
    enter(call, id, length, fill) {
      if (call && fill) {
        const pointer = wasm.allocate(length)
        fill(new Uint8Array(wasm.memory.buffer, pointer, length))
        wasm[call](id, pointer, length)
      }
      wasm.poll()
    },
    resume(input, read) {
      sql = read
      try {
        const pointer = wasm.allocate(input.byteLength)
        new Uint8Array(wasm.memory.buffer, pointer, input.byteLength).set(input)
        const at = wasm.resume(pointer, input.byteLength)
        return new Uint8Array(wasm.memory.buffer, at, wasm.output_length()).slice()
      } finally {
        sql = undefined
        reply = new Uint8Array(0)
      }
    },
  }
}

// A gate log session needs a resend window and refuses to open without one. A host that
// names none gets the window the turn log keeps without one: Policy::default's 16
// finished turns.
const gateLogRetainedTurns = 16

async function create(
  module: WebAssembly.Module,
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
) {
  const state: {
    runtimeId: string
    startedAt: number
    started: number
    timings: { record(name: string, milliseconds: number): void; snapshot(): Timing.Snapshot }
    checkpointTimings: {
      record(name: string, milliseconds: number): void
      snapshot(): Timing.Snapshot
    }
    models: Contracts.RuntimeTiming[]
    modelCursor: number
    modelCount: number
    engine: Contracts.Engine
    encoder: TextEncoder
    decoder: TextDecoder
    inflight: Map<number, () => void>
    sleeps: Set<number>
    bodies: Map<
      number,
      {
        reader: ReadableStreamDefaultReader<Uint8Array>
        timing: Contracts.ModelTiming
        controller: AbortController | null
        upload: number | undefined
      }
    >
    sockets: Map<number, Socket>
    commands: Map<number, Pending>
    uploads: Map<number, Upload>
    uploadFailures: Map<number, Error>
    watchers: Set<() => void>
    counters: Omit<Metrics, 'timing' | 'wasm_memory_bytes'>
    nextBody: number
    nextSocket: number
    nextCommand: number
    depth: number
    stopped: boolean
    failure: Error | undefined
    disposal: Promise<void> | undefined
    attached: Set<string>
    options: Partial<Contracts.RuntimeOptions> &
      Contracts.HostOptions & {
        handSend?(text: string, connection: number): void
        handFailed?(reason: string, connection: number): void
        handCapabilities?: Contracts.HandCapability[]
      }
    sql: Contracts.SqlHost
    hands: boolean
    mcpUnavailable: readonly string[]
    remote: boolean
    subscription: boolean
    opened: boolean
    queries: Map<number, string>
    cold: Cold | undefined
    speculative: Speculative | undefined
    warming: Promise<void> | undefined
    lastInit: Record<string, unknown> | undefined
    recycling: boolean
    recycleFloor: number
    opNames: Map<string, { queue: string; host: string }>
  } = {
    runtimeId: Contracts.sessionUuid(),
    startedAt: Date.now(),
    started: performance.now(),
    timings: Timing.create(),
    checkpointTimings: Timing.create(),
    models: Array.from(
      { length: Contracts.recentModelLimit },
      (): Contracts.RuntimeTiming => ({
        runtime_id: '',
        dispatch_id: 0,
        started_ms: 0,
        body_read_wait_ms: 0,
        body_reads: 0,
        bytes: 0,
        max_chunk_gap_ms: 0,
      }),
    ),
    modelCursor: 0,
    modelCount: 0,
    engine: undefined as unknown as Contracts.Engine,
    encoder: new TextEncoder(),
    decoder: new TextDecoder(),
    inflight: new Map<number, () => void>(),
    sleeps: new Set<number>(),
    bodies: new Map<
      number,
      {
        reader: ReadableStreamDefaultReader<Uint8Array>
        timing: Contracts.ModelTiming
        controller: AbortController | null
        upload: number | undefined
      }
    >(),
    sockets: new Map<number, Socket>(),
    commands: new Map<number, Pending>(),
    uploads: new Map<number, Upload>(),
    uploadFailures: new Map<number, Error>(),
    watchers: new Set<() => void>(),
    counters: {
      initializations: 0,
      runs: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
      retries: 0,
      waits: 0,
      resumes: 0,
      rejected_runs: 0,
      cancellations: 0,
      host_calls: 0,
      store_calls: 0,
      log_calls: 0,
      resumes_adopted: 0,
      resumes_declined: 0,
      resumes_missed: 0,
      model_requests: 0,
      model_sockets: 0,
      socket_sends: 0,
      socket_frames: 0,
      tool_calls: 0,
      body_reads: 0,
      event_batches: 0,
      events: 0,
      host_cancellations: 0,
      dropped_replies: 0,
      disposals: 0,
      bridge_request_bytes: 0,
      bridge_reply_bytes: 0,
    },
    nextBody: 0,
    nextSocket: 0,
    nextCommand: 0,
    depth: 0,
    stopped: false,
    failure: undefined as unknown as Error | undefined,
    disposal: undefined as unknown as Promise<void> | undefined,
    attached: new Set<string>(),
    options: undefined as unknown as Partial<Contracts.RuntimeOptions> &
      Contracts.HostOptions & {
        handSend?(text: string, connection: number): void
        handFailed?(reason: string, connection: number): void
        handCapabilities?: Contracts.HandCapability[]
      },
    sql: undefined as unknown as Contracts.SqlHost,
    hands: false,
    mcpUnavailable: [],
    remote: false,
    subscription: false,
    opened: false,
    queries: new Map<number, string>(),
    cold: undefined,
    speculative: undefined,
    warming: undefined,
    lastInit: undefined,
    recycling: false,
    recycleFloor: 0,
    opNames: new Map<string, { queue: string; host: string }>(),
  }
  state.sql = sql
  state.options = options
  const hostOptions =
    options.log_retained_turns === undefined
      ? { ...options, log_retained_turns: gateLogRetainedTurns }
      : options
  const recycleBytes = hostOptions.recycle_wasm_bytes ?? 0
  const compactRecycleBytes =
    hostOptions.recycle_wasm_bytes ??
    ((hostOptions.gate_shard !== undefined || soleWriter(sql)) && hostOptions.engine === undefined
      ? 12 * 1024 * 1024
      : 0)
  const internal = {
    async shutdown(): Promise<void> {
      state.counters.disposals++
      let failure: unknown
      if (!state.stopped) internal.releaseSpares()
      if (!state.stopped && state.opened) {
        try {
          await internal.command('dispose', {})
        } catch (error) {
          failure = error
        }
      }
      internal.terminate(new Error('agent runtime disposed'))
      await state.options.remote?.dispose()
      if (failure !== undefined) throw failure
    },

    accept(id: number, bytes: Uint8Array, body?: Uint8Array | ReadableStream<Uint8Array>) {
      const received = performance.now()
      state.counters.bridge_request_bytes +=
        bytes.byteLength + (body instanceof Uint8Array ? body.byteLength : 0)
      state.counters.host_calls++
      if (id === 0) {
        const request = JSON.parse(state.decoder.decode(bytes))
        state.timings.record('bridge.decode', performance.now() - received)
        if (request.op === 'events') {
          state.counters.event_batches++
          state.counters.events += request.events.length
          state.options.published?.(request.events, request.bytes)
          internal.notify()
        } else if (request.op === 'live_events') {
          state.options.live?.(request.events)
        }
        return
      }
      state.inflight.set(id, noop)
      const tag = bytes.byteLength >= 2 ? bytes[0]! | (bytes[1]! << 8) : 0xffff
      if (tag <= 0x7f) {
        state.timings.record('bridge.decode', performance.now() - received)
        void internal.dispatchBinary(id, tag, bytes, received)
        return
      }
      const request = JSON.parse(state.decoder.decode(bytes))
      if (body) request.body = body
      state.timings.record('bridge.decode', performance.now() - received)
      void internal.dispatch(id, request, received)
    },

    async dispatch(id: number, request: { op: string }, received: number): Promise<void> {
      const names = state.opNames.get(request.op) ?? internal.cacheOp(request.op)
      const started = performance.now()
      state.timings.record(names.queue, started - received)
      try {
        const result = await internal.execute(id, request)
        internal.completeOk(id, result)
      } catch (error) {
        internal.completeError(id, error)
      } finally {
        state.timings.record(names.host, performance.now() - started)
      }
    },

    async dispatchBinary(
      id: number,
      tag: number,
      raw: Uint8Array,
      received: number,
    ): Promise<void> {
      const op = binaryOpNames[tag]
      if (!op) {
        const request = JSON.parse(state.decoder.decode(raw.subarray(2)))
        void internal.dispatch(id, request, received)
        return
      }
      const names = state.opNames.get(op) ?? internal.cacheOp(op)
      const started = performance.now()
      state.timings.record(names.queue, started - received)
      try {
        let result: unknown
        switch (tag) {
          case 0:
            internal.notify()
            state.options.wake?.()
            result = null
            break
          case 1: {
            const bodyId = raw[2]! | (raw[3]! << 8) | (raw[4]! << 16) | (raw[5]! << 24)
            const body = state.bodies.get(bodyId)
            if (!body) throw new Error('provider response body is closed')
            const { reader, timing } = body
            state.counters.body_reads++
            internal.onCancel(id, () => {
              state.bodies.delete(bodyId)
              internal.finishModel(timing, 'cancelled')
              void reader.cancel().catch(() => undefined)
              body.controller?.abort()
            })
            const readStarted = performance.now()
            let chunk: ReadableStreamReadResult<Uint8Array>
            try {
              chunk = await reader.read()
            } catch (error) {
              internal.finishModel(timing, 'failed')
              throw error
            } finally {
              timing.body_read_wait_ms += performance.now() - readStarted
              timing.body_reads++
            }
            if (chunk.done) {
              state.bodies.delete(bodyId)
              reader.releaseLock()
              internal.finishModel(timing, 'eof')
              result = null
            } else {
              const at = internal.elapsed() - timing.started_ms
              if (chunk.value.byteLength) timing.first_byte_ms ??= at
              if (timing.last_byte_ms !== undefined)
                timing.max_chunk_gap_ms = Math.max(
                  timing.max_chunk_gap_ms,
                  at - timing.last_byte_ms,
                )
              timing.last_byte_ms = at
              timing.bytes += chunk.value.byteLength
              result = chunk.value
            }
            break
          }
          case 2: {
            const bodyId = raw[2]! | (raw[3]! << 8) | (raw[4]! << 16) | (raw[5]! << 24)
            const body = state.bodies.get(bodyId)
            if (body) {
              state.bodies.delete(bodyId)
              internal.finishModel(body.timing, 'closed')
              void body.reader.cancel().catch(() => undefined)
              body.controller?.abort()
            }
            result = null
            break
          }
          case 10: {
            state.sleeps.add(id)
            const view = new DataView(raw.buffer, raw.byteOffset + 2, 8)
            const milliseconds = view.getFloat64(0, true)
            const sleep = state.options.sleep
            if (sleep) {
              const controller = new AbortController()
              internal.onCancel(id, () => controller.abort())
              await sleep(milliseconds, controller.signal)
              result = null
              break
            }
            result = await new Promise((resolve) => {
              let timer: ReturnType<typeof setTimeout>
              const arm = (ms: number) => {
                timer =
                  ms > maxTimerMs
                    ? setTimeout(() => arm(ms - maxTimerMs), maxTimerMs)
                    : setTimeout(() => resolve(null), ms)
              }
              arm(milliseconds)
              internal.onCancel(id, () => {
                clearTimeout(timer)
              })
            })
            break
          }
          default: {
            const request = JSON.parse(state.decoder.decode(raw.subarray(2)))
            request.op = op
            result = await internal.execute(id, request)
          }
        }
        internal.completeOk(id, result)
      } catch (error) {
        internal.completeError(id, error)
      } finally {
        state.timings.record(names.host, performance.now() - started)
      }
    },

    cacheOp(op: string): { queue: string; host: string } {
      const names = { queue: 'queue.' + op, host: 'host.' + op }
      state.opNames.set(op, names)
      return names
    },

    engineHost(): Contracts.EngineHost {
      return {
        dispatch: (id, request, body) => internal.accept(id, request, body),
        cancel: (id) => {
          const cancel = state.inflight.get(id)
          if (!cancel) return
          state.inflight.delete(id)
          state.sleeps.delete(id)
          state.counters.host_cancellations++
          cancel()
        },
        reply: (id, bytes) => {
          const reply = JSON.parse(state.decoder.decode(bytes))
          const pending = state.commands.get(id)
          if (!pending) return
          state.commands.delete(id)
          if ('error' in reply) pending.reject(new Error(String(reply.error)))
          else pending.resolve(reply.ok)
          internal.notify()
        },
        panicked: (bytes) => {
          internal.fail(new Error(state.decoder.decode(bytes)))
        },
        rowRead: (key, length) => {
          if (state.sql.sync_reads !== true) return null
          const rows = state.sql.transaction(
            'log',
            'gate_row_read',
            [['SELECT body FROM mws_template WHERE digest = ?', key.buffer as ArrayBuffer]],
            'read',
          )
          if (rows instanceof Promise) return null
          const body = rows[0]?.[0]?.[0]
          if (!(body instanceof ArrayBuffer) || body.byteLength !== length) return null
          return new Uint8Array(body)
        },
      }
    },

    children(): Contracts.ChildHost {
      if (!state.options.children) throw new Error('remote children are not configured')
      return state.options.children
    },

    onCancel(id: number, cancel: () => void) {
      if (state.inflight.has(id)) state.inflight.set(id, cancel)
      else cancel()
    },

    live(id: number) {
      return !state.stopped && state.inflight.has(id)
    },

    async execute(id: number, request: any): Promise<unknown> {
      if (!internal.live(id) && (state.stopped || request.op !== 'tool_call')) return null
      if (request.op.startsWith('remote_')) {
        if (!state.options.remote) throw new Error('remote executor is not configured')
        internal.onCancel(id, () => state.options.remote!.cancel(id))
        return state.options.remote.execute(request, id)
      }
      switch (request.op) {
        case 'hand_send': {
          state.options.handSend?.(request.text, request.connection)
          return null
        }
        case 'hand_failed': {
          state.options.handFailed?.(request.reason, request.connection)
          return null
        }
        case 'hand_capabilities':
          return Promise.all(
            (state.options.handCapabilities ?? []).map(async (capability) => ({
              name: capability.name,
              description: capability.description,
              tools: capability.tools ?? [],
              permission: await capability.permission(),
            })),
          )
        case 'hand_request_capability': {
          const capability = state.options.handCapabilities?.find(
            (candidate) => candidate.name === request.name,
          )
          if (!capability)
            throw new Error(`this hand offers no capability named \`${request.name}\``)
          return capability.request
            ? await capability.request(request.reason)
            : await capability.permission()
        }
        case 'wake':
          internal.notify()
          state.options.wake?.()
          return null
        case 'sleep': {
          state.sleeps.add(id)
          const sleep = state.options.sleep
          if (sleep) {
            const controller = new AbortController()
            internal.onCancel(id, () => controller.abort())
            return sleep(request.milliseconds, controller.signal).then(() => null)
          }
          return new Promise((resolve) => {
            let timer: ReturnType<typeof setTimeout>
            const arm = (milliseconds: number) => {
              timer =
                milliseconds > maxTimerMs
                  ? setTimeout(() => arm(milliseconds - maxTimerMs), maxTimerMs)
                  : setTimeout(() => resolve(null), milliseconds)
            }
            arm(request.milliseconds)
            internal.onCancel(id, () => {
              clearTimeout(timer)
              resolve(null)
            })
          })
        }
        case 'http_start': {
          if (!state.options.dispatch) throw new Error('agent runtime is not open')
          state.counters.model_requests++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const timing = internal.allocateModel({
            runtime_id: state.runtimeId,
            dispatch_id: id,
            origin: URL.parse(request.endpoint)?.origin,
            provider: request.provider ?? null,
            started_ms: internal.elapsed(),
          })
          const upload: number | undefined = request.upload
          const body: Uint8Array | ReadableStream<Uint8Array> =
            upload === undefined ? request.body : internal.openUpload(upload, request.length)
          if (upload !== undefined)
            controller.signal.addEventListener(
              'abort',
              () => internal.closeUpload(upload, new Error('request cancelled')),
              { once: true },
            )
          let response: Response
          const speculative = state.speculative
          state.speculative = undefined
          try {
            const sent =
              speculative === undefined
                ? body
                : body instanceof Uint8Array
                  ? body
                  : await internal.collect(body, request.length)
            const adopted =
              speculative === undefined
                ? undefined
                : await internal.adopt(speculative, request, sent as Uint8Array, controller.signal)
            response =
              adopted ??
              (await state.options.dispatch(
                {
                  provider: request.provider,
                  endpoint: request.endpoint,
                  method: request.method ?? 'POST',
                  headers: request.headers,
                  body: sent,
                  length: sent instanceof Uint8Array ? sent.byteLength : request.length,
                  origin: request.origin ?? null,
                  subagent: request.subagent ?? null,
                },
                controller.signal,
                timing,
              ))
          } catch (error) {
            const failure = upload === undefined ? undefined : state.uploadFailures.get(upload)
            if (upload !== undefined) {
              state.uploadFailures.delete(upload)
              internal.closeUpload(upload, error)
            }
            internal.finishModel(timing, controller.signal.aborted ? 'cancelled' : 'failed')
            throw failure ?? error
          }
          if (upload !== undefined) state.uploadFailures.delete(upload)
          timing.headers_ms = internal.elapsed() - timing.started_ms
          timing.status = response.status
          const source = response.headers.get('x-nanocode-mcp-source')
          if (source) timing.diagnostic = source
          if (!internal.live(id)) {
            void response.body?.cancel().catch(() => undefined)
            internal.finishModel(timing, 'cancelled')
            return null
          }
          if (response.status >= 300 && response.status < 400) {
            void response.body?.cancel().catch(() => undefined)
            internal.finishModel(timing, 'failed')
            throw new Error('provider redirect rejected')
          }
          const responseBody = ++state.nextBody
          const reader = (
            response.body ??
            new ReadableStream<Uint8Array>({ start: (controller) => controller.close() })
          ).getReader()
          const held = request.provider == null ? controller : null
          state.bodies.set(responseBody, { reader, timing, controller: held, upload })
          internal.onCancel(id, () => {
            if (!state.bodies.delete(responseBody)) return
            internal.finishModel(timing, 'cancelled')
            if (upload !== undefined) internal.closeUpload(upload, new Error('request cancelled'))
            void reader.cancel().catch(() => undefined)
            held?.abort()
          })
          return { id: responseBody, status: response.status, headers: [...response.headers] }
        }
        case 'http_read': {
          const body = state.bodies.get(request.id)
          if (!body) throw new Error('provider response body is closed')
          const { reader, timing } = body
          state.counters.body_reads++
          internal.onCancel(id, () => {
            state.bodies.delete(request.id)
            internal.finishModel(timing, 'cancelled')
            void reader.cancel().catch(() => undefined)
            body.controller?.abort()
          })
          const readStarted = performance.now()
          let chunk: ReadableStreamReadResult<Uint8Array>
          try {
            chunk = await reader.read()
          } catch (error) {
            internal.finishModel(timing, 'failed')
            throw error
          } finally {
            timing.body_read_wait_ms += performance.now() - readStarted
            timing.body_reads++
          }
          if (chunk.done) {
            state.bodies.delete(request.id)
            reader.releaseLock()
            internal.finishModel(timing, 'eof')
            return null
          }
          const at = internal.elapsed() - timing.started_ms
          if (chunk.value.byteLength) timing.first_byte_ms ??= at
          if (timing.last_byte_ms !== undefined)
            timing.max_chunk_gap_ms = Math.max(timing.max_chunk_gap_ms, at - timing.last_byte_ms)
          timing.last_byte_ms = at
          timing.bytes += chunk.value.byteLength
          return chunk.value
        }
        case 'http_write': {
          const upload = state.uploads.get(request.upload)
          if (!upload) throw new Error('request body is closed')
          const chunk: Uint8Array = request.body
          upload.written += chunk.byteLength
          if (upload.written > upload.length) {
            const error = new Error(`request body exceeds its ${upload.length}-byte length`)
            internal.closeUpload(request.upload, error)
            throw error
          }
          await upload.writer.write(chunk.slice())
          return null
        }
        case 'http_finish': {
          const upload = state.uploads.get(request.upload)
          if (!upload) throw new Error('request body is closed')
          state.uploads.delete(request.upload)
          if (upload.written !== upload.length) {
            const error = new Error(
              `request body ended at ${upload.written} of ${upload.length} bytes`,
            )
            void upload.writer.abort(error).catch(() => undefined)
            throw error
          }
          await upload.writer.close()
          return null
        }
        case 'http_abort': {
          const failure = new Error(request.message)
          if (state.uploads.has(request.upload)) state.uploadFailures.set(request.upload, failure)
          internal.closeUpload(request.upload, failure)
          return null
        }
        case 'http_close': {
          const body = state.bodies.get(request.id)
          if (body) {
            state.bodies.delete(request.id)
            if (body.upload !== undefined)
              internal.closeUpload(body.upload, new Error('response body closed'))
            internal.finishModel(body.timing, 'closed')
            body.controller?.abort()
            await body.reader.cancel().catch(() => undefined)
          }
          return null
        }
        case 'child_open': {
          await internal.children().open(request)
          return null
        }
        case 'child_pending':
          return await internal.children().pending(request.session_id)
        case 'child_run':
          return await internal
            .children()
            .run(
              request.session_id,
              request.request_id,
              request.prompt,
              request.instruction_revision ?? null,
            )
        case 'child_wait':
          return await internal.children().wait(request.session_id, request.request_id)
        case 'child_steer':
          return {
            steered: await internal
              .children()
              .steer(
                request.session_id,
                request.request_id,
                request.id ?? null,
                request.prompt,
                request.instruction_revision ?? null,
              ),
          }
        case 'child_cancel': {
          await internal.children().cancel(request.session_id, request.request_id ?? null)
          return null
        }
        case 'child_close': {
          await internal.children().close(request.session_id)
          return null
        }
        case 'child_subagent': {
          if (!state.options.childSubagent) throw new Error('child subagents are not configured')
          return await state.options.childSubagent(request.session_id)
        }
        case 'child_tool': {
          if (!state.options.childTool) throw new Error('child tools are not configured')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await state.options.childTool(
            request.name,
            request.input,
            request.context,
            controller.signal,
          )
        }
        case 'tool_call': {
          if (!state.options.tools) throw new Error('host tools are not configured')
          state.counters.tool_calls++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const value = await state.options.tools.call(
            request.name,
            request.input,
            controller.signal,
            request.context,
          )
          if (typeof value === 'string') {
            const byteLength = utf8Length(value)
            return encodedReply(byteLength, (target) => {
              state.encoder.encodeInto(value, target)
            })
          }
          return value ?? null
        }
        case 'file_read':
          return await internal.workspace().read(request.path)
        case 'file_exists':
          return await internal
            .workspace()
            .read(request.path)
            .then(
              (found) => found !== null,
              () => true,
            )
        case 'file_write':
          return (await internal.workspace().write(request.path, request.contents)) ?? null
        case 'file_remove':
          return (await internal.workspace().remove(request.path)) ?? null
        case 'shell_run': {
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await internal.workspace().run(
            {
              command: request.command,
              cwd: request.cwd,
              timeout_ms: request.timeout_ms ?? null,
              ...(typeof request.stdin === 'string' ? { stdin: request.stdin } : {}),
            },
            controller.signal,
          )
        }
        case 'cell_wasm': {
          const workspace = internal.workspace()
          if (!workspace.wasm) throw new Error('self workspace does not run WebAssembly')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await workspace.wasm(
            request.body instanceof Uint8Array
              ? { ...request.request, module_bytes: request.body }
              : request.request,
            controller.signal,
          )
        }
        case 'cell_fetch': {
          const input = request.request as {
            url: string
            method?: string
            headers?: Record<string, string>
            body?: string
          }
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const body: Uint8Array | string | undefined =
            request.body instanceof Uint8Array ? request.body : input.body
          const init: RequestInit = {
            method: input.method ?? 'GET',
            ...(input.headers ? { headers: input.headers } : {}),
            ...(body !== undefined ? { body: body as BodyInit } : {}),
            signal: controller.signal,
          }
          const response = state.options.fetch
            ? await state.options.fetch(input.url, init, request.subagent ?? null)
            : await globalThis.fetch(input.url, init)
          return framed(
            {
              status: response.status,
              status_text: response.statusText,
              url: response.url,
              headers: [...response.headers],
            },
            new Uint8Array(await response.arrayBuffer()),
          )
        }
        case 'cell_read':
          return await readBytes(internal.workspace(), cellPath(request.cwd, request.path))
        case 'cell_write': {
          await writeBytes(
            internal.workspace(),
            cellPath(request.cwd, request.path),
            request.body,
            request.append === true,
          )
          return null
        }
        case 'socket_open': {
          if (!state.options.socket) throw new Error('model sockets are not configured')
          state.counters.model_sockets++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const timing = internal.allocateModel({
            runtime_id: state.runtimeId,
            dispatch_id: id,
            transport: 'websocket' as const,
            started_ms: internal.elapsed(),
            sends: 0,
          })
          let handshake
          try {
            handshake = await state.options.socket.open(
              {
                provider: request.provider,
                headers: request.headers,
                origin: request.origin ?? null,
                subagent: request.subagent ?? null,
              },
              controller.signal,
              timing,
            )
          } catch (error) {
            internal.finishModel(timing, controller.signal.aborted ? 'cancelled' : 'failed')
            throw error
          }
          timing.headers_ms = internal.elapsed() - timing.started_ms
          timing.status = handshake.status
          const socket = handshake.socket
          if (handshake.status !== 101 || !socket) {
            internal.finishModel(timing, 'failed')
            return {
              status: handshake.status,
              headers: [...handshake.headers],
              body: await handshake.text(),
            }
          }
          if (!internal.live(id)) {
            socket.close(1000, 'handshake cancelled')
            internal.finishModel(timing, 'cancelled')
            return null
          }
          const handle = ++state.nextSocket
          const idle = handshake.idle_ms ?? 0
          const headers = [...handshake.headers]
          const entry: Socket = {
            socket,
            spare: {
              request: {
                provider: request.provider,
                headers: request.headers,
                origin: request.origin ?? null,
                subagent: request.subagent ?? null,
              },
              socket,
              status: handshake.status,
              headers,
              ...(handshake.idle_ms === undefined ? {} : { idle_ms: handshake.idle_ms }),
            },
            idle: Number.isSafeInteger(idle) && idle > 0 ? idle : 0,
            frames: [],
            state: { phase: 'idle' },
            watchers: [],
            timing,
          }
          state.sockets.set(handle, entry)
          socket.addEventListener('message', (event) => internal.receive(entry, event.data))
          socket.addEventListener('close', (event) =>
            internal.closeSocket(handle, `with code ${event.code}: ${event.reason}`, 'eof'),
          )
          socket.addEventListener('error', () =>
            internal.closeSocket(handle, 'after a transport error', 'failed'),
          )
          internal.onCancel(id, () => {
            internal.closeSocket(handle, 'handshake cancelled', 'cancelled')
            state.sockets.delete(handle)
          })
          return { id: handle, status: handshake.status, headers }
        }
        case 'socket_send': {
          const entry = state.sockets.get(request.id)
          const before = entry?.state
          if (before?.phase === 'closed') return { closed: before.reason }
          if (!entry) return { closed: 'after the client released it' }
          await state.options.socket!.admit(request.origin ?? null, request.subagent ?? null)
          const after = entry.state
          if (after.phase === 'closed') return { closed: after.reason }
          try {
            entry.socket.send(state.decoder.decode(request.body))
          } catch {
            internal.closeSocket(request.id, 'before request dispatch', 'failed')
            return { closed: entry.state.phase === 'closed' ? entry.state.reason : undefined }
          }
          entry.timing.sends = (entry.timing.sends ?? 0) + 1
          state.counters.socket_sends++
          return null
        }
        case 'socket_next': {
          const entry = state.sockets.get(request.id)
          if (!entry) return { closed: 'after the client released it' }
          if (entry.frames.length) return internal.frame(entry)
          if (entry.state.phase === 'closed') return { closed: entry.state.reason }
          if (entry.state.phase === 'waiting') throw new Error('socket_next is already pending')
          const readStarted = performance.now()
          try {
            return await new Promise((resolve) => {
              const timer = entry.idle
                ? setTimeout(
                    () =>
                      internal.closeSocket(
                        request.id,
                        'after the stream idle deadline elapsed',
                        'failed',
                      ),
                    entry.idle,
                  )
                : undefined
              const clear = () => {
                if (timer !== undefined) clearTimeout(timer)
              }
              entry.state = {
                phase: 'waiting',
                waiter: {
                  id,
                  resolve: (value) => {
                    clear()
                    resolve(value)
                  },
                },
              }
              internal.onCancel(id, () => {
                clear()
                if (entry.state.phase === 'waiting' && entry.state.waiter.id === id)
                  entry.state = { phase: 'idle' }
                resolve(null)
              })
            })
          } finally {
            entry.timing.body_read_wait_ms += performance.now() - readStarted
          }
        }
        case 'socket_wait': {
          const entry = state.sockets.get(request.id)
          if (!entry || entry.state.phase === 'closed') return null
          return new Promise((resolve) => {
            entry.watchers.push(() => resolve(null))
            internal.onCancel(id, () => resolve(null))
          })
        }
        case 'socket_close': {
          internal.closeSocket(request.id, 'by the client', 'closed')
          state.sockets.delete(request.id)
          return null
        }
        case 'events': {
          state.counters.event_batches++
          state.counters.events += request.events.length
          state.options.published?.(request.events, request.bytes)
          internal.notify()
          return null
        }
        case 'live_events': {
          state.options.live?.(request.events)
          return null
        }
        case 'turn_finished':
          return (await state.options.finishing?.(request.request_id)) ?? {}
        case 'store': {
          state.counters.store_calls++
          const started = performance.now()
          try {
            return internal.rows(
              await state.sql.transaction(
                'store',
                request.operation,
                internal.statements(request.statements, request.body),
                request.access,
              ),
            )
          } finally {
            state.checkpointTimings.record(request.operation, performance.now() - started)
          }
        }
        case 'blob_put': {
          await internal.blobs().put(request.key, request.body)
          return null
        }
        case 'blob_get':
          return await internal.blobs().get(request.key)
        case 'gate_append': {
          const body: Uint8Array = request.body
          const noChunks = request.gate === body.byteLength
          return await internal.shard(request.session.key).append({
            chunks: noChunks ? new Uint8Array(0) : body.slice(request.gate),
            compaction: request.compaction,
            epoch: request.epoch,
            gate: noChunks ? body : body.slice(0, request.gate),
            head: request.head,
            seq: request.seq,
            session: internal.gateSession(request.session),
          })
        }
        case 'gate_chunks': {
          const body: Uint8Array = request.body
          const positions: [number, number][] = request.keys
          const size = body.byteLength / positions.length
          const keys = positions.map(([seq, ord], index) => ({
            hash: body.slice(index * size, (index + 1) * size),
            ord,
            seq,
          }))
          return prefixed(
            await internal
              .shard(request.session.key)
              .chunks({ keys, session: internal.gateSession(request.session) }),
          )
        }
        case 'gate_claim':
          return await internal
            .shard(request.session.key)
            .claim(internal.gateSession(request.session))
        case 'gate_live': {
          const live = await internal
            .shard(request.session.key)
            .live(internal.gateSession(request.session))
          return framed(live.head, prefixed(live.gates))
        }
        case 'gate_live_after': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const after: number = request.after
          const until: number | undefined = request.until ?? undefined
          const live = liveUntil(
            shard.liveAfter
              ? await shard.liveAfter({ after, session, until })
              : liveFrom(await shard.live(session), after),
            { after, until },
          )
          return framed(live.head, prefixed(live.gates))
        }
        case 'gate_put_template': {
          const body: Uint8Array = request.body
          await internal.shard(request.key).putTemplate({
            body: body.slice(request.digest),
            digest: body.slice(0, request.digest),
          })
          return null
        }
        case 'gate_put_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          if (!shard.putSnapshotRows) return false
          const body: Uint8Array = request.body
          const view = new DataView(body.buffer, body.byteOffset, body.byteLength)
          let offset = 0
          const readSlice = (): Uint8Array => {
            const len = view.getUint32(offset, true)
            offset += 4
            const slice = body.slice(offset, offset + len)
            offset += len
            return slice
          }
          const head = readSlice()
          const rowCount = view.getUint32(offset, true)
          offset += 4
          const rows: Contracts.GateSnapshotRow[] = []
          for (let i = 0; i < rowCount; i++) {
            const key = readSlice()
            const value = readSlice()
            rows.push({ body: value, key })
          }
          const droppedCount = view.getUint32(offset, true)
          offset += 4
          const dropped: Uint8Array[] = []
          for (let i = 0; i < droppedCount; i++) dropped.push(readSlice())
          return await shard.putSnapshotRows({
            cleared: Boolean(request.cleared),
            dropped,
            ...(request.epoch === null || request.epoch === undefined
              ? {}
              : { epoch: request.epoch }),
            head,
            rows,
            session: internal.gateSession(request.session),
          })
        }
        case 'gate_stage_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          if (!shard.stageSnapshotRows) return false
          const body: Uint8Array = request.body
          const view = new DataView(body.buffer, body.byteOffset, body.byteLength)
          let offset = 0
          const readSlice = (): Uint8Array => {
            const len = view.getUint32(offset, true)
            offset += 4
            const slice = body.slice(offset, offset + len)
            offset += len
            return slice
          }
          const rowCount = view.getUint32(offset, true)
          offset += 4
          const rows: Contracts.GateSnapshotRow[] = []
          for (let i = 0; i < rowCount; i++) {
            const key = readSlice()
            const value = readSlice()
            rows.push({ body: value, key })
          }
          return await shard.stageSnapshotRows({
            cleared: Boolean(request.cleared),
            rows,
            session: internal.gateSession(request.session),
          })
        }
        case 'gate_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const rows = shard.snapshotRows
            ? await shard.snapshotRows(session)
            : await fallbackSnapshotRows(shard, session.id)
          return framed(null, prefixedSnapshotRows(rows))
        }
        case 'gate_snapshot_rows_page': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const after: Uint8Array | undefined =
            request.has_after && request.body ? request.body : undefined
          if (shard.snapshotRowsPage) {
            const page = await shard.snapshotRowsPage({
              after,
              maxBytes: request.max_bytes ?? 12 * 1024 * 1024,
              session,
            })
            const tip = request.with_tip ? await shard.tip(session) : null
            return framed(
              {
                done: page.done,
                tip: tip && {
                  check: tip.check === null ? null : String(tip.check),
                  head: tip.head,
                },
              },
              prefixedSnapshotRows(page.rows),
            )
          }
          const rows =
            after === undefined
              ? shard.snapshotRows
                ? await shard.snapshotRows(session)
                : await fallbackSnapshotRows(shard, session.id)
              : []
          const tip = request.with_tip ? await shard.tip(session) : null
          return framed(
            {
              done: true,
              tip: tip && { check: tip.check === null ? null : String(tip.check), head: tip.head },
            },
            prefixedSnapshotRows(rows),
          )
        }
        case 'gate_snapshot_rows_and_tip': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const rows = shard.snapshotRows
            ? await shard.snapshotRows(session)
            : await fallbackSnapshotRows(shard, session.id)
          const tip = await shard.tip(session)
          return framed(
            tip && { check: tip.check === null ? null : String(tip.check), head: tip.head },
            prefixedSnapshotRows(rows),
          )
        }
        case 'gate_template':
          return await internal.shard(request.key).template(request.body)
        case 'gate_tip': {
          const tip = await internal
            .shard(request.session.key)
            .tip(internal.gateSession(request.session))
          return tip && { check: tip.check === null ? null : String(tip.check), head: tip.head }
        }
        case 'log': {
          state.counters.log_calls++
          return internal.rows(
            await state.sql.transaction(
              'log',
              request.operation,
              internal.statements(request.statements, request.body),
              request.access,
            ),
          )
        }
        default:
          throw new Error('unsupported host operation')
      }
    },

    blobs() {
      if (!state.options.blobs) throw new Error('the host blob store is not configured')
      return state.options.blobs
    },

    gateSession(session: { id: string; key: string }): Contracts.GateSession {
      return { id: session.id, key: BigInt(session.key) }
    },

    shard(key: string): Contracts.GateShard {
      const host = state.options.gate_shard
      if (!host) throw new Error('the gate shard is not configured')
      return host.namespace.getByName(String(BigInt(key) % BigInt(host.shards)))
    },

    workspace(): Contracts.WorkspaceHost {
      if (!state.options.workspace) throw new Error('the host workspace is not configured')
      return state.options.workspace
    },

    notify() {
      for (const watcher of [...state.watchers]) watcher()
    },

    statements(statements: any[], body?: Uint8Array): Contracts.Statement[] {
      for (const statement of statements) {
        const head = statement[0]
        if (typeof head === 'number') {
          const query = state.queries.get(head)
          if (query === undefined) throw new Error('unknown interned SQL statement ' + head)
          statement[0] = query
        } else if (Array.isArray(head)) {
          state.queries.set(head[0], head[1])
          statement[0] = head[1]
        }

        for (let index = 1; index < statement.length; index++) {
          const range = statement[index]?.b
          if (range === undefined) continue
          if (body === undefined)
            throw new Error('a SQL statement binds bytes the request does not carry')
          statement[index] = body.slice(range[0], range[0] + range[1]).buffer
        }
      }
      return statements as Contracts.Statement[]
    },

    rows(statements: Contracts.SqlValue[][][]): Encoded {
      let length = 4
      const cells: (string | Uint8Array | null)[] = []
      for (const rows of statements) {
        length += 4
        for (const row of rows) {
          length += 4 + 4 * row.length
          for (const cell of row) {
            const prepared = (() => {
              if (cell === null) return cell
              if (cell instanceof ArrayBuffer) return new Uint8Array(cell)
              if (ArrayBuffer.isView(cell))
                return new Uint8Array(cell.buffer, cell.byteOffset, cell.byteLength)
              if (typeof cell !== 'string')
                throw new Error('SQL host returned a value that is neither text, bytes nor null')
              return Utf8.ascii(cell) ? cell : state.encoder.encode(cell)
            })()
            cells.push(prepared)
            if (prepared !== null) length += prepared.length
          }
        }
      }
      return encodedReply(length, (bytes) => {
        const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
        let offset = 0
        let next = 0
        const count = (value: number) => {
          view.setUint32(offset, value, true)
          offset += 4
        }
        count(statements.length)
        for (const rows of statements) {
          count(rows.length)
          for (const row of rows) {
            count(row.length)
            for (let column = 0; column < row.length; column++) {
              const cell = cells[next++] as string | Uint8Array | null
              if (cell === null) {
                count(NULL_CELL)
                continue
              }
              count(cell.length)
              if (typeof cell === 'string') state.encoder.encodeInto(cell, bytes.subarray(offset))
              else bytes.set(cell, offset)
              offset += cell.length
            }
          }
        }
        if (offset !== length) throw new Error('SQL rows encoded to an unexpected length')
      })
    },

    receive(entry: Socket, data: unknown) {
      if (entry.state.phase === 'closed') return
      const at = internal.elapsed() - entry.timing.started_ms
      entry.timing.first_byte_ms ??= at
      entry.timing.last_byte_ms = at
      entry.timing.body_reads++
      state.counters.socket_frames++
      entry.frames.push(typeof data === 'string' ? data : null)
      if (entry.state.phase !== 'waiting') return
      const waiter = entry.state.waiter
      entry.state = { phase: 'idle' }
      waiter.resolve(internal.frame(entry))
    },

    frame(entry: Socket): unknown {
      const frame = entry.frames.shift()
      if (frame === null || frame === undefined) return { binary: true }
      const bytes = state.encoder.encode(frame)
      entry.timing.bytes += bytes.byteLength
      return bytes
    },

    closeSocket(handle: number, detail: string, outcome: Contracts.ModelTiming['outcome']) {
      const entry = state.sockets.get(handle)
      if (!entry || entry.state.phase === 'closed') return
      const waiter = entry.state.phase === 'waiting' ? entry.state.waiter : undefined
      entry.state = { phase: 'closed', reason: detail }
      internal.finishModel(entry.timing, outcome)
      try {
        entry.socket.close(1000, 'closed')
      } catch {}
      waiter?.resolve({ closed: detail })
      for (const watcher of entry.watchers.splice(0)) watcher()
    },

    releaseSpares() {
      const release = state.options.socket?.release
      if (!release) return
      for (const [handle, entry] of state.sockets) {
        if (
          entry.state.phase !== 'idle' ||
          entry.frames.length ||
          (entry.timing.sends ?? 0) > 0 ||
          entry.timing.body_reads > 0
        )
          continue
        entry.state = { phase: 'closed', reason: 'released to the host' }
        state.sockets.delete(handle)
        internal.finishModel(entry.timing, 'closed')
        for (const watcher of entry.watchers.splice(0)) watcher()
        try {
          release(entry.spare)
        } catch {
          try {
            entry.socket.close(1000, 'closed')
          } catch {}
        }
      }
    },

    openUpload(id: number, length: number): ReadableStream<Uint8Array> {
      if (state.uploads.has(id)) throw new Error('request body ' + id + ' is already open')
      const stream = new TransformStream<Uint8Array, Uint8Array>()
      state.uploads.set(id, { length, writer: stream.writable.getWriter(), written: 0 })
      return stream.readable
    },

    closeUpload(id: number, reason: unknown) {
      const upload = state.uploads.get(id)
      if (!upload) return
      state.uploads.delete(id)
      void upload.writer.abort(reason).catch(() => undefined)
    },

    closeSockets(detail: string, outcome: Contracts.ModelTiming['outcome']) {
      for (const handle of [...state.sockets.keys()]) internal.closeSocket(handle, detail, outcome)
    },

    completeOk(id: number, result: unknown) {
      if (!internal.live(id)) {
        state.counters.dropped_replies++
        return
      }
      state.inflight.delete(id)
      state.sleeps.delete(id)
      if (isFramed(result)) internal.enter('complete_bytes', id, ...internal.writeFramed(result))
      else if (isEncoded(result))
        internal.enter('complete_bytes', id, ...internal.writeEncoded(result))
      else if (result instanceof Uint8Array)
        internal.enter('complete_bytes', id, ...internal.writeBytes(result))
      else {
        okReply.ok = result
        internal.enter('complete', id, ...internal.write(okReply))
        okReply.ok = null
      }
    },

    completeError(id: number, error: unknown) {
      if (!internal.live(id)) {
        state.counters.dropped_replies++
        return
      }
      state.inflight.delete(id)
      state.sleeps.delete(id)
      errorReply.error = encodeError(error)
      internal.enter('complete', id, ...internal.write(errorReply))
      errorReply.error = null
    },

    async command(op: string, fields: object): Promise<unknown> {
      if (state.cold) await internal.warm()
      return internal.send(op, fields)
    },

    async speculate(
      cold: Cold,
      input: {
        images?: string[]
        instruction_revision?: number
        prompt: string
        request_id: string
      },
    ): Promise<void> {
      cold.used = true
      const dispatch = state.options.dispatch
      const engine = state.engine
      const resend = hostOptions.log_retained_turns
      if (!dispatch || !engine.resume || resend === undefined || input.images?.length) return
      if (input.instruction_revision !== undefined) return
      const started = performance.now()
      const rendered = (() => {
        try {
          return Resume.render(engine, {
            request: {
              prompt: input.prompt,
              request_id: input.request_id,
              resend_turns: resend,
              session_id: cold.session_id,
              tools: cold.tools.map((tool) => ({ effect: tool.effect, name: tool.name })),
            },
            sql: state.sql,
          })
        } catch (error) {
          return { kind: 'declined' as const, reason: String(error) }
        }
      })()
      state.timings.record('resume.render', performance.now() - started)
      if (rendered.kind === 'declined') {
        state.counters.resumes_declined++
        return
      }

      const controller = new AbortController()
      const timing: Contracts.RuntimeTiming = {
        runtime_id: state.runtimeId,
        dispatch_id: 0,
        origin: URL.parse(cold.endpoint)?.origin,
        provider: 'claude',
        started_ms: internal.elapsed(),
        body_read_wait_ms: 0,
        body_reads: 0,
        bytes: 0,
        max_chunk_gap_ms: 0,
      }
      const response = dispatch(
        {
          provider: 'claude',
          endpoint: cold.endpoint,
          method: 'POST',
          headers: rendered.headers,
          body: rendered.body,
          length: rendered.body.byteLength,
          origin: null,
          subagent: null,
        },
        controller.signal,
        timing,
      )
      response.catch(() => undefined)
      state.speculative = {
        body: rendered.body,
        controller,
        endpoint: cold.endpoint,
        headers: JSON.stringify(rendered.headers),
        response,
      }
      // The agent's open runs next and holds the isolate until it finishes, so give the event loop a few
      // turns to put this request on the wire first. A cold isolate needs more than one: its connection
      // is not open yet.
      for (let turn = 0; turn < 4; turn++) await new Promise((resolve) => setTimeout(resolve, 0))
    },

    async adopt(
      speculative: Speculative,
      request: {
        endpoint: string
        headers: [string, string][]
        method?: string
        provider?: string | null
      },
      body: Uint8Array,
      signal: AbortSignal,
    ): Promise<Response | undefined> {
      const same =
        request.provider === 'claude' &&
        (request.method ?? 'POST') === 'POST' &&
        request.endpoint === speculative.endpoint &&
        JSON.stringify(request.headers) === speculative.headers &&
        bytesEqual(body, speculative.body)
      if (!same) {
        speculative.controller.abort()
        state.counters.resumes_missed++
        return undefined
      }
      signal.addEventListener('abort', () => speculative.controller.abort(), { once: true })
      state.counters.resumes_adopted++
      return await speculative.response
    },

    async collect(stream: ReadableStream<Uint8Array>, length: number): Promise<Uint8Array> {
      const out = new Uint8Array(length)
      let offset = 0
      for await (const chunk of stream) {
        out.set(chunk, offset)
        offset += chunk.byteLength
      }
      if (offset !== length) throw new Error(`request body ended at ${offset} of ${length} bytes`)
      return out
    },

    async instantiate(): Promise<void> {
      const started = performance.now()
      state.engine = await (hostOptions.engine ?? localEngine)(module, internal.engineHost())
      state.timings.record('wasm.instantiate', performance.now() - started)
    },

    async recycleIfGrown(threshold = recycleBytes): Promise<void> {
      const limit = Math.max(threshold, state.recycleFloor)
      if (
        threshold <= 0 ||
        state.recycling ||
        state.stopped ||
        !state.opened ||
        state.lastInit === undefined ||
        state.engine.memoryBytes <= limit ||
        state.sockets.size > 0 ||
        state.commands.size > 0 ||
        state.attached.size > 0 ||
        state.hands ||
        state.remote
      ) {
        return
      }
      state.recycling = true
      try {
        try {
          await internal.command('dispose', {})
        } catch {}
        for (const body of state.bodies.values()) {
          body.reader.cancel().catch(() => undefined)
          body.controller?.abort()
        }
        state.bodies.clear()
        for (const cancel of state.inflight.values()) cancel()
        state.inflight.clear()
        state.sleeps.clear()
        state.engine.close?.()
        state.cold = undefined
        state.speculative = undefined
        state.warming = undefined
        await internal.instantiate()
        state.warming = Promise.resolve()
        await internal.init(state.lastInit, configureFields(sql, { ...hostOptions, resume: true }))
        state.recycleFloor = Math.max(threshold, state.engine.memoryBytes + 4 * 1024 * 1024)
      } finally {
        state.recycling = false
      }
    },

    async init(config: Record<string, unknown>, host?: object): Promise<void> {
      try {
        const started = performance.now()
        const opened = (await internal.send('init', host ? { config, host } : { config })) as {
          attached_hands?: string[]
          mcp_unavailable?: string[]
          rejected?: { error: string; kind: string }
        }
        if (opened.rejected)
          throw new Contracts.HostFailureError(opened.rejected.error, opened.rejected.kind, true)
        for (const connection of opened.attached_hands ?? []) state.attached.add(connection)
        state.mcpUnavailable = opened.mcp_unavailable ?? []
        state.timings.record('sdk.open', performance.now() - started)
      } catch (error) {
        internal.terminate(error)
        throw error
      }
      state.counters.initializations++
    },

    warm(opening?: {
      code_mode: boolean
      scope: string
      session_id: string
      provider: Contracts.ModelProvider
      placement: boolean
      workspace: string | undefined
    }): Promise<void> {
      state.warming ??= (async () => {
        const cold = state.cold
        try {
          await configure(internal, sql, hostOptions)
          if (cold) await internal.init(cold.config)
          state.cold = undefined
        } catch (error) {
          state.speculative?.controller.abort()
          state.speculative = undefined
          internal.fail(error)
          throw error
        }
      })()
      return state.warming
    },

    send(op: string, fields: object): Promise<unknown> {
      if (state.stopped)
        return Promise.reject(state.failure ?? new Error('agent runtime is closed'))
      const id = ++state.nextCommand
      return new Promise((resolve, reject) => {
        state.commands.set(id, { resolve, reject })
        internal.enter('command', id, ...internal.write({ [op]: fields }))
      })
    },

    enter(
      call: Contracts.EngineCall,
      id: number,
      length: number,
      fill: (target: Uint8Array) => void,
    ) {
      if (state.depth > 0) {
        queueMicrotask(() => internal.enter(call, id, length, fill))
        return
      }
      if (state.stopped) return
      state.depth++
      const started = performance.now()
      try {
        state.engine.enter(call, id, length, fill)
      } catch (error) {
        internal.fail(error)
      } finally {
        state.timings.record('wasm.enter', performance.now() - started)
        state.depth--
      }
    },

    fail(error: unknown) {
      state.failure ??= error instanceof Error ? error : new Error(String(error))
      internal.terminate(state.failure)
    },

    terminate(reason: unknown) {
      if (state.stopped) return
      state.stopped = true
      state.engine?.close?.()
      state.speculative?.controller.abort()
      state.speculative = undefined
      const cancellations = [...state.inflight.values()]
      state.counters.host_cancellations += cancellations.length
      state.inflight.clear()
      for (const cancel of cancellations) cancel()
      for (const { reader, timing, controller } of state.bodies.values()) {
        internal.finishModel(timing, 'cancelled')
        void reader.cancel().catch(() => undefined)
        controller?.abort()
      }
      state.bodies.clear()
      for (const upload of [...state.uploads.keys()]) internal.closeUpload(upload, reason)
      internal.closeSockets('agent runtime disposed', 'cancelled')
      state.sockets.clear()
      const commands = [...state.commands.values()]
      state.commands.clear()
      for (const pending of commands) pending.reject(reason)
      internal.notify()
    },

    write(value: unknown) {
      const started = performance.now()
      try {
        return internal.writeBytes(state.encoder.encode(JSON.stringify(value)))
      } finally {
        state.timings.record('bridge.encode', performance.now() - started)
      }
    },

    writeBytes(bytes: Uint8Array) {
      state.counters.bridge_reply_bytes += bytes.byteLength
      return [
        bytes.length,
        (target: Uint8Array) => {
          const started = performance.now()
          target.set(bytes)
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    writeEncoded(reply: Encoded) {
      state.counters.bridge_reply_bytes += reply.length
      return [
        reply.length,
        (target: Uint8Array) => {
          const started = performance.now()
          reply.fill(target)
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    writeFramed(reply: Framed) {
      const head = state.encoder.encode(JSON.stringify(reply.head))
      const length = reply.body.byteLength + head.byteLength + 4
      state.counters.bridge_reply_bytes += length
      return [
        length,
        (target: Uint8Array) => {
          const started = performance.now()
          target.set(reply.body)
          target.set(head, reply.body.byteLength)
          new DataView(target.buffer, target.byteOffset + length - 4, 4).setUint32(
            0,
            head.byteLength,
            true,
          )
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    elapsed(): number {
      return performance.now() - state.started
    },

    allocateModel(
      fields: Pick<Contracts.RuntimeTiming, 'dispatch_id' | 'runtime_id' | 'started_ms'> &
        Partial<Contracts.RuntimeTiming>,
    ): Contracts.RuntimeTiming {
      const slot = state.models[state.modelCursor]!
      slot.runtime_id = fields.runtime_id
      slot.dispatch_id = fields.dispatch_id
      slot.origin = fields.origin
      slot.provider = fields.provider ?? null
      slot.transport = fields.transport
      slot.started_ms = fields.started_ms
      slot.headers_ms = undefined
      slot.first_byte_ms = undefined
      slot.last_byte_ms = undefined
      slot.body_read_wait_ms = 0
      slot.body_reads = 0
      slot.bytes = 0
      slot.max_chunk_gap_ms = 0
      slot.sends = fields.sends
      slot.duration_ms = undefined
      slot.status = undefined
      slot.outcome = undefined
      slot.diagnostic = undefined
      state.modelCursor = (state.modelCursor + 1) % Contracts.recentModelLimit
      if (state.modelCount < Contracts.recentModelLimit) state.modelCount++
      return slot
    },

    modelSnapshot(): Contracts.ModelTiming[] {
      const limit = Contracts.recentModelLimit
      const count = state.modelCount
      const start = (state.modelCursor - count + limit) % limit
      const result: Contracts.ModelTiming[] = []
      for (let index = 0; index < count; index++)
        result.push({ ...state.models[(start + index) % limit]! })
      return result
    },

    finishModel(timing: Contracts.ModelTiming, outcome: Contracts.ModelTiming['outcome']): void {
      if (timing.outcome) return
      timing.outcome = outcome
      timing.duration_ms = internal.elapsed() - timing.started_ms
    },
  }
  const self = {
    get hands() {
      return state.hands
    },
    set hands(value: boolean) {
      state.hands = value
    },

    get remote() {
      return state.remote
    },
    set remote(value: boolean) {
      state.remote = value
    },

    get subscription() {
      return state.subscription
    },
    set subscription(value: boolean) {
      state.subscription = value
    },

    get opened() {
      return state.opened
    },
    set opened(value: boolean) {
      state.opened = value
    },

    async serveHand(options: {
      workspace: Contracts.WorkspaceHost
      cwd: string
      fetch?: Contracts.RuntimeOptions['fetch']
      dispatch?: Contracts.RuntimeOptions['dispatch']
      tools?: {
        definitions: Contracts.HostTool[]
        call: NonNullable<Contracts.RuntimeOptions['tools']>['call']
      }
      mcp_servers?: Contracts.McpServer[]
      mcp?: Mcp.Policy
      environment?: Contracts.HandEnvironment
      capabilities?: Contracts.HandCapability[]
      tools_only?: boolean
      name?: string
      max_frame_bytes?: number
      runtime_id?: string
      send(text: string, connection: number): void
      failed?(reason: string, connection: number): void
    }): Promise<{
      catalog: string
      connect(): Promise<{ catalog: string; connection: number }>
      receive(text: string): Promise<void>
      closed(): Promise<void>
    }> {
      if (state.opened || self.closed) throw new Error('agent runtime cannot be opened again')
      state.opened = true
      state.options = {
        ...state.options,
        workspace: options.workspace,
        ...(options.fetch ? { fetch: options.fetch } : {}),
        ...(options.dispatch
          ? { dispatch: Mcp.defer(options.dispatch, options.mcp_servers, options.mcp) }
          : {}),
        ...(options.tools ? { tools: options.tools } : {}),
        handSend: options.send,
        ...(options.failed ? { handFailed: options.failed } : {}),
        ...(options.capabilities?.length ? { handCapabilities: options.capabilities } : {}),
      }
      const catalog = (await internal.command('hand_open', {
        name: options.name ?? null,
        workspace: options.cwd,
        max_frame_bytes: options.max_frame_bytes ?? null,
        runtime_id: options.runtime_id ?? null,
        tools: options.tools?.definitions ?? [],
        mcp_servers: options.mcp_servers ?? [],
        environment: options.environment ?? null,
        capabilities: (options.capabilities ?? []).map((capability) => ({
          name: capability.name,
          description: capability.description,
          tools: capability.tools ?? [],
        })),
        tools_only: options.tools_only ?? false,
      })) as string
      return {
        catalog,
        connect: async () =>
          (await internal.command('hand_connect', {})) as { catalog: string; connection: number },
        receive: async (text) => {
          await internal.command('hand_frame', { text })
        },
        closed: async () => {
          await internal.command('hand_closed', {})
        },
      }
    },

    async open(
      config: Contracts.AgentConfiguration,
      options: Contracts.RuntimeOptions,
    ): Promise<void> {
      if (state.opened || self.closed) throw new Error('agent runtime cannot be opened again')
      state.opened = true
      state.options = {
        ...options,
        dispatch: Mcp.defer(options.dispatch, config.mcp_servers, options.mcp),
        published: state.options.published,
        live: state.options.live,
        wake: state.options.wake,
        blobs: state.options.blobs,
        gate_shard: state.options.gate_shard,
      }
      const project =
        config.workspace && options.workspace && !config.environment?.project_instructions
          ? await projectInstructions(options.workspace, config.workspace)
          : undefined
      const host = options.instructions?.trim() ? options.instructions : undefined
      const combined = [config.environment?.project_instructions ?? project, host]
        .filter((text): text is string => !!text?.trim())
        .join('\n\n')
      if (combined && combined !== config.environment?.project_instructions)
        config = {
          ...config,
          environment: {
            ...(config.environment ?? { cwd: config.workspace }),
            project_instructions: combined,
          },
        }
      state.hands = config.hands ?? false
      state.remote = config.remote ?? false
      state.subscription = config.subscription
      const init = {
        ...config,
        runtime_id: state.runtimeId,
        started_ms: state.started,
        provider: config.provider ?? 'claude',
        remote: state.remote,
        hands: state.hands,
        code_mode: config.code_mode,
        event_coalesce_ms: config.event_coalesce_ms ?? 0,
        tools: config.tools ?? [],
      }
      state.lastInit = init
      const resumable =
        hostOptions.resume === true &&
        hostOptions.gate_shard === undefined &&
        init.provider === 'claude' &&
        init.code_mode === false &&
        !init.subscription &&
        !init.hands &&
        !init.remote &&
        (init.gateway === undefined || init.gateway === 'vercel') &&
        !init.mcp_servers?.length
      if (resumable && state.warming === undefined) {
        state.cold = {
          config: init,
          endpoint: config.endpoint,
          session_id: config.session_id,
          tools: init.tools,
          used: false,
        }
        return
      }
      if (state.warming === undefined) {
        state.warming = Promise.resolve()
        await internal.init(init, configureFields(sql, hostOptions))
        return
      }
      await internal.warm({
        code_mode: init.code_mode ?? !init.remote,
        scope: config.scope,
        session_id: config.session_id,
        provider: init.provider,
        placement: init.hands || init.remote,
        workspace: init.workspace,
      })
      await internal.init(init)
    },

    get metrics(): Readonly<Metrics> {
      return {
        ...state.counters,
        wasm_memory_bytes: state.engine?.memoryBytes ?? 0,
        timing: {
          runtime_id: state.runtimeId,
          started_at: state.startedAt,
          elapsed_ms: internal.elapsed(),
          spans: state.timings.snapshot(),
          checkpoints: state.checkpointTimings.snapshot(),
          models: internal.modelSnapshot(),
        },
      }
    },

    get closed(): boolean {
      return state.stopped || state.disposal !== undefined
    },

    get reusable(): boolean {
      return !self.closed && !state.options.remote?.failed?.()
    },

    get mcpUnavailable(): readonly string[] {
      return state.mcpUnavailable
    },

    get memoryBytes(): number {
      return state.engine?.memoryBytes ?? 0
    },

    get connected(): boolean {
      for (const entry of state.sockets.values()) if (entry.state.phase !== 'closed') return true
      return false
    },

    async submit(
      scope: string,
      input: {
        buffered?: boolean | undefined
        request_id: string
        prompt: string
        images?: string[]
        hand?: string
        instruction_revision?: number
        metadata: unknown
      },
    ): Promise<Contracts.Submitted> {
      if (state.cold && !state.cold.used) await internal.speculate(state.cold, input)
      return (await internal.command('submit', { scope, ...input })) as Contracts.Submitted
    },

    async append(
      scope: string,
      events: { request_id?: string; event: Contracts.HostEvent }[],
    ): Promise<Contracts.LoggedEvent[]> {
      return (
        (await internal.command('append', { scope, events })) as {
          appended: Contracts.LoggedEvent[]
        }
      ).appended
    },

    async admit(
      request_id: string,
      recorded: string | null,
      requested: string,
    ): Promise<'reserved_request_id' | 'provider_changed' | undefined> {
      return (
        (await internal.command('admit', { request_id, recorded, requested })) as {
          rejected?: 'reserved_request_id' | 'provider_changed'
        } | null
      )?.rejected
    },

    board(request: object): Promise<unknown> {
      return internal.command('board', request)
    },

    async catalog(frame: string, max_frame_bytes: number): Promise<string | null> {
      return (await self.identity(frame, max_frame_bytes)).name
    },

    async identity(
      frame: string,
      max_frame_bytes: number,
      definitions = false,
    ): Promise<{
      catalog_hash: string
      definitions?: string
      name: string | null
      runtime_id: string | null
    }> {
      return (await internal.command('catalog', { frame, max_frame_bytes, definitions })) as {
        catalog_hash: string
        definitions?: string
        name: string | null
        runtime_id: string | null
      }
    },

    async turn(scope: string, request_id: string): Promise<Contracts.TurnView | null> {
      return (
        (await internal.command('turn', { scope, request_id })) as {
          turn: Contracts.TurnView | null
        }
      ).turn
    },

    async pending(scope: string): Promise<Contracts.TurnView[]> {
      return ((await internal.command('pending', { scope })) as { turns: Contracts.TurnView[] })
        .turns
    },

    async page(
      scope: string,
      after: number,
      limit: number,
      options?: string | Contracts.LogPageOptions,
    ): Promise<Contracts.LogPage> {
      const page = typeof options === 'string' ? { request_id: options } : options
      return (await internal.command('page', { scope, after, limit, ...page })) as Contracts.LogPage
    },

    async interrupted(scope: string, request_id: string, note: string): Promise<void> {
      await internal.command('interrupted', { scope, request_id, note })
    },

    async retry(
      scope: string,
      request_id: string,
      error: string,
      kind: string,
      retry_at: number,
    ): Promise<Contracts.TurnView | null> {
      return (
        (await internal.command('retry', { scope, request_id, error, kind, retry_at })) as {
          turn: Contracts.TurnView | null
        }
      ).turn
    },

    async finish(
      scope: string,
      request_id: string,
      status: 'failed' | 'cancelled',
      fields: Record<string, unknown>,
    ): Promise<void> {
      await internal.command('finish', { scope, request_id, status, fields })
    },

    async import(scope: string, turns: unknown[]): Promise<number> {
      return (await internal.command('import', { scope, turns })) as number
    },

    async exportBranch(
      session_id: string,
      at: Contracts.BranchPoint,
    ): Promise<Contracts.BranchExport> {
      return (await internal.command('export_branch', { session_id, at })) as Contracts.BranchExport
    },

    async exportPage(
      session_id: string,
      exported: Contracts.BranchExport,
      cursor: Contracts.BranchCursor,
      max_bytes: number,
    ): Promise<Contracts.BranchPage> {
      return (await internal.command('export_page', {
        session_id,
        export: exported,
        cursor,
        max_bytes,
      })) as Contracts.BranchPage
    },

    async importBranch(
      session_id: string,
      exported: Contracts.BranchExport,
    ): Promise<Contracts.BranchCursor | null> {
      return (
        (await internal.command('import_branch', { session_id, export: exported })) as {
          next: Contracts.BranchCursor | null
        }
      ).next
    },

    async importPage(
      session_id: string,
      exported: Contracts.BranchExport,
      page: Contracts.BranchPage,
    ): Promise<Contracts.BranchCursor | null> {
      return (
        (await internal.command('import_page', { session_id, export: exported, page })) as {
          next: Contracts.BranchCursor | null
        }
      ).next
    },

    async publishBranch(
      session_id: string,
      exported: Contracts.BranchExport,
    ): Promise<Contracts.BranchSummary> {
      return (await internal.command('publish_branch', {
        session_id,
        export: exported,
      })) as Contracts.BranchSummary
    },

    async importEvents(
      scope: string,
      after: number,
      events: Contracts.LoggedEvent[],
    ): Promise<number> {
      return (await internal.command('import_events', { scope, after, events })) as number
    },

    async cancel(
      scope: string,
      request_id: string,
      fields: Record<string, unknown>,
    ): Promise<{ turn: Contracts.TurnView | null; dequeued?: boolean }> {
      state.counters.cancellations++
      return (await internal.command('cancel', { scope, request_id, fields })) as {
        turn: Contracts.TurnView | null
        dequeued?: boolean
      }
    },

    async drive(next?: string): Promise<Contracts.Driven> {
      if (self.closed) throw state.failure ?? new Error('agent runtime is closed')
      state.counters.runs++
      let result: Contracts.Driven
      try {
        result = (await internal.command('drive', { next })) as Contracts.Driven
      } catch {
        result = { retry: true }
      }
      const status = result.finished?.report.status
      if (status === 'completed') state.counters.completed++
      else if (status === 'cancelled') state.counters.cancelled++
      else if (status === 'failed') state.counters.failed++
      else if (result.retry) state.counters.retries++
      else if (result.busy) state.counters.rejected_runs++
      else if (result.waiting) state.counters.waits++
      else if (result.resumed !== undefined) state.counters.resumes++
      if (result.retry) await self.dispose().catch(() => undefined)
      else if (result.finished) await internal.recycleIfGrown()
      return result
    },

    async attach(hand: string, connection: string): Promise<void> {
      if (self.closed || state.attached.has(connection)) return
      state.attached.add(connection)
      try {
        await internal.command('attach', { hand, connection })
      } catch (error) {
        state.attached.delete(connection)
        throw error
      }
    },

    async detach(connection: string): Promise<void> {
      if (self.closed || !state.attached.delete(connection)) return
      await internal.command('detach', { connection })
    },

    async modelCatalog(): Promise<Contracts.ModelCatalog> {
      return (await internal.command('models', {})) as Contracts.ModelCatalog
    },

    async settle(): Promise<boolean> {
      return (await internal.command('settle', {})) === true
    },

    async flush(): Promise<void> {
      await internal.command('flush', {})
    },

    async snapshot(
      options: { gates?: number | undefined; bytes?: number | undefined } = {},
    ): Promise<Contracts.Snapshotted> {
      return (await internal.command('snapshot', {
        gates: options.gates ?? 0,
        bytes: options.bytes ?? 0,
      })) as Contracts.Snapshotted
    },

    async compact(): Promise<Contracts.Compacted> {
      const compacted = (await internal.command('compact', {})) as Contracts.Compacted
      await internal.recycleIfGrown(compactRecycleBytes)
      return compacted
    },

    async sideQuestion(options: { question: string }): Promise<Contracts.SideAnswer> {
      return (await internal.command('side_question', {
        question: options.question,
      })) as Contracts.SideAnswer
    },

    async steer(
      requestId: string,
      prompt: string,
      into?: string,
      instructionRevision?: number,
    ): Promise<boolean> {
      return (
        (await internal.command('steer', {
          request_id: requestId,
          prompt,
          into,
          instruction_revision: instructionRevision,
        })) === true
      )
    },

    async replaceQueued(
      scope: string,
      request_id: string,
      edit_id: string,
      text: string,
    ): Promise<Contracts.Replaced> {
      return (await internal.command('replace', {
        scope,
        request_id,
        edit_id,
        text,
      })) as Contracts.Replaced
    },

    async moveQueued(requestId: string, into?: string): Promise<Contracts.MovedQueued> {
      return (
        (await internal.command('move_queued', { request_id: requestId, into })) as {
          moved: Contracts.MovedQueued
        }
      ).moved
    },

    subagents: {
      async agents(): Promise<Contracts.AgentDirectoryEntry[]> {
        return (await internal.command('agents', {})) as Contracts.AgentDirectoryEntry[]
      },

      async agentsPage(options: {
        after?: number | undefined
        limit: number
      }): Promise<Contracts.AgentDirectoryPage> {
        return (await internal.command('agents_page', {
          after_agent_id: options.after,
          limit: options.limit,
        })) as Contracts.AgentDirectoryPage
      },

      async close(agent_id: number): Promise<Contracts.AgentSummary[]> {
        return (await internal.command('close', { agent_id })) as Contracts.AgentSummary[]
      },

      async interrupt(agent_id: number): Promise<Contracts.AgentSummary[]> {
        return (await internal.command('interrupt', { agent_id })) as Contracts.AgentSummary[]
      },

      async sendUserMessage(
        agent_id: number,
        options: { message: string; priority?: Contracts.MessagePriority | undefined },
      ): Promise<Contracts.MessageReceipt> {
        return (await internal.command('send_user_message', {
          agent_id,
          message: options.message,
          priority: options.priority ?? 'deferred',
        })) as Contracts.MessageReceipt
      },

      async sideQuestion(
        agent_id: number,
        options: { question: string },
      ): Promise<Contracts.SideAnswer> {
        return (await internal.command('side_question', {
          agent_id,
          question: options.question,
        })) as Contracts.SideAnswer
      },

      async setBudget(
        agent_id: number,
        budget_usd: number | null,
      ): Promise<Contracts.AgentSummary> {
        return (await internal.command('set_budget', {
          agent_id,
          budget_usd,
        })) as Contracts.AgentSummary
      },
    },

    children: {
      async tool(
        session_id: string,
        name: string,
        input: unknown,
        context: unknown,
      ): Promise<unknown> {
        return await internal.command('child_tool', { session_id, name, input, context })
      },

      async events(session_id: string, events: unknown[]): Promise<number> {
        return (await internal.command('child_events', { session_id, events })) as number
      },

      async subagent(session_id: string): Promise<Contracts.Subagent | null> {
        return (await internal.command('child_subagent', {
          session_id,
        })) as Contracts.Subagent | null
      },
    },

    async completionOrigin(requestId: string): Promise<string | null> {
      return (await internal.command('completion_origin', { request_id: requestId })) as
        | string
        | null
    },

    async checkThinking(thinking: Contracts.Thinking): Promise<void> {
      await internal.command('settings', { thinking, apply: false })
    },

    async setThinking(thinking: Contracts.Thinking): Promise<void> {
      await self.settings({ thinking })
    },

    async settings(settings: Contracts.RuntimeSettings): Promise<void> {
      await internal.command('settings', { ...settings, apply: true })
    },

    async preconnect(): Promise<void> {
      await internal.command('preconnect', {})
    },

    changed(signal?: AbortSignal): Promise<void> {
      if (state.stopped || signal?.aborted) return Promise.resolve()
      return new Promise((resolve) => {
        const done = () => {
          state.watchers.delete(done)
          signal?.removeEventListener('abort', done)
          resolve()
        }
        state.watchers.add(done)
        signal?.addEventListener('abort', done, { once: true })
      })
    },

    dispose(): Promise<void> {
      state.disposal ??= internal.shutdown()
      return state.disposal
    },

    releaseConnections(): void {
      internal.closeSockets('released while the session is idle', 'closed')
    },
  }

  const shards = options.gate_shard?.shards
  if (shards !== undefined && (!Number.isSafeInteger(shards) || shards <= 0))
    throw new Error('gate_shard.shards must be a positive integer')

  await internal.instantiate()
  if (!options.resume && !soleWriter(sql)) await internal.warm()

  return self
}

function configureFields(sql: Contracts.SqlHost, options: Contracts.HostOptions) {
  return {
    acknowledges: options.log_acknowledge_started === true,
    at_risk: options.log_at_risk,
    blob_threshold: options.blobs
      ? (options.blobs.threshold ?? sql.value_limit ?? Number.MAX_SAFE_INTEGER)
      : undefined,
    gate_shard: options.gate_shard !== undefined,
    live: options.live !== undefined,
    memory_budget: options.memory_budget,
    model_boundaries: options.log_model_boundaries,
    published: options.published !== undefined,
    restarts: options.log_restarts,
    retain_finished: options.log_retained_turns,
    row_reads: soleWriter(sql) && sql.sync_reads === true && options.engine === undefined,
    sole_writer: soleWriter(sql),
    value_limit: sql.value_limit,
  }
}

async function configure(
  internal: { send(op: string, fields: object): Promise<unknown> },
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
) {
  await internal.send('configure', configureFields(sql, options))
}

export async function instantiate(
  module: WebAssembly.Module,
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
): Promise<AgentRuntime> {
  return create(module, sql, options)
}

export function encodeError(error: unknown) {
  return {
    detail: error instanceof Error ? error.message : String(error),
    ...(error instanceof Contracts.RemoteRefusalError ? { unsent: true } : {}),
  }
}

export type AgentRuntime = Awaited<ReturnType<typeof create>>

const ENCODED = Symbol('encoded')

const FRAMED = Symbol('framed')

type Encoded = { [ENCODED]: true; fill(target: Uint8Array): void; length: number }

function encodedReply(length: number, fill: (target: Uint8Array) => void): Encoded {
  return { [ENCODED]: true, fill, length }
}

function utf8Length(text: string): number {
  let length = 0
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i)
    if (code < 0x80) length += 1
    else if (code < 0x800) length += 2
    else if (code >= 0xd800 && code <= 0xdbff) {
      length += 4
      i++
    } else length += 3
  }
  return length
}

function isEncoded(value: unknown): value is Encoded {
  return typeof value === 'object' && value !== null && ENCODED in value
}

type Framed = { [FRAMED]: true; head: unknown; body: Uint8Array }

function soleWriter(sql: Contracts.SqlHost): boolean {
  return sql.sole_writer === true || sql.dialect === 'sqlite'
}

function liveFrom(live: Contracts.GateLive, after: number): Contracts.GateLive {
  const first = live.head.root === 0 ? 1 : live.head.root
  return { gates: live.gates.slice(Math.max(0, after + 1 - first)), head: live.head }
}

function liveUntil(live: Contracts.GateLive, options: liveUntil.Options): Contracts.GateLive {
  if (options.until === undefined) return live

  const first = Math.max(live.head.root === 0 ? 1 : live.head.root, options.after + 1)
  return { gates: live.gates.slice(0, Math.max(0, options.until + 1 - first)), head: live.head }
}

declare namespace liveUntil {
  type Options = { after: number; until: number | undefined }
}

function framed(head: unknown, body: Uint8Array): Framed {
  return { [FRAMED]: true, head, body }
}

function isFramed(value: unknown): value is Framed {
  return typeof value === 'object' && value !== null && FRAMED in value
}

function prefixed(parts: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((total, part) => total + 4 + part.byteLength, 0))
  const view = new DataView(out.buffer)
  let offset = 0
  for (const part of parts) {
    view.setUint32(offset, part.byteLength, true)
    out.set(part, offset + 4)
    offset += 4 + part.byteLength
  }
  return out
}

const snapshotPrefixBytes = new TextEncoder().encode('\0nanocode-snapshot\0')

async function fallbackSnapshotRows(
  shard: Contracts.GateShard,
  sessionId: string,
): Promise<readonly Contracts.GateSnapshotRow[]> {
  const encoded = new TextEncoder().encode(sessionId)
  const digest = new Uint8Array(snapshotPrefixBytes.length + encoded.length)
  digest.set(snapshotPrefixBytes, 0)
  digest.set(encoded, snapshotPrefixBytes.length)
  const found = await shard.template(digest)
  return found === null ? [] : [{ body: found, key: new Uint8Array(0) }]
}

function prefixedSnapshotRows(rows: readonly Contracts.GateSnapshotRow[]): Uint8Array {
  const parts: Uint8Array[] = []
  for (const row of rows) {
    parts.push(row.key, row.body)
  }
  return prefixed(parts)
}

function cellPath(cwd: string, path: string): string {
  return path.startsWith('/') ? path : cwd.replace(/\/+$/, '') + '/' + path
}

const universal = new Set([
  'UTC',
  'Etc/UTC',
  'UCT',
  'Etc/UCT',
  'GMT',
  'Etc/GMT',
  'GMT0',
  'Etc/GMT0',
  'GMT+0',
  'Etc/GMT+0',
  'GMT-0',
  'Etc/GMT-0',
  'Greenwich',
  'Etc/Greenwich',
  'Universal',
  'Etc/Universal',
  'Zulu',
  'Etc/Zulu',
])
const calendars = new Map<string, Intl.DateTimeFormat>()

function calendarDate(timeZone: string): number {
  if (universal.has(timeZone)) {
    const now = new Date()
    return now.getUTCFullYear() * 10_000 + (now.getUTCMonth() + 1) * 100 + now.getUTCDate()
  }
  try {
    let format = calendars.get(timeZone)
    if (!format) {
      format = new Intl.DateTimeFormat('en-US', {
        timeZone,
        year: 'numeric',
        month: 'numeric',
        day: 'numeric',
      })
      calendars.set(timeZone, format)
    }
    const parts = Object.fromEntries(
      format.formatToParts(Date.now()).map((part) => [part.type, Number(part.value)]),
    )
    return parts.year * 10_000 + parts.month * 100 + parts.day
  } catch {
    return 0
  }
}

function shellQuote(text: string): string {
  return "'" + text.replace(/'/g, "'\\''") + "'"
}

const FILE_CHUNK = 600_000

async function shellBytes(
  workspace: Contracts.WorkspaceHost,
  command: string,
): Promise<{ bytes: Uint8Array; truncated: boolean }> {
  const result = await workspace.run(
    { command, cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  if (result.exit_code !== 0)
    throw new Error(
      result.stderr.trim() || command.split(' ')[0] + ' exited with ' + result.exit_code,
    )
  return {
    bytes: Uint8Array.from(atob(result.stdout.trim()), (character) => character.charCodeAt(0)),
    truncated: result.truncated,
  }
}

export async function readBytes(
  workspace: Contracts.WorkspaceHost,
  path: string,
): Promise<Uint8Array> {
  if (workspace.readBytes) return workspace.readBytes(path)
  const whole = await workspace.run(
    { command: 'base64 -w0 -- ' + shellQuote(path), cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  if (whole.exit_code !== 0)
    throw new Error(whole.stderr.trim() || 'base64 exited with ' + whole.exit_code)
  if (!whole.truncated)
    return Uint8Array.from(atob(whole.stdout.trim()), (character) => character.charCodeAt(0))
  const size = await workspace.run(
    { command: 'wc -c < ' + shellQuote(path), cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  const total = parseInt(size.stdout, 10)
  const out = new Uint8Array(total)
  for (let offset = 0; offset < total; offset += FILE_CHUNK) {
    const chunk = await shellBytes(
      workspace,
      'tail -c +' +
        (offset + 1) +
        ' -- ' +
        shellQuote(path) +
        ' | head -c ' +
        FILE_CHUNK +
        ' | base64 -w0',
    )
    if (chunk.truncated) throw new Error('reading ' + path + ' was truncated')
    out.set(chunk.bytes, offset)
  }
  return out
}

export async function writeBytes(
  workspace: Contracts.WorkspaceHost,
  path: string,
  data: Uint8Array,
  append: boolean,
): Promise<void> {
  if (workspace.writeBytes) return workspace.writeBytes(path, data, append)
  let encoded = ''
  for (let index = 0; index < data.length; index += 0x8000)
    encoded += String.fromCharCode(...data.subarray(index, index + 0x8000))
  const result = await workspace.run(
    {
      command:
        'mkdir -p -- "$(dirname -- ' +
        shellQuote(path) +
        ')" && base64 -d ' +
        (append ? '>>' : '>') +
        ' ' +
        shellQuote(path),
      cwd: '/',
      timeout_ms: null,
      stdin: btoa(encoded),
    },
    new AbortController().signal,
  )
  if (result.exit_code !== 0)
    throw new Error(result.stderr.trim() || 'write exited with ' + result.exit_code)
}

async function projectInstructions(
  workspace: Contracts.WorkspaceHost,
  root: string,
): Promise<string | undefined> {
  for (const name of ['AGENTS.override.md', 'AGENTS.md']) {
    const text = await workspace.read(root.replace(/\/+$/, '') + '/' + name).catch(() => null)
    if (text?.trim()) return text
  }
  return undefined
}

export function sharedEngineFactory(module: WebAssembly.Module): Contracts.EngineFactory {
  type Exports = {
    memory: WebAssembly.Memory
    allocate(length: number): number
    output_length(): number
    poll(): void
    resume(pointer: number, length: number): number
    activate(pointer: number, length: number): void
    deactivate(): void
  } & Record<Contracts.EngineCall, (id: number, pointer: number, length: number) => void>

  let active: {
    host: Contracts.EngineHost
    pusher: BodyPusher
    stored: Map<bigint, Uint8Array>
    sql: ((statements: Uint8Array) => Uint8Array) | undefined
    reply: Uint8Array
  }

  let nextId = 0

  const bytes = (pointer: number, length: number) =>
    new Uint8Array(wasm.memory.buffer, pointer, length)

  function setObject(id: string) {
    const encoded = sharedEncoder.encode(id)
    const pointer = wasm.allocate(encoded.byteLength)
    new Uint8Array(wasm.memory.buffer, pointer, encoded.byteLength).set(encoded)
    wasm.activate(pointer, encoded.byteLength)
  }

  const imports = {
    body_begin: (slot: number, length: number) => active.pusher.begin(slot, length),
    body_drop: (slot: number) => active.pusher.drop(slot),
    body_push: (slot: number, pointer: number, length: number) =>
      active.pusher.push(slot, pointer, length),
    body_push_cache: (slot: number, lo: number, hi: number, pointer: number, length: number) =>
      active.pusher.pushCache(slot, lo, hi, pointer, length),
    body_push_cached: (slot: number, lo: number, hi: number) =>
      active.pusher.pushCached(slot, lo, hi),
    chunk_put: (lo: number, hi: number, pointer: number, length: number) =>
      active.pusher.chunkPut(lo, hi, pointer, length),
    chunk_length: (lo: number, hi: number) => active.pusher.chunkLength(lo, hi),
    chunk_get: (lo: number, hi: number, pointer: number, length: number) =>
      active.pusher.chunkGet(lo, hi, pointer, length),
    chunk_read: (lo: number, hi: number, at: number, pointer: number, length: number) =>
      active.pusher.chunkRead(lo, hi, at, pointer, length),
    chunk_drop: (lo: number, hi: number) => active.pusher.chunkDrop(lo, hi),
    row_read: (key: number, keyLength: number, pointer: number, length: number) => {
      const body = active.host.rowRead?.(bytes(key, keyLength).slice(), length)
      if (!body || body.byteLength !== length) return 0
      bytes(pointer, length).set(body)
      return 1
    },
    dispatch: (id: number, pointer: number, length: number) =>
      active.host.dispatch(id, bytes(pointer, length)),
    dispatch_body: (
      id: number,
      pointer: number,
      length: number,
      body: number,
      bodyLength: number,
    ) => active.host.dispatch(id, bytes(pointer, length), bytes(body, bodyLength).slice()),
    dispatch_pushed: (id: number, pointer: number, length: number, slot: number) =>
      active.host.dispatch(id, bytes(pointer, length), active.pusher.take(slot)),
    cancel: (id: number) => active.host.cancel(id),
    clock: (monotonic: number) => (monotonic ? performance.now() : Date.now()),
    calendar_date: (pointer: number, length: number) =>
      calendarDate(sharedDecoder.decode(bytes(pointer, length))),
    random: (pointer: number, length: number) => {
      crypto.getRandomValues(bytes(pointer, length))
    },
    reply: (id: number, pointer: number, length: number) =>
      active.host.reply(id, bytes(pointer, length)),
    panicked: (pointer: number, length: number) => active.host.panicked(bytes(pointer, length)),
    snapshot_length: (setup: bigint) => active.stored.get(setup)?.length ?? 0,
    snapshot_read: (setup: bigint, pointer: number, length: number) => {
      bytes(pointer, length).set(active.stored.get(setup)!)
    },
    snapshot_write: (setup: bigint, pointer: number, length: number) => {
      active.stored.set(setup, bytes(pointer, length).slice())
    },
  }
  const resumeImports = {
    sql: (pointer: number, length: number) => {
      if (!active.sql) throw new Error('the resume path reads SQL only while it renders')
      active.reply = active.sql(bytes(pointer, length).slice())
      return active.reply.byteLength
    },
    sql_read: (pointer: number) => {
      bytes(pointer, active.reply.byteLength).set(active.reply)
    },
  }

  const instance = instantiateModule(module, { host: imports, resume: resumeImports })
  let wasm: Exports

  return async (
    _module: WebAssembly.Module,
    host: Contracts.EngineHost,
  ): Promise<Contracts.Engine> => {
    if (!wasm) wasm = (await instance).exports as unknown as Exports
    const pusher = createBodyPusher(bytes)
    const stored = new Map<bigint, Uint8Array>()
    const objectId = String(nextId++)
    return {
      get memoryBytes() {
        return wasm.memory.buffer.byteLength
      },
      enter(call, id, length, fill) {
        active = { host, pusher, stored, sql: undefined, reply: new Uint8Array(0) }
        setObject(objectId)
        if (call && fill) {
          const pointer = wasm.allocate(length)
          fill(new Uint8Array(wasm.memory.buffer, pointer, length))
          wasm[call](id, pointer, length)
        }
        wasm.poll()
      },
      resume(input, read) {
        active = { host, pusher, stored, sql: read, reply: new Uint8Array(0) }
        setObject(objectId)
        try {
          const pointer = wasm.allocate(input.byteLength)
          new Uint8Array(wasm.memory.buffer, pointer, input.byteLength).set(input)
          const at = wasm.resume(pointer, input.byteLength)
          return new Uint8Array(wasm.memory.buffer, at, wasm.output_length()).slice()
        } finally {
          active.sql = undefined
          active.reply = new Uint8Array(0)
        }
      },
    }
  }
}
