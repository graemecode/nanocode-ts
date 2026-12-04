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
  root_regions_adopted: number
  root_regions_dropped: number
  root_regions_invalid: number
  root_regions_stale: number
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

const snapshots = new WeakMap<WebAssembly.Module, Map<bigint, Uint8Array>>()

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
  let bodyBuffer: Uint8Array | undefined
  const imports = {
    dispatch: (id: number, pointer: number, length: number) =>
      host.dispatch(id, bytes(pointer, length)),
    dispatch_body: (
      id: number,
      pointer: number,
      length: number,
      body: number,
      bodyLength: number,
    ) => {
      const src = bytes(body, bodyLength)
      if (!bodyBuffer || bodyBuffer.byteLength < bodyLength) bodyBuffer = new Uint8Array(bodyLength)
      const dst = new Uint8Array(bodyBuffer.buffer, 0, bodyLength)
      dst.set(src)
      host.dispatch(id, bytes(pointer, length), dst)
    },
    cancel: (id: number) => host.cancel(id),
    clock: (monotonic: number) => (monotonic ? performance.now() : Date.now()),
    calendar_date: (pointer: number, length: number) =>
      calendarDate(new TextDecoder().decode(bytes(pointer, length))),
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
  const instance = await WebAssembly.instantiate(module, { host: imports, resume })
  const wasm = instance.exports as unknown as Exports
  exports = wasm
  return {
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
      root_regions_adopted: 0,
      root_regions_dropped: 0,
      root_regions_invalid: 0,
      root_regions_stale: 0,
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
    opNames: new Map<string, { queue: string; host: string }>(),
  }
  state.sql = sql
  state.options = options
  const hostOptions =
    (options.gate_log ?? true) && options.log_retained_turns === undefined
      ? { ...options, log_retained_turns: gateLogRetainedTurns }
      : options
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

    accept(id: number, bytes: Uint8Array, body?: Uint8Array) {
      const received = performance.now()
      state.counters.bridge_request_bytes += bytes.byteLength + (body?.byteLength ?? 0)
      state.counters.host_calls++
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
                resolve(null)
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
          return (
            (await state.options.tools.call(
              request.name,
              request.input,
              controller.signal,
              request.context,
            )) ?? null
          )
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
                internal.regionStatements(request),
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
          return await internal.shard(request.session.key).append({
            chunks: body.slice(request.gate),
            compaction: request.compaction,
            epoch: request.epoch,
            gate: body.slice(0, request.gate),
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
        case 'gate_put_template': {
          const body: Uint8Array = request.body
          await internal.shard(request.key).putTemplate({
            body: body.slice(request.digest),
            digest: body.slice(0, request.digest),
          })
          return null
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
              internal.regionStatements(request),
              request.access,
            ),
          )
        }
        case 'root_region': {
          const started = performance.now()
          const rows = await state.sql.transaction(
            'store',
            'root_region',
            [
              [rootRegionSchema],
              ['SELECT region FROM nanocode_root_region WHERE session_id = ?', request.session_id],
            ],
            'schema',
          )
          state.timings.record('root_region.read', performance.now() - started)
          const region = rows[1]?.[0]?.[0]
          return region instanceof ArrayBuffer ? new Uint8Array(region) : null
        }
        case 'root_region_event': {
          if (request.event === 'adopted') state.counters.root_regions_adopted++
          else if (request.event === 'stale') state.counters.root_regions_stale++
          else state.counters.root_regions_invalid++
          return null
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

    regionStatements(request: any): Contracts.Statement[] {
      const region = request.root_region
      const statements = internal.statements(request.statements, region ? undefined : request.body)
      if (!region) return statements

      const body: Uint8Array | undefined = request.body
      const fits =
        region.put &&
        body !== undefined &&
        (state.sql.value_limit === undefined ||
          state.encoder.encode(region.session_id).length + body.byteLength <= state.sql.value_limit)
      if (region.put && !fits) state.counters.root_regions_dropped++
      return [
        ...statements,
        [rootRegionSchema],
        fits
          ? [
              'INSERT OR REPLACE INTO nanocode_root_region (session_id, region) VALUES (?, ?)',
              region.session_id,
              body.slice().buffer,
            ]
          : ['DELETE FROM nanocode_root_region WHERE session_id = ?', region.session_id],
      ]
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
        body.byteLength === speculative.body.byteLength &&
        body.every((byte, index) => byte === speculative.body[index])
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

    async init(config: Record<string, unknown>): Promise<void> {
      try {
        const started = performance.now()
        const opened = (await internal.send('init', { config })) as {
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
          if ((hostOptions.gate_log ?? true) && sql.sole_writer) {
            const checked = await sql.transaction(
              'log',
              'migrate_check',
              [
                ["SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'nanocode_log'"],
                [
                  "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'nanocode_gatelog_migrated'",
                ],
              ],
              'read',
            )
            const held =
              checked[0]?.length && !checked[1]?.length
                ? (
                    await sql.transaction(
                      'log',
                      'migrate_rows',
                      [['SELECT 1 FROM nanocode_log LIMIT 1']],
                      'read',
                    )
                  )[0]?.length
                : 0
            if (held) {
              // Repair: check for the split-brain case where nanocode_log has data AND
              // mws_gate already has data from a bce3756-era gate_log session whose
              // unscoped migration found "no facts". In this case skip migrate_one_log
              // (which would PK-conflict with existing mws_gate rows) and preserve
              // both datasets: the gate log keeps the bce3756-era turns, and
              // nanocode_log rows are backed up to nanocode_log_repair.
              const gateExists = (
                await sql.transaction(
                  'log',
                  'repair_check',
                  [
                    ["SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'mws_gate'"],
                  ],
                  'read',
                )
              )[0]?.length
              const gateHeld = gateExists
                ? (
                    await sql.transaction(
                      'log',
                      'repair_gate_rows',
                      [['SELECT 1 FROM mws_gate LIMIT 1']],
                      'read',
                    )
                  )[0]?.length
                : 0

              if (gateHeld) {
                // Split-brain: nanocode_log has unmigrated data AND mws_gate already
                // has rows from a bce3756-era session whose unscoped migration found
                // "no facts". The gate log holds only post-switch turns; opening from
                // it alone would silently drop the pre-switch turns that exist only in
                // nanocode_log. Back up the gate data for a later merge repair, then
                // keep this session on the turn log so every turn stays in context.
                await sql.transaction(
                  'log',
                  'repair_backup',
                  [
                    [
                      'CREATE TABLE IF NOT EXISTS mws_gate_bce3756 AS SELECT * FROM mws_gate WHERE 0',
                    ],
                    ['INSERT OR IGNORE INTO mws_gate_bce3756 SELECT * FROM mws_gate'],
                  ],
                  'write',
                )
                // Reconfigure the WASM to open on the turn log instead of the gate log.
                // No migrated marker is written — the turn log stays the source of truth.
                hostOptions.gate_log = false
                await configure(internal, sql, hostOptions)
              } else {
                // Normal migration: no existing gate data, safe to run migrate_one_log.
                const result = (await internal.send('migrate_one_log', {
                  scope: cold?.config?.scope ?? opening?.scope,
                  session_id: cold?.config?.session_id ?? opening?.session_id ?? '',
                  provider: cold?.config?.provider ?? opening?.provider,
                  placement: opening?.placement ?? false,
                  workspace: opening?.workspace,
                  unfinished: hostOptions.log_migrate_unfinished === true,
                })) as Record<string, unknown>
                if (result.verified) {
                  await sql.transaction(
                    'log',
                    'migrate_marker',
                    [
                      [
                        'CREATE TABLE IF NOT EXISTS nanocode_gatelog_migrated (migrated_at TEXT NOT NULL)',
                      ],
                      [
                        "INSERT INTO nanocode_gatelog_migrated (migrated_at) VALUES (datetime('now'))",
                      ],
                    ],
                    'write',
                  )
                }
              }
            }
          }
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
      const resumable =
        hostOptions.resume === true &&
        (hostOptions.gate_log ?? true) === true &&
        hostOptions.gate_shard === undefined &&
        init.provider === 'claude' &&
        init.code_mode === false &&
        !init.subscription &&
        !init.hands &&
        !init.remote &&
        (init.gateway === undefined || init.gateway === 'vercel') &&
        !init.root_region &&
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
      await internal.warm({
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

    async compact(): Promise<Contracts.Compacted> {
      return (await internal.command('compact', {})) as Contracts.Compacted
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
  if (!options.resume || !(options.gate_log ?? true)) await internal.warm()

  return self
}

async function configure(
  internal: { send(op: string, fields: object): Promise<unknown> },
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
) {
  if (
    sql.value_limit !== undefined ||
    (options.gate_log ?? true) ||
    options.log_at_risk !== undefined ||
    options.log_model_boundaries !== undefined ||
    options.gate_shard !== undefined ||
    options.live === undefined ||
    options.log_retained_turns !== undefined ||
    options.memory_budget !== undefined ||
    options.published === undefined ||
    sql.sole_writer !== undefined ||
    options.websocket_message_bytes_max !== undefined ||
    options.blobs
  ) {
    await internal.send('configure', {
      at_risk: options.log_at_risk,
      blob_threshold: options.blobs
        ? (options.blobs.threshold ?? sql.value_limit ?? Number.MAX_SAFE_INTEGER)
        : undefined,
      gate_log: options.gate_log ?? true,
      gate_shard: options.gate_shard !== undefined,
      live: options.live !== undefined,
      memory_budget: options.memory_budget,
      model_boundaries: options.log_model_boundaries,
      published: options.published !== undefined,
      retain_finished: options.log_retained_turns,
      sole_writer: sql.sole_writer,
      value_limit: sql.value_limit,
      websocket_message_bytes_max: options.websocket_message_bytes_max,
    })
  }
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

const rootRegionSchema =
  'CREATE TABLE IF NOT EXISTS nanocode_root_region (session_id TEXT PRIMARY KEY, region BLOB NOT NULL)'

type Encoded = { [ENCODED]: true; fill(target: Uint8Array): void; length: number }

function encodedReply(length: number, fill: (target: Uint8Array) => void): Encoded {
  return { [ENCODED]: true, fill, length }
}

function isEncoded(value: unknown): value is Encoded {
  return typeof value === 'object' && value !== null && ENCODED in value
}

type Framed = { [FRAMED]: true; head: unknown; body: Uint8Array }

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
    stored: Map<bigint, Uint8Array>
    sql: ((statements: Uint8Array) => Uint8Array) | undefined
    reply: Uint8Array
  }

  let nextId = 0

  const bytes = (pointer: number, length: number) =>
    new Uint8Array(wasm.memory.buffer, pointer, length)

  function setObject(id: string) {
    const encoded = new TextEncoder().encode(id)
    const pointer = wasm.allocate(encoded.byteLength)
    new Uint8Array(wasm.memory.buffer, pointer, encoded.byteLength).set(encoded)
    wasm.activate(pointer, encoded.byteLength)
  }

  const imports = {
    dispatch: (id: number, pointer: number, length: number) =>
      active.host.dispatch(id, bytes(pointer, length)),
    dispatch_body: (
      id: number,
      pointer: number,
      length: number,
      body: number,
      bodyLength: number,
    ) => active.host.dispatch(id, bytes(pointer, length), bytes(body, bodyLength).slice()),
    cancel: (id: number) => active.host.cancel(id),
    clock: (monotonic: number) => (monotonic ? performance.now() : Date.now()),
    calendar_date: (pointer: number, length: number) =>
      calendarDate(new TextDecoder().decode(bytes(pointer, length))),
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

  const instance = WebAssembly.instantiate(module, { host: imports, resume: resumeImports })
  let wasm: Exports

  return async (
    _module: WebAssembly.Module,
    host: Contracts.EngineHost,
  ): Promise<Contracts.Engine> => {
    if (!wasm) wasm = (await instance).exports as unknown as Exports
    const stored = new Map<bigint, Uint8Array>()
    const objectId = String(nextId++)
    return {
      get memoryBytes() {
        return wasm.memory.buffer.byteLength
      },
      enter(call, id, length, fill) {
        active = { host, stored, sql: undefined, reply: new Uint8Array(0) }
        setObject(objectId)
        if (call && fill) {
          const pointer = wasm.allocate(length)
          fill(new Uint8Array(wasm.memory.buffer, pointer, length))
          wasm[call](id, pointer, length)
        }
        wasm.poll()
      },
      resume(input, read) {
        active = { host, stored, sql: read, reply: new Uint8Array(0) }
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
