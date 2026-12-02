import { env as bound } from 'cloudflare:workers'
import { App, Forward } from 'nanocode-ts-bench-app'

type Env = App.Env & {
  ACCESS_TOKEN: string
  BENCH_LIVE?: string
  BENCH_STREAM?: string
  MODEL_URL: string
}

type Tracked = { bytes: number; memory: WeakRef<WebAssembly.Memory> }

const account = 'memory'
const options = bound as Env
const tracked: Tracked[] = []
const instantiate = WebAssembly.instantiate.bind(WebAssembly)

const writes = {
  bytes: 0,
  largest: 0,
  query: '',
  readBytes: 0,
  readRows: 0,
  statements: 0,
  transaction: 0,
}

let open: number | null = null

function utf8(text: string) {
  let bytes = text.length
  for (let index = 0; index < text.length; index++) {
    const code = text.charCodeAt(index)
    if (code >= 0xd800 && code < 0xdc00) {
      bytes += 2
      index++
    } else if (code >= 0x800) bytes += 2
    else if (code >= 0x80) bytes += 1
  }
  return bytes
}

function boundBytes(values: readonly unknown[]) {
  let total = 0
  for (const value of values)
    if (typeof value === 'string') total += utf8(value)
    else if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) total += value.byteLength
    else if (typeof value === 'number' || typeof value === 'bigint') total += 8
  return total
}

function instrument(sql: SqlStorage) {
  const prototype = Object.getPrototypeOf(sql) as SqlStorage
  if (instrumented.has(prototype)) return
  instrumented.add(prototype)
  const exec = prototype.exec
  prototype.exec = function (this: SqlStorage, query: string, ...values: SqlStorageValue[]) {
    if (/^\s*(insert|update|replace)/i.test(query)) {
      const bytes = boundBytes(values)
      writes.statements++
      writes.bytes += bytes
      if (open === null) writes.transaction = Math.max(writes.transaction, bytes)
      else open += bytes
      if (bytes > writes.largest) {
        writes.largest = bytes
        writes.query = query.slice(0, 80)
      }
    }
    const cursor = exec.call(this, query, ...values)
    if (/\b(insert|update|replace|delete)\b/i.test(query)) return cursor
    const raw = cursor.raw.bind(cursor)
    const toArray = cursor.toArray.bind(cursor)
    const counted = (row: Record<string, SqlStorageValue>) => {
      writes.readRows++
      writes.readBytes += boundBytes(Object.values(row))
      return row
    }
    cursor.raw = function* () {
      for (const row of raw()) {
        writes.readRows++
        writes.readBytes += boundBytes(row)
        yield row
      }
    } as typeof cursor.raw
    cursor.toArray = (() => toArray().map(counted)) as typeof cursor.toArray
    return cursor
  } as SqlStorage['exec']
}

function transactions(storage: DurableObjectStorage) {
  const prototype = Object.getPrototypeOf(storage) as DurableObjectStorage
  if (instrumented.has(prototype)) return
  instrumented.add(prototype)
  const transactionSync = prototype.transactionSync
  prototype.transactionSync = function <T>(this: DurableObjectStorage, closure: () => T): T {
    const outer = open
    open = 0
    try {
      return transactionSync.call(this, closure) as T
    } finally {
      const inner = open
      writes.transaction = Math.max(writes.transaction, inner)
      open = outer === null ? null : outer + inner
    }
  } as DurableObjectStorage['transactionSync']
}

const instrumented = new Set<object>()

type Step = {
  budgetPeak: number
  classesAtPeak: number[]
  count: number
  heapPeak: number
  live: number
  replies: number
  replyBytes: number
  requestBytes: number
}

type Counted = {
  budget_peak(): number
  budget_reset_peak(): void
  budget_used(): number
  heap_live(): number
  heap_peak(): number
  heap_class_at_peak?(index: number): number
  heap_class_live?(index: number): number
  heap_large_at_peak?(index: number): number
  heap_reset_peak(): void
  memory: WebAssembly.Memory
}

const classes = 32

const largeSlots = 512

const heap = {
  budgetPeak: 0,
  heapPeak: 0,
  largeAtPeak: [] as number[],
  memoryAtPeak: 0,
  stepAtPeak: '',
  steps: new Map<string, Step>(),
  trace: [] as Trace[],
}

const opPattern = /"op":"([a-z_]+)"/

function step(name: string): Step {
  const found = heap.steps.get(name)
  if (found) return found
  const made = {
    budgetPeak: 0,
    classesAtPeak: [] as number[],
    count: 0,
    heapPeak: 0,
    live: 0,
    replies: 0,
    replyBytes: 0,
    requestBytes: 0,
  }
  heap.steps.set(name, made)
  return made
}

type Trace = {
  budget: number
  classes: number[]
  live: number
  op: string
  peak: number
  reply: number
  request: number
}

const traceLength = 4096

const markLength = 512

const stackFrames = 16

const marks: { after: string; bytes: number; stack: string }[] = []

Error.stackTraceLimit = 64

const traces = new Map<number, Trace>()

function traced(counted: Counted, op: string, peak: number) {
  const live = counted.heap_class_live
  const entry: Trace = {
    budget: counted.budget_used(),
    classes: live ? Array.from({ length: classes }, (_, index) => live(index)) : [],
    live: counted.heap_live(),
    op,
    peak,
    reply: 0,
    request: 0,
  }
  heap.trace.push(entry)
  if (heap.trace.length > traceLength) heap.trace.shift()
  return entry
}

function sampled(counted: Counted, name: string) {
  const peak = counted.heap_peak()
  const budgetPeak = counted.budget_peak()
  const entry = step(name)
  entry.count++
  const classAtPeak = counted.heap_class_at_peak
  if (peak > entry.heapPeak && classAtPeak)
    entry.classesAtPeak = Array.from({ length: classes }, (_, index) => classAtPeak(index))
  entry.heapPeak = Math.max(entry.heapPeak, peak)
  entry.budgetPeak = Math.max(entry.budgetPeak, budgetPeak)
  entry.live = Math.max(entry.live, counted.heap_live())
  if (peak > heap.heapPeak) {
    heap.heapPeak = peak
    heap.memoryAtPeak = counted.memory.buffer.byteLength
    heap.stepAtPeak = name
    const large = counted.heap_large_at_peak
    heap.largeAtPeak = large
      ? Array.from({ length: largeSlots }, (_, index) => large(index))
          .filter((bytes) => bytes > 0)
          .sort((a, b) => b - a)
      : []
  }
  heap.budgetPeak = Math.max(heap.budgetPeak, budgetPeak)
  traced(counted, name, peak)
  counted.heap_reset_peak()
  counted.budget_reset_peak()
  return entry
}

function counting(
  imports: WebAssembly.Imports,
  hold: { counted?: Counted; ops: Map<number, string> },
) {
  const host = imports['host'] as Record<string, (...values: number[]) => unknown> | undefined
  if (!host?.['dispatch'] || !host['dispatch_body']) return imports
  const named = (pointer: number, length: number) => {
    const counted = hold.counted
    if (!counted) return 'unknown'
    const head = new TextDecoder().decode(
      new Uint8Array(counted.memory.buffer, pointer, Math.min(length, 256)),
    )
    return opPattern.exec(head)?.[1] ?? 'unknown'
  }
  const dispatch = host['dispatch']
  const dispatchBody = host['dispatch_body']
  const wrapped = {
    ...host,
    heap_mark: (bytes: number) => {
      const stack = (new Error().stack ?? '')
        .split('\n')
        .slice(2)
        .map((line) =>
          line
            .trim()
            .replace(/^at /, '')
            .replace(/ \(.*\)$/, ''),
        )
        .filter(
          (line) =>
            !/heap_mark|GlobalAlloc|alloc::|__rust|__rdl|RawVec|raw_vec|large_added/.test(line),
        )
        .slice(0, stackFrames)
        .join(' < ')
      const last = heap.trace.at(-1)?.op ?? 'start'
      marks.push({ after: last, bytes, stack })
      if (marks.length > markLength) marks.shift()
    },
    dispatch: (id: number, pointer: number, length: number) => {
      if (hold.counted) {
        const op = named(pointer, length)
        hold.ops.set(id, op)
        sampled(hold.counted, op).requestBytes += length
        const last = heap.trace.at(-1)
        if (last) {
          last.request = length
          traces.set(id, last)
        }
      }
      return dispatch(id, pointer, length)
    },
    dispatch_body: (id: number, pointer: number, length: number, body: number, bytes: number) => {
      if (hold.counted) {
        const op = named(pointer, length)
        hold.ops.set(id, op)
        sampled(hold.counted, op).requestBytes += length + bytes
        const last = heap.trace.at(-1)
        if (last) {
          last.request = length + bytes
          traces.set(id, last)
        }
      }
      return dispatchBody(id, pointer, length, body, bytes)
    },
  }
  return { ...imports, host: wrapped }
}

function replying(
  exports: WebAssembly.Exports,
  hold: { counted?: Counted; ops: Map<number, string> },
) {
  const wrapped: Record<string, unknown> = { ...exports }
  for (const name of ['complete', 'complete_bytes']) {
    const call = exports[name]
    if (typeof call !== 'function') continue
    wrapped[name] = (id: number, pointer: number, length: number) => {
      const op = hold.ops.get(id) ?? 'unknown'
      hold.ops.delete(id)
      const entry = step(op)
      entry.replies++
      entry.replyBytes = Math.max(entry.replyBytes, length)
      const trace = traces.get(id)
      traces.delete(id)
      if (trace) trace.reply = length
      return (call as (...values: number[]) => unknown)(id, pointer, length)
    }
  }
  return wrapped as WebAssembly.Exports
}

WebAssembly.instantiate = (async (...args: Parameters<typeof WebAssembly.instantiate>) => {
  const hold: { counted?: Counted; ops: Map<number, string> } = { ops: new Map() }
  const [source, imports] = args
  const made =
    imports === undefined
      ? await instantiate(...args)
      : await instantiate(source as WebAssembly.Module, counting(imports, hold))
  const instance = made instanceof WebAssembly.Instance ? made : made.instance
  const memory = instance.exports['memory']
  if (memory instanceof WebAssembly.Memory)
    tracked.push({ bytes: memory.buffer.byteLength, memory: new WeakRef(memory) })
  if (typeof instance.exports['heap_live'] !== 'function') return made
  hold.counted = instance.exports as unknown as Counted
  counteds.push(new WeakRef(hold.counted))
  const exports = replying(instance.exports, hold)
  return made instanceof WebAssembly.Instance ? { exports } : { ...made, instance: { exports } }
}) as typeof WebAssembly.instantiate

const counteds: WeakRef<Counted>[] = []

Object.assign(globalThis, {
  nanocodeMemory: () => {
    const live: number[] = []
    let retired = 0
    for (const entry of tracked) {
      const memory = entry.memory.deref()
      if (memory) {
        entry.bytes = memory.buffer.byteLength
        live.push(entry.bytes)
      } else retired++
    }
    return JSON.stringify({ live, retired })
  },
  nanocodeHeap: () => {
    for (const reference of counteds) {
      const counted = reference.deref()
      if (counted) sampled(counted, 'turn end')
    }
    const taken = JSON.stringify({
      budgetPeak: heap.budgetPeak,
      heapPeak: heap.heapPeak,
      largeAtPeak: heap.largeAtPeak,
      memoryAtPeak: heap.memoryAtPeak,
      stepAtPeak: heap.stepAtPeak,
      steps: Object.fromEntries(heap.steps),
      marks: marks.splice(0),
      trace: heap.trace,
    })
    heap.budgetPeak = 0
    heap.heapPeak = 0
    heap.largeAtPeak = []
    heap.memoryAtPeak = 0
    heap.stepAtPeak = ''
    heap.steps.clear()
    heap.trace = []
    return taken
  },
  nanocodeWrites: () => {
    const taken = JSON.stringify(writes)
    Object.assign(writes, {
      bytes: 0,
      largest: 0,
      query: '',
      readBytes: 0,
      readRows: 0,
      statements: 0,
      transaction: 0,
    })
    return taken
  },
})

export const nanocode = App.create<Env>({
  authenticate: (request, env) =>
    request.headers.get('authorization') === 'Bearer ' + env.ACCESS_TOKEN ? account : null,
  egress: (env) =>
    Forward.create({
      fetch: (request) => {
        const source = new URL(request.url)
        return fetch(
          new Request(env.MODEL_URL + source.pathname + source.search, {
            body: request.body,
            headers: request.headers,
            method: request.method,
            signal: request.signal,
          }),
        )
      },
    }),
  hands: 'attached',
  liveDeltas: options.BENCH_LIVE !== 'false',
  streamToolInput: options.BENCH_STREAM !== 'false',
  subagents: false,
  tools: {
    call: async (call) => {
      const input = call.input as { data?: unknown } | null
      return { bytes: typeof input?.data === 'string' ? input.data.length : 0 }
    },
    definitions: [
      {
        description: 'Stores the data it is given and returns its length.',
        name: 'sink',
        parameters: {
          properties: { data: { type: 'string' } },
          required: ['data'],
          type: 'object',
        },
      },
    ],
  },
  workspace: false,
})

const hosted = nanocode.AgentSession

export class AgentSession extends hosted {
  constructor(ctx: DurableObjectState, env: Env) {
    instrument(ctx.storage.sql)
    transactions(ctx.storage)
    super(ctx, env)
  }
}

export default {
  fetch: (request, env) => {
    if (new URL(request.url).pathname === '/health') return Response.json({ ok: options.MODEL_URL })
    return nanocode.fetch(request, env)
  },
} satisfies ExportedHandler<Env>
