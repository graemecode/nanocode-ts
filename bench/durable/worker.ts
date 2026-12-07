import { App, Forward } from 'nanocode-ts-bench-app'

type Env = App.Env & {
  ACCESS_TOKEN: string
  KILL_LOG_URL?: string
  MODEL_DELAY_FIXED_MS?: string
  MODEL_DELAY_MS?: string
  PAYLOAD: string
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

const stats = {
  alarm_deletes: 0,
  alarms: 0,
  bound_bytes: 0,
  deletes: 0,
  do_alarm_runs: 0,
  do_fetch_calls: 0,
  do_rpc_calls: 0,
  inserts: 0,
  others: 0,
  selects: 0,
  statements: 0,
  syncs: 0,
  transactions: 0,
  updates: 0,
}
let activeCount = 0
let activeMs = 0
let activeStartedAt: number | null = null
let cursors: [{ rowsRead: number; rowsWritten: number }, string, number][] = []
const queryRows = new Map<string, number>()
const queries = new Map<string, number>()
const queryBytes = new Map<string, number>()
const rpcBreakdown = new Map<string, number>()
const instrumented = new Set<object>()
const model = { requests: 0, last_messages: 0, last_request_bytes: 0, tool_result_bytes: 0 }

const rpcMethods = [
  'ackSteers',
  'begin',
  'blobGet',
  'blobPut',
  'cancelTurn',
  'clearCancelled',
  'clearPartialGates',
  'deliverEvents',
  'enqueueSteer',
  'handAllowed',
  'handCancel',
  'handExecute',
  'handList',
  'handRecord',
  'handRecover',
  'readMeta',
  'readOpen',
  'setAlarm',
  'setMigrating',
  'sqlRead',
  'sqlTransaction',
] as const

function enterActive() {
  if (activeCount === 0) activeStartedAt = performance.now()
  activeCount++
}

function leaveActive() {
  if (activeCount === 0) return
  activeCount--
  if (activeCount === 0 && activeStartedAt !== null) {
    activeMs += Math.max(0, performance.now() - activeStartedAt)
    activeStartedAt = null
  }
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    value !== null &&
    (typeof value === 'object' || typeof value === 'function') &&
    typeof (value as { then?: unknown }).then === 'function'
  )
}

function trackCall<T>(run: () => T): T {
  enterActive()
  let result: T
  try {
    result = run()
  } catch (error) {
    leaveActive()
    throw error
  }
  if (isPromiseLike(result)) return Promise.resolve(result).finally(leaveActive) as T
  leaveActive()
  return result
}

function utf8(text: string) {
  return new TextEncoder().encode(text).byteLength
}

function boundBytes(values: readonly unknown[]) {
  let total = 0
  for (const value of values)
    if (typeof value === 'string') total += utf8(value)
    else if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) total += value.byteLength
    else if (typeof value === 'number' || typeof value === 'bigint') total += 8
  return total
}

function wrapWaitUntil(target: DurableObjectState) {
  if (instrumented.has(target)) return
  instrumented.add(target)
  const waitUntil = target.waitUntil
  if (typeof waitUntil !== 'function') return
  target.waitUntil = function (this: DurableObjectState, promise: Promise<unknown>) {
    enterActive()
    const tracked = Promise.resolve(promise).finally(leaveActive)
    return waitUntil.call(this, tracked)
  }
}

function instrumentPrototype(proto: Record<string, unknown>) {
  if (instrumented.has(proto)) return
  instrumented.add(proto)
  for (const name of rpcMethods) {
    const original = proto[name]
    if (typeof original !== 'function') continue
    proto[name] = function (this: unknown, ...args: unknown[]) {
      stats.do_rpc_calls++
      rpcBreakdown.set(name, (rpcBreakdown.get(name) ?? 0) + 1)
      return trackCall(() => (original as (...callArgs: unknown[]) => unknown).apply(this, args))
    }
  }
}

function instrument(ctx: DurableObjectState) {
  if (Object.prototype.hasOwnProperty.call(ctx, 'waitUntil')) wrapWaitUntil(ctx)
  else {
    const state = Object.getPrototypeOf(ctx) as DurableObjectState | null
    if (state) wrapWaitUntil(state)
  }
  const sql = Object.getPrototypeOf(ctx.storage.sql) as SqlStorage
  if (!instrumented.has(sql)) {
    instrumented.add(sql)
    const exec = sql.exec
    sql.exec = function (this: SqlStorage, query: string, ...values: SqlStorageValue[]) {
      stats.statements++
      const verb = /^\s*(\w+)/.exec(query)?.[1]?.toLowerCase()
      if (verb === 'select' || verb === 'with') stats.selects++
      else if (verb === 'insert' || verb === 'replace') stats.inserts++
      else if (verb === 'update') stats.updates++
      else if (verb === 'delete') stats.deletes++
      else stats.others++
      const bytes = boundBytes(values)
      const writeBytes = verb === 'insert' || verb === 'replace' || verb === 'update' ? bytes : 0
      if (writeBytes > 0) stats.bound_bytes += writeBytes
      const key = query.replace(/\s+/g, ' ').trim().slice(0, 90)
      queries.set(key, (queries.get(key) ?? 0) + 1)
      queryBytes.set(key, (queryBytes.get(key) ?? 0) + bytes)
      const cursor = exec.call(this, query, ...values)
      cursors.push([cursor, key, writeBytes])
      return cursor
    } as SqlStorage['exec']
  }
  const storage = Object.getPrototypeOf(ctx.storage) as DurableObjectStorage
  if (!instrumented.has(storage)) {
    instrumented.add(storage)
    const transactionSync = storage.transactionSync
    storage.transactionSync = function <T>(this: DurableObjectStorage, closure: () => T): T {
      stats.transactions++
      return transactionSync.call(this, closure) as T
    } as DurableObjectStorage['transactionSync']
    const setAlarm = storage.setAlarm
    storage.setAlarm = function (
      this: DurableObjectStorage,
      ...args: Parameters<DurableObjectStorage['setAlarm']>
    ) {
      stats.alarms++
      return setAlarm.apply(this, args)
    } as DurableObjectStorage['setAlarm']
    const deleteAlarm = storage.deleteAlarm
    storage.deleteAlarm = function (
      this: DurableObjectStorage,
      ...args: Parameters<DurableObjectStorage['deleteAlarm']>
    ) {
      stats.alarm_deletes++
      return deleteAlarm.apply(this, args)
    } as DurableObjectStorage['deleteAlarm']
    const sync = storage.sync
    storage.sync = function (this: DurableObjectStorage) {
      stats.syncs++
      return sync.call(this)
    } as DurableObjectStorage['sync']
  }
}

function take(detail: boolean) {
  const now = performance.now()
  if (activeCount > 0 && activeStartedAt !== null) {
    activeMs += Math.max(0, now - activeStartedAt)
    activeStartedAt = now
  }
  const do_active_ms = activeMs
  activeMs = 0

  let billed_rows_read = 0
  let billed_rows_written = 0
  let rows_read = 0
  let rows_written = 0
  for (const entry of cursors) {
    const [cursor, key, writeBytes] = entry
    rows_read += cursor.rowsRead
    rows_written += cursor.rowsWritten
    billed_rows_read += cursor.rowsRead
    billed_rows_written +=
      cursor.rowsWritten > 0 ? Math.max(cursor.rowsWritten, Math.ceil(writeBytes / 4096)) : 0
    queryRows.set(key, (queryRows.get(key) ?? 0) + cursor.rowsRead)
  }
  cursors = []
  const do_rpc_breakdown = Object.fromEntries(
    [...rpcBreakdown].sort((a, b) => a[0].localeCompare(b[0])),
  )
  rpcBreakdown.clear()
  const taken = {
    ...stats,
    billed_rows_read,
    billed_rows_written,
    do_active_ms,
    do_rpc_breakdown,
    model: { ...model },
    rows_read,
    rows_written,
    ...(detail
      ? {
          queries: Object.fromEntries(
            [...queries]
              .sort((a, b) => b[1] - a[1])
              .map((entry) => [
                entry[0],
                [entry[1], queryBytes.get(entry[0]) ?? 0, queryRows.get(entry[0]) ?? 0],
              ]),
          ),
        }
      : {}),
  }
  for (const key of Object.keys(stats) as (keyof typeof stats)[]) stats[key] = 0
  if (detail) {
    queries.clear()
    queryBytes.clear()
    queryRows.clear()
  }
  return taken
}

const encoder = new TextEncoder()

function sse(events: [string, unknown][]) {
  return new Response(
    encoder.encode(
      events
        .map(([name, data]) => 'event: ' + name + '\ndata: ' + JSON.stringify(data) + '\n\n')
        .join(''),
    ),
    { headers: { 'content-type': 'text/event-stream' } },
  )
}

function text(content: unknown): string {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content
    .map((part) => (typeof part === 'string' ? part : ((part as { text?: string }).text ?? '')))
    .join('')
}

async function fake(request: Request, env: Env): Promise<Response> {
  const path = new URL(request.url).pathname
  if (!path.endsWith('/v1/messages')) return new Response(null, { status: 204 })
  const raw = await request.text()
  if (env.KILL_LOG_URL) {
    const digest = [
      ...new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(raw))),
    ]
      .slice(0, 8)
      .map((byte) => byte.toString(16).padStart(2, '0'))
      .join('')
    await fetch(env.KILL_LOG_URL + '/model?digest=' + digest + '&bytes=' + raw.length)
  }
  if (env.MODEL_DELAY_FIXED_MS) {
    const delay = Number(env.MODEL_DELAY_FIXED_MS)
    if (delay > 0) await sleep(delay)
  } else if (env.MODEL_DELAY_MS) await sleep(Math.random() * Number(env.MODEL_DELAY_MS))
  const body = JSON.parse(raw) as {
    messages: { role: string; content: unknown }[]
    model: string
    tool_choice?: { type?: string }
    tools?: { name?: string }[]
  }
  const codeMode = body.tools?.some((tool) => tool.name === 'exec') ?? false
  model.requests++
  model.last_messages = body.messages.length
  model.last_request_bytes = raw.length
  const last = body.messages.findLast((message) => message.role !== 'system')!
  const result = Array.isArray(last.content)
    ? (last.content as { type: string; content?: unknown }[]).find(
        (block) => block.type === 'tool_result',
      )
    : undefined
  const answers = result !== undefined || body.tool_choice?.type === 'none'
  let k = -1
  for (let index = body.messages.length - 1; index >= 0 && k < 0; index--) {
    const message = body.messages[index]!
    if (message.role !== 'user') continue
    const found = /turn (\d+) u/.exec(text(message.content))
    if (found) k = Number(found[1])
  }
  const id = 'msg_' + model.requests
  const block: [unknown, unknown] = answers
    ? [
        { type: 'text', text: '' },
        { type: 'text_delta', text: ('answer ' + k + ' ').padEnd(500, 'a') },
      ]
    : [
        {
          type: 'tool_use',
          id: 'toolu_' + k + '_' + model.requests,
          name: codeMode ? 'exec' : 'Read',
          input: {},
        },
        {
          type: 'input_json_delta',
          partial_json: JSON.stringify(
            codeMode
              ? { code: "text(await tools.Read({ file_path: '/workspace/payload.txt' }))" }
              : { file_path: '/workspace/payload.txt' },
          ),
        },
      ]
  if (result) model.tool_result_bytes = utf8(text(result.content))
  return sse([
    [
      'message_start',
      {
        type: 'message_start',
        message: {
          id,
          type: 'message',
          role: 'assistant',
          model: body.model,
          content: [],
          stop_reason: null,
          stop_sequence: null,
          usage: { input_tokens: Math.ceil(raw.length / 4), output_tokens: 0 },
        },
      },
    ],
    ['content_block_start', { type: 'content_block_start', index: 0, content_block: block[0] }],
    ['content_block_delta', { type: 'content_block_delta', index: 0, delta: block[1] }],
    ['content_block_stop', { type: 'content_block_stop', index: 0 }],
    [
      'message_delta',
      {
        type: 'message_delta',
        delta: { stop_reason: answers ? 'end_turn' : 'tool_use', stop_sequence: null },
        usage: { output_tokens: 4 },
      },
    ],
    ['message_stop', { type: 'message_stop' }],
  ])
}

export const nanocode = App.create<Env>({
  authenticate: (request, env) =>
    request.headers.get('authorization') === 'Bearer ' + env.ACCESS_TOKEN ? 'bench' : null,
  egress: (env) => Forward.create({ fetch: (request) => fake(request, env) }),
  hands: 'always',
  subagents: false,
  tools: {
    call: async (call, env) => {
      const input = call.input as { file_path?: unknown } | null
      if (input?.file_path !== '/workspace/payload.txt') throw new Error('unexpected path')
      if (env.KILL_LOG_URL)
        await fetch(env.KILL_LOG_URL + '/tool?call=' + encodeURIComponent(call.context.call_id))
      if (env.MODEL_DELAY_MS) await sleep(Math.random() * Number(env.MODEL_DELAY_MS))
      return env.PAYLOAD
    },
    definitions: [
      {
        description: 'Reads a file and returns its contents.',
        name: 'Read',
        parameters: {
          properties: { file_path: { type: 'string' } },
          required: ['file_path'],
          type: 'object',
        },
      },
    ],
  },
  workspace: false,
})

const hosted = nanocode.AgentSession
instrumentPrototype(hosted.prototype as unknown as Record<string, unknown>)

export class AgentSession extends hosted {
  private readonly bench: DurableObjectState

  constructor(ctx: DurableObjectState, env: Env) {
    instrument(ctx)
    enterActive()
    try {
      super(ctx, env)
    } finally {
      leaveActive()
    }
    this.bench = ctx
  }

  override async alarm(): Promise<void> {
    stats.do_alarm_runs++
    enterActive()
    try {
      return await super.alarm()
    } finally {
      leaveActive()
    }
  }

  override async fetch(request: Request): Promise<Response> {
    if (request.headers.has('x-bench-evict')) {
      this.bench.abort('bench reopen')
      return new Response(null, { status: 204 })
    }
    if (request.headers.has('x-bench-stats'))
      return Response.json({
        database_bytes: this.bench.storage.sql.databaseSize,
        stats: take(request.headers.get('x-bench-stats') === 'detail'),
      })
    stats.do_fetch_calls++
    enterActive()
    try {
      return await super.fetch(request)
    } finally {
      leaveActive()
    }
  }
}

export default {
  fetch: (request: Request, env: Env, ctx: ExecutionContext) => {
    if (new URL(request.url).pathname === '/health') return Response.json({ ok: true })
    if (request.headers.has('x-bench-evict'))
      return nanocode
        .evictSession({ account: 'bench', name: 'bench' })
        .then(() =>
          nanocode.fetch(request, env, ctx).then(
            (response) => response.body?.cancel(),
            () => undefined,
          ),
        )
        .then(() => new Response(null, { status: 204 }))
    return (
      nanocode.fetch as (request: Request, env: Env, ctx?: ExecutionContext) => Promise<Response>
    )(request, env, ctx)
  },
} satisfies ExportedHandler<Env>
