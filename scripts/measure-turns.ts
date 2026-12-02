import { copyFileSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { parseArgs } from 'node:util'

const root = join(import.meta.dirname, '..')
const { values } = parseArgs({
  options: {
    budget: { type: 'string' },
    chain: { type: 'string' },
    dist: { type: 'string', default: join(root, 'dist') },
    layout: { type: 'string', default: 'log' },
    output: { type: 'string' },
    turns: { type: 'string' },
    workload: { type: 'string' },
  },
})
const config = JSON.parse(readFileSync(join(root, 'scripts', 'turns.json'), 'utf8'))
const variant = values.workload === undefined ? {} : config.variants[values.workload]
if (variant === undefined)
  throw new Error('scripts/turns.json names no workload ' + values.workload)
const workload = { ...config.workload, ...variant }
const points = values.turns === undefined ? workload.turns : values.turns.split(',').map(Number)
const name = values.workload ?? 'compacted'
if (values.layout !== 'log' && values.layout !== 'gates')
  throw new Error('--layout is log or gates, not ' + values.layout)
const output = values.output ?? join(root, 'output', 'turns', values.layout, name)

const { settleRounds, seed } = config.world

const draws = (from) => {
  let state = BigInt.asUintN(64, BigInt(from) * 0x9e3779b97f4a7c15n + 0x632be59bd9b4e019n)
  const next = () => {
    state = BigInt.asUintN(64, state + 0x9e3779b97f4a7c15n)
    let z = state
    z = BigInt.asUintN(64, (z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n)
    z = BigInt.asUintN(64, (z ^ (z >> 27n)) * 0x94d049bb133111ebn)
    return z ^ (z >> 31n)
  }
  return { float: () => Number(next() >> 11n) / 2 ** 53, next }
}

const random = draws(seed)
for (let skipped = 0; skipped < config.world.skipped; skipped++) random.next()
const fill = (target) => {
  const view = new Uint8Array(target.buffer, target.byteOffset, target.byteLength)
  for (let index = 0; index < view.length; index++) view[index] = Number(random.next() & 0xffn)
  return target
}

const epoch = Date.parse(workload.epoch)
const clock = { now: epoch }
const timers = []
let sequence = 0
const RealDate = Date
const settle = globalThis.setImmediate
globalThis.Date = class extends RealDate {
  constructor(...args) {
    super(...(args.length ? args : [clock.now]))
  }

  static now() {
    return clock.now
  }
}
performance.now = () => clock.now - epoch
globalThis.setTimeout = (fn, delay, ...args) => {
  const timer = { args, at: clock.now + Math.max(0, Number(delay) || 0), fn, id: ++sequence }
  timers.push(timer)
  return timer
}
globalThis.clearTimeout = (timer) => {
  const index = timers.indexOf(timer)
  if (index >= 0) timers.splice(index, 1)
}
Object.defineProperty(crypto, 'getRandomValues', { configurable: true, value: fill })
Object.defineProperty(crypto, 'randomUUID', {
  configurable: true,
  value: () => {
    const id = fill(new Uint8Array(16))
    id[6] = (id[6] & 0x0f) | 0x40
    id[8] = (id[8] & 0x3f) | 0x80
    const hex = Buffer.from(id).toString('hex')
    return [
      hex.slice(0, 8),
      hex.slice(8, 12),
      hex.slice(12, 16),
      hex.slice(16, 20),
      hex.slice(20),
    ].join('-')
  },
})
Math.random = draws(seed ^ config.world.mathSeed).float

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

async function run(promise) {
  const outcome = { done: false }
  promise.then(
    (value) => Object.assign(outcome, { done: true, value }),
    (error) => Object.assign(outcome, { done: true, error }),
  )
  for (;;) {
    for (let round = 0; round < settleRounds && !outcome.done; round++)
      await new Promise((resolve) => settle(resolve))
    if (outcome.done) break
    if (timers.length === 0) throw new Error('nothing pending and the run did not finish')
    timers.sort((left, right) => left.at - right.at || left.id - right.id)
    const next = timers.shift()
    clock.now = Math.max(clock.now, next.at)
    next.fn(...next.args)
  }
  if ('error' in outcome) throw outcome.error
  return outcome.value
}

const load = (path) => import(pathToFileURL(join(values.dist, path)).href)
const [AgentRuntime, Blobs, Checkpoints, Sql] = await Promise.all(
  [
    'AgentRuntime.js',
    'cloudflare/internal/Blobs.js',
    'cloudflare/internal/Checkpoints.js',
    'cloudflare/Sql.js',
  ].map(load),
)
const compiled = await WebAssembly.compile(readFileSync(join(values.dist, 'nanocode_wasm.wasm')))
const encoder = new TextEncoder()
const literal = 'L'.repeat(workload.literalChars)

const program = (turn) =>
  "const big = '" +
  literal +
  "'; for (let j = 0; j < " +
  workload.lookups +
  "; j++) await tools.lookup({ key: 'k' + j }); store('s" +
  (turn % workload.keys) +
  "', 'x'.repeat(" +
  workload.storeChars +
  ') + ' +
  turn +
  "); text('r'.repeat(" +
  workload.textChars +
  ') + big.length)'

const stream = (events) =>
  new Response(
    encoder.encode(
      events
        .map(([event, data]) => 'event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n')
        .join(''),
    ),
    { headers: { 'content-type': 'text/event-stream' } },
  )

function answer(step, code, inputTokens) {
  const block =
    code === null
      ? [
          { type: 'text', text: '' },
          { type: 'text_delta', text: 'done ' + step },
        ]
      : [
          { type: 'tool_use', id: 'toolu_' + step, name: 'exec', input: {} },
          { type: 'input_json_delta', partial_json: JSON.stringify({ code }) },
        ]

  return stream([
    [
      'message_start',
      {
        type: 'message_start',
        message: {
          id: 'msg_' + step,
          type: 'message',
          role: 'assistant',
          model: workload.model,
          content: [],
          stop_reason: null,
          stop_sequence: null,
          usage: { input_tokens: inputTokens, output_tokens: 0 },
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
        delta: { stop_reason: code === null ? 'end_turn' : 'tool_use', stop_sequence: null },
        usage: { output_tokens: workload.outputTokens },
      },
    ],
    ['message_stop', { type: 'message_stop' }],
  ])
}

const counters = () => ({
  statements: 0,
  rows_read: 0,
  bytes_read: 0,
  rows_written: 0,
  bytes_written: 0,
  snapshot_bytes: 0,
  storage_ms: 0,
  tables: {},
  queries: {},
})

const valueBytes = (value) =>
  typeof value === 'string'
    ? Buffer.byteLength(value)
    : value instanceof Uint8Array || value instanceof ArrayBuffer
      ? value.byteLength
      : value === null
        ? 0
        : 8

const written = (query) =>
  /^\s*(?:WITH\b[\s\S]*?\)\s*)?(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE|DELETE\s+FROM|REPLACE\s+INTO)\s+(\w+)/i.exec(
    query,
  )?.[1]

function storage(file, meter) {
  const database = new DatabaseSync(file)
  const changes = database.prepare('SELECT total_changes()')
  changes.setReturnArrays(true)
  const total = () => Number(changes.all()[0][0])

  const sql = {
    exec(query, ...bindings) {
      const started = process.hrtime.bigint()
      const statement = database.prepare(query)
      statement.setReadBigInts(false)
      const columns = statement.columns().map((column) => column.name)
      statement.setReturnArrays(true)
      const before = total()
      const bound = bindings.map((value) =>
        value instanceof ArrayBuffer ? new Uint8Array(value) : value,
      )
      const arrays = columns.length ? statement.all(...bound) : []
      if (!columns.length) statement.run(...bound)
      const rowsWritten = total() - before
      const rows = arrays.map((row) =>
        Object.fromEntries(columns.map((column, index) => [column, row[index]])),
      )
      const now = meter.now
      now.storage_ms += Number(process.hrtime.bigint() - started) / 1e6
      now.statements++
      const table = written(query)
      const shape = (now.queries[query.slice(0, 120)] ??= { statements: 0, rows: 0, bytes: 0 })
      shape.statements++
      shape.rows += arrays.length
      for (const row of arrays) for (const value of row) shape.bytes += valueBytes(value)
      if (table === undefined) {
        now.rows_read += arrays.length
        for (const row of arrays) for (const value of row) now.bytes_read += valueBytes(value)
      } else {
        const bytes = bindings.reduce((sum, value) => sum + valueBytes(value), 0)
        now.rows_written += rowsWritten
        now.bytes_written += bytes
        const into = (now.tables[table] ??= { rows: 0, bytes: 0, statements: 0 })
        into.rows += rowsWritten
        into.bytes += bytes
        into.statements++
        if (table === 'nanocode_log')
          for (const value of bindings)
            if (typeof value === 'string' && value.startsWith('s'))
              now.snapshot_bytes += valueBytes(value)
      }
      return {
        one: () => rows[0],
        raw: () => arrays.values(),
        rowsRead: arrays.length,
        rowsWritten,
        toArray: () => rows,
        [Symbol.iterator]: () => rows.values(),
      }
    },
  }

  return {
    close: () => database.close(),
    database,
    sql,
    transactionSync(fn) {
      database.exec('SAVEPOINT turns')
      try {
        const result = fn()
        database.exec('RELEASE turns')
        return result
      } catch (error) {
        database.exec('ROLLBACK TO turns')
        database.exec('RELEASE turns')
        throw error
      }
    },
  }
}

function session() {
  let pending = null
  let step = 0
  let turn = 0

  const options = {
    dispatch: async (request) => {
      if (!(request.body instanceof Uint8Array)) await new Response(request.body).arrayBuffer()
      const code = pending
      pending = null
      return answer(turn + '_' + step++, code, Math.ceil(request.length / workload.bytesPerToken))
    },
    tools: { call: async (_, input) => ({ key: input.key, value: workload.lookupValue }) },
  }

  return {
    async open(store) {
      const runtime = await AgentRuntime.instantiate(
        compiled,
        Checkpoints.create(store, { valueLimit: Sql.valueLimitBytes }),
        {
          blobs: Blobs.create(store, { partBytes: Sql.valueLimitBytes }),
          gate_log: values.layout === 'gates' ? true : undefined,
          live() {},
          log_chain_bytes_max: values.chain === undefined ? undefined : Number(values.chain),
          log_restarts: workload.logRestarts,
          log_retained_turns: workload.retainedTurns,
          memory_budget:
            values.budget === undefined
              ? Sql.valueLimitBytes
              : values.budget === 'none'
                ? undefined
                : Number(values.budget),
          published() {},
          wake() {},
        },
      )
      await runtime.open(
        {
          auto_compact_window_tokens: workload.compactWindowTokens,
          endpoint: workload.endpoint,
          model: workload.model,
          provider: workload.provider,
          scope: workload.scope,
          session_id: workload.sessionId,
          subscription: false,
          tools: [
            {
              description: 'Look up a key.',
              name: 'lookup',
              parameters: {
                properties: { key: { type: 'string' } },
                required: ['key'],
                type: 'object',
              },
            },
          ],
        },
        options,
      )
      return runtime
    },
    async turn(runtime, index) {
      pending = program(index)
      step = 0
      turn = index

      const id = 't' + index
      await runtime.submit(workload.scope, { metadata: {}, prompt: 'go', request_id: id })
      for (;;) {
        const next = (await runtime.pending(workload.scope))[0]
        if (!next) break
        const driven = await runtime.drive(next.report.request_id)
        if (driven.waiting) await sleep(workload.waitMs)
      }

      const report = (await runtime.turn(workload.scope, id))?.report
      if (report?.status !== 'completed')
        throw new Error('turn ' + index + ' ended ' + JSON.stringify(report))
    },
  }
}

function stored(database) {
  const tables = database
    .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
    .all()
    .map((row) => row.name)
  const sizes = {}
  for (const name of tables) {
    const statement = database.prepare('SELECT * FROM "' + name + '"')
    statement.setReadBigInts(true)
    statement.setReturnArrays(true)
    let rows = 0
    let bytes = 0
    for (const row of statement.iterate()) {
      rows++
      for (const value of row) bytes += valueBytes(value)
    }
    sizes[name] = { rows, bytes }
  }
  const log = tables.includes('nanocode_log')
    ? database
        .prepare(
          "SELECT scope, (SELECT length(CAST(body AS BLOB)) FROM nanocode_log s WHERE s.scope = l.scope AND substr(s.body, 1, 1) = 's' ORDER BY seq DESC LIMIT 1) AS head, (SELECT count(*) FROM nanocode_log t WHERE t.scope = l.scope AND t.seq > coalesce((SELECT max(seq) FROM nanocode_log s WHERE s.scope = l.scope AND substr(s.body, 1, 1) = 's'), -1)) AS tail, count(*) AS rows FROM nanocode_log l GROUP BY scope",
        )
        .all()
    : []
  return { log, sizes }
}

const sum = (entries, key) => entries.reduce((total, entry) => total + entry[key], 0)

rmSync(output, { force: true, recursive: true })
mkdirSync(output, { recursive: true })

const agent = session()
const snapshot = (turns) => join(output, turns + '.sqlite')
const perTurn = []
const shapes = {}
const meter = { now: counters() }
await run(
  (async () => {
    const built = storage(join(output, 'built.sqlite'), meter)
    const builder = await agent.open(built)
    let done = 0
    for (const turns of points) {
      for (; done < turns; done++) {
        meter.now = counters()
        await agent.turn(builder, done)
        perTurn.push(meter.now)
      }
      shapes[turns] = stored(built.database)
      built.sql.exec("VACUUM INTO '" + snapshot(turns) + "'")
      console.error('built ' + turns + ' turns at ' + new RealDate().toISOString())
    }
    await builder.dispose()
    built.close()
  })(),
)

const lines = []
for (const turns of points) {
  const window = perTurn.slice(turns / 2, turns)
  const mean = (key) => sum(window, key) / window.length
  const file = join(output, turns + '-reopened.sqlite')
  copyFileSync(snapshot(turns), file)
  const reopened = { now: counters() }
  const store = storage(file, reopened)
  const cold = {}
  await run(
    (async () => {
      await sleep(workload.idleMs)
      const opening = process.hrtime.bigint()
      const runtime = await agent.open(store)
      cold.open_ms = Number(process.hrtime.bigint() - opening) / 1e6
      cold.open = reopened.now
      cold.open_heap = runtime.memoryBytes
      reopened.now = counters()
      const turning = process.hrtime.bigint()
      await agent.turn(runtime, turns)
      cold.first_ms = Number(process.hrtime.bigint() - turning) / 1e6
      cold.first = reopened.now
      cold.first_heap = runtime.memoryBytes
      await runtime.dispose()
    })(),
  )
  store.close()
  const shape = shapes[turns]
  const line = {
    backend: 'durable_objects',
    layout: values.layout,
    workload: name,
    turns,
    window: [turns / 2, turns],
    write_statements_per_turn: mean('statements'),
    rows_written_per_turn: mean('rows_written'),
    bytes_written_per_turn: mean('bytes_written'),
    snapshot_bytes_per_turn: mean('snapshot_bytes'),
    storage_ms_per_turn: mean('storage_ms'),
    rows_read_per_turn: mean('rows_read'),
    open_statements: cold.open.statements,
    open_rows_read: cold.open.rows_read,
    open_bytes_read: cold.open.bytes_read,
    open_heap_bytes: cold.open_heap,
    open_ms: cold.open_ms,
    open_storage_ms: cold.open.storage_ms,
    first_statements: cold.first.statements,
    first_rows_read: cold.first.rows_read,
    first_bytes_read: cold.first.bytes_read,
    first_bytes_written: cold.first.bytes_written,
    first_heap_bytes: cold.first_heap,
    first_ms: cold.first_ms,
    first_storage_ms: cold.first.storage_ms,
    disk_bytes: statSync(snapshot(turns)).size,
    first_reads: Object.entries(cold.first.queries)
      .filter((entry) => entry[1].rows > 0)
      .sort((left, right) => right[1].bytes - left[1].bytes)
      .slice(0, workload.readsShown),
    head_bytes: Math.max(0, ...shape.log.map((entry) => entry.head ?? 0)),
    tail_rows: Math.max(0, ...shape.log.map((entry) => entry.tail)),
    stored: shape.sizes,
    log_scopes: shape.log,
    written_tables: window.reduce((tables, entry) => {
      for (const [name, into] of Object.entries(entry.tables)) {
        const total = (tables[name] ??= { rows: 0, bytes: 0, statements: 0 })
        total.rows += into.rows / window.length
        total.bytes += into.bytes / window.length
        total.statements += into.statements / window.length
      }
      return tables
    }, {}),
  }
  console.log(JSON.stringify(line))
  lines.push(line)
}
writeFileSync(
  join(output, 'turns.jsonl'),
  lines.map((line) => JSON.stringify(line)).join('\n') + '\n',
)

const first = lines[0]
const failures = []
const flat = Object.keys(config.metrics)
const reported = flat.filter((metric) => !workload.gates.includes(metric))
console.error(
  name +
    ' workload on the Durable Object host: ' +
    lines.map((line) => line.turns).join(' / ') +
    ' turns' +
    (reported.length === 0 ? '' : ', reported but not gated: ' + reported.join(', ')),
)
for (const metric of flat) {
  const shown = lines.map((line) => Math.round(line[metric])).join(' / ')
  const growth = Math.max(...lines.map((line) => line[metric])) / first[metric]
  console.error(
    metric +
      ' (' +
      config.metrics[metric] +
      '): ' +
      shown +
      ', ' +
      growth.toFixed(2) +
      'x of ' +
      config.budget.growth +
      'x',
  )
  if (growth > config.budget.growth && workload.gates.includes(metric))
    failures.push(
      metric +
        ' grows ' +
        growth.toFixed(2) +
        'x from ' +
        first.turns +
        ' to ' +
        lines.at(-1).turns +
        ' turns, more than ' +
        config.budget.growth +
        'x',
    )
}
for (const line of lines) {
  console.error(
    'cold claim after ' +
      line.turns +
      ' turns replays ' +
      line.tail_rows +
      ' rows of ' +
      config.budget.tailRows,
  )
  if (line.tail_rows > config.budget.tailRows && workload.gates.includes('tail_rows'))
    failures.push(
      'a cold claim after ' +
        line.turns +
        ' turns replays ' +
        line.tail_rows +
        ' rows, more than ' +
        config.budget.tailRows,
    )
}
if (failures.length > 0) {
  console.error(failures.join('\n') + '\nfind which cost grows with the history before releasing')
  process.exit(1)
}
