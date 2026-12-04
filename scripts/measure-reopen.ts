import { copyFileSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { parseArgs } from 'node:util'

const root = join(import.meta.dirname, '..')
const { values } = parseArgs({
  options: {
    budget: { type: 'string' },
    dist: { type: 'string', default: join(root, 'dist') },
    output: { type: 'string' },
    workload: { type: 'string' },
  },
})
const config = JSON.parse(readFileSync(join(root, 'scripts', 'reopen.json'), 'utf8'))
const { budget } = config
const variant = values.workload === undefined ? {} : config.variants[values.workload]
if (variant === undefined)
  throw new Error('scripts/reopen.json names no workload ' + values.workload)
const workload = { ...config.workload, ...variant }
const output = values.output ?? join(root, 'output', 'reopen', values.workload ?? 'compacted')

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
const bytes = (target) => {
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
Object.defineProperty(crypto, 'getRandomValues', { configurable: true, value: bytes })
Object.defineProperty(crypto, 'randomUUID', {
  configurable: true,
  value: () => {
    const id = bytes(new Uint8Array(16))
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
    if (timers.length === 0) throw new Error('nothing pending and the reopen did not finish')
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
const mebibytes = (bytes) => (bytes / 2 ** 20).toFixed(1) + ' MiB'
const memoryBudget = values.budget === undefined ? Sql.valueLimitBytes : Number(values.budget)
if (!Number.isSafeInteger(memoryBudget) || memoryBudget <= 0)
  throw new Error('--budget must be a positive integer of bytes')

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

const valueBytes = (value) => {
  if (typeof value === 'string') return Buffer.byteLength(value)
  if (value instanceof Uint8Array || value instanceof ArrayBuffer) return value.byteLength
  if (typeof value === 'number' || typeof value === 'bigint') return 8
  return 0
}

const sum = (values) => values.reduce((total, value) => total + valueBytes(value), 0)

function storage(file) {
  const database = new DatabaseSync(file)
  const io = { readBytes: 0, readRows: 0, writeBytes: 0, writeStatements: 0 }

  const sql = {
    exec(query, ...bindings) {
      const statement = database.prepare(query)
      statement.setReadBigInts(false)
      const columns = statement.columns().map((column) => column.name)
      statement.setReturnArrays(true)
      const arrays = columns.length ? statement.all(...bindings) : []
      const rows = arrays.map((row) =>
        Object.fromEntries(columns.map((column, index) => [column, row[index]])),
      )
      const written = columns.length ? 0 : Number(statement.run(...bindings).changes)
      if (/\b(insert|update|replace|delete)\b/i.test(query)) {
        io.writeStatements++
        io.writeBytes += sum(bindings)
      } else {
        io.readRows += arrays.length
        for (const row of arrays) io.readBytes += sum(row)
      }
      return {
        one: () => rows[0],
        raw: () => arrays.values(),
        rowsRead: rows.length,
        rowsWritten: written,
        toArray: () => rows,
        [Symbol.iterator]: () => rows.values(),
      }
    },
  }

  return {
    close: () => database.close(),
    io,
    sql,
    transactionSync(fn) {
      database.exec('SAVEPOINT reopen')
      try {
        const result = fn()
        database.exec('RELEASE reopen')
        return result
      } catch (error) {
        database.exec('ROLLBACK TO reopen')
        database.exec('RELEASE reopen')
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
          live() {},
          log_retained_turns: workload.retainedTurns,
          memory_budget: memoryBudget,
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

rmSync(output, { force: true, recursive: true })
mkdirSync(output, { recursive: true })

const agent = session()
const snapshot = (turns) => join(output, turns + '.sqlite')
const writes = new Map()
await run(
  (async () => {
    const built = storage(join(output, 'built.sqlite'))
    const builder = await agent.open(built)
    let done = 0
    for (const turns of workload.turns) {
      const from = done
      const start = built.io.writeBytes
      let most = 0
      for (; done < turns; done++) {
        const before = built.io.writeBytes
        await agent.turn(builder, done)
        most = Math.max(most, built.io.writeBytes - before)
      }
      writes.set(turns, { bytes: built.io.writeBytes - start, from, most, turns: done - from })
      built.sql.exec("VACUUM INTO '" + snapshot(turns) + "'")
    }
    await builder.dispose()
    built.close()
  })(),
)

const measured = []
for (const turns of workload.turns) {
  const file = join(output, turns + '-reopened.sqlite')
  copyFileSync(snapshot(turns), file)
  const store = storage(file)
  await run(
    (async () => {
      await sleep(workload.idleMs)
      const runtime = await agent.open(store)
      const bytes = runtime.memoryBytes
      const opened = { ...store.io }
      await agent.turn(runtime, turns)
      const turned = { ...store.io }
      measured.push({ after: runtime.memoryBytes, bytes, opened, turned, turns })
      await runtime.dispose()
    })(),
  )
  store.close()
}

const limit = budget.isolateBytes * budget.reopenShare
const reported = ['reopen', 'reopen growth', 'turn', 'turn growth'].filter(
  (gate) => !workload.gates.includes(gate),
)
const failures = []
console.log(
  (values.workload ?? 'compacted') +
    ' workload, memory budget: ' +
    memoryBudget +
    ' bytes (' +
    mebibytes(memoryBudget) +
    ')' +
    (reported.length === 0 ? '' : ', reported but not gated: ' + reported.join(', ')),
)
for (const entry of measured) {
  console.log(
    'reopen after ' +
      entry.turns +
      ' turns: ' +
      entry.bytes +
      ' bytes (' +
      mebibytes(entry.bytes) +
      '), ' +
      mebibytes(entry.after) +
      ' after the next turn',
  )
}

for (const entry of measured) {
  const written = writes.get(entry.turns)
  console.log(
    'storage at ' +
      entry.turns +
      ' turns: turns ' +
      (written.from + 1) +
      '-' +
      entry.turns +
      ' wrote ' +
      Math.round(written.bytes / written.turns) +
      ' bytes a turn (largest turn ' +
      written.most +
      '); the reopen read ' +
      entry.opened.readBytes +
      ' bytes in ' +
      entry.opened.readRows +
      ' rows; the next turn read ' +
      (entry.turned.readBytes - entry.opened.readBytes) +
      ' bytes in ' +
      (entry.turned.readRows - entry.opened.readRows) +
      ' rows and wrote ' +
      (entry.turned.writeBytes - entry.opened.writeBytes) +
      ' bytes in ' +
      (entry.turned.writeStatements - entry.opened.writeStatements) +
      ' statements',
  )
}

const early = measured.slice(0, Math.floor(measured.length / 2))
const late = measured.slice(early.length)
const highest = (entries, field) =>
  entries.reduce((most, entry) => (entry[field] > most[field] ? entry : most))
const marks = (entries) => entries[0].turns + '-' + entries.at(-1).turns
const written = [...writes.values()]
const totalBytes = written.reduce((total, entry) => total + entry.bytes, 0)
const totalTurns = written.reduce((total, entry) => total + entry.turns, 0)
console.log(
  'storage over turns 1-' +
    measured.at(-1).turns +
    ': wrote ' +
    Math.round(totalBytes / totalTurns) +
    ' bytes a turn',
)

for (const [name, field, what] of [
  ['reopen', 'bytes', 'reopen memory'],
  ['turn', 'after', 'the first turn after a reopen'],
]) {
  const most = highest(measured, field)
  const mean = measured.reduce((total, entry) => total + entry[field], 0) / measured.length
  console.log(
    name +
      ' over ' +
      measured.length +
      ' marks: max ' +
      mebibytes(most[field]) +
      ' (after ' +
      most.turns +
      ' turns), mean ' +
      mebibytes(mean) +
      ', limit ' +
      mebibytes(limit),
  )
  if (most[field] > limit && workload.gates.includes(name))
    failures.push(
      what +
        ' after ' +
        most.turns +
        ' turns holds ' +
        mebibytes(most[field]) +
        ' of ' +
        mebibytes(limit),
    )

  const growth = highest(late, field)[field] / highest(early, field)[field]
  console.log(
    name +
      ' growth, max over marks ' +
      marks(late) +
      ' over max over marks ' +
      marks(early) +
      ': ' +
      growth.toFixed(2) +
      'x of ' +
      budget.growth +
      'x',
  )
  if (growth > budget.growth && workload.gates.includes(name + ' growth'))
    failures.push(
      what +
        ' grows ' +
        growth.toFixed(2) +
        'x from marks ' +
        marks(early) +
        ' to marks ' +
        marks(late) +
        ', more than ' +
        budget.growth +
        'x',
    )
}

writeFileSync(
  join(output, 'measured.json'),
  JSON.stringify({ measured, writes: Object.fromEntries(writes) }, null, 2) + '\n',
)

if (failures.length > 0) {
  console.error(failures.join('\n') + '\nfind what a reopened session holds before releasing')
  process.exit(1)
}
