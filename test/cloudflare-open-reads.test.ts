import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { AgentRuntime } from 'nanocode-ts'
import type * as Contracts from '../src/Contracts.ts'
import type * as Lease from '../src/cloudflare/internal/Lease.ts'
import * as RemoteSql from '../src/cloudflare/internal/RemoteSql.ts'
import * as SessionOptions from '../src/cloudflare/internal/SessionOptions.ts'
import { installDstHooks } from './dst/hooks.ts'
import { Rng, SimDurableObjectState, wrapDoActor } from './dst/sim.ts'

installDstHooks()
const App = await import('../src/cloudflare/internal/AppEntry.ts')

type Session = {
  begin(request: Lease.BeginRequest): Promise<Lease.Begun>
  sqlTransaction(request: Lease.transaction.Request): Promise<Lease.transaction.ReturnType>
}

const app = App.create({
  authenticate: async () => 'acct',
  egress: () => ({ fetch: async () => Response.json({}) }),
})

function object(state: SimDurableObjectState): Session {
  const Class = app.AgentSession as unknown as new (ctx: unknown, env: unknown) => object
  return wrapDoActor(new Class(state, {})) as unknown as Session
}

const gateRead: Contracts.Statement[] = [['SELECT max(id) FROM mws_gate']]
const valueRead = (key: string): Contracts.Statement[] => [['SELECT v FROM kv WHERE k = ?1', key]]

function direct(state: SimDurableObjectState, statements: Contracts.Statement[]) {
  return statements.map((statement) =>
    (
      state.sqlStorage.db
        .prepare(statement[0] as string)
        .all(...(statement.slice(1) as string[])) as Record<string, unknown>[]
    ).map((row) => Object.values(row)),
  )
}

function stored(state: SimDurableObjectState): string | undefined {
  try {
    return (
      state.sqlStorage.db.prepare('SELECT reads FROM open_reads').get() as
        | { reads: string }
        | undefined
    )?.reads
  } catch {
    return undefined
  }
}

async function open(session: Session | (() => Session), reuse?: number) {
  const current = typeof session === 'function' ? session : () => session
  const begun = await current().begin({
    scope: 'owner',
    ...(reuse === undefined ? {} : { reuse_epoch: reuse }),
  })
  assert.equal(begun.kind, 'leased')
  if (begun.kind !== 'leased') throw new Error('busy')
  const sent: Lease.transaction.Request[] = []
  const sql = RemoteSql.create(
    {
      sqlTransaction(request) {
        sent.push(request)
        return current().sqlTransaction(request)
      },
    },
    { epoch: begun.epoch, readAhead: begun.read_ahead, valueLimit: begun.value_limit },
  )
  return { begun, sent, sql }
}

async function seed(session: Session) {
  const first = await open(session)
  await first.sql.transaction(
    'log',
    'create',
    [
      ['CREATE TABLE IF NOT EXISTS mws_gate (id INTEGER PRIMARY KEY, body BLOB)'],
      ['CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v INTEGER)'],
      ["INSERT INTO mws_gate VALUES (1, x'01')"],
      ["INSERT INTO kv VALUES ('a', 1)"],
    ],
    'write',
  )
}

async function step(sql: RemoteSql.Host, key: string) {
  const gate = (await sql.transaction('log', 'live', gateRead, 'read'))[0]![0]![0] as number
  const value = (await sql.transaction('log', 'value', valueRead(key), 'read'))[0]?.[0]?.[0] as
    | number
    | undefined
  await sql.transaction(
    'log',
    'mws_gate',
    [
      ["INSERT INTO mws_gate VALUES (?1, x'02')", gate + 1],
      ['INSERT INTO kv VALUES (?1, 1) ON CONFLICT(k) DO UPDATE SET v = v + 1', key],
    ],
    'write',
  )
  return { gate, value }
}

test("a second writer that takes the lease and writes is never shown the first writer's rows", async () => {
  const state = new SimDurableObjectState('fence')
  const session = object(state)
  await seed(session)
  await step((await open(session)).sql, 'a')
  assert.ok(stored(state))
  const a = await open(session)
  const aGate = await a.sql.transaction('log', 'live', gateRead, 'read')
  assert.equal(a.sent.length, 0)
  const b = await open(session)
  assert.deepEqual(b.begun.kind === 'leased' && b.begun.read_ahead?.map((read) => read.rows), [
    direct(state, gateRead),
    direct(state, valueRead('a')),
  ])
  const bStep = await step(b.sql, 'a')
  assert.equal(b.sent.length, 1)
  const listAfterB = stored(state)
  await assert.rejects(a.sql.transaction('log', 'other', [['SELECT 7']], 'read'))
  await assert.rejects(
    a.sql.transaction(
      'log',
      'mws_gate',
      [["INSERT INTO mws_gate VALUES (?1, x'03')", (aGate[0]![0]![0] as number) + 1]],
      'write',
    ),
  )
  assert.equal(stored(state), listAfterB)
  assert.deepEqual(direct(state, gateRead), [[[bStep.gate + 1]]])
  assert.deepEqual(direct(state, valueRead('a')), [[[3]]])
  const c = await open(session)
  assert.deepEqual(c.begun.kind === 'leased' && c.begun.read_ahead?.map((read) => read.rows), [
    [[[bStep.gate + 1]]],
    [[[3]]],
  ])
  const cStep = await step(c.sql, 'a')
  assert.deepEqual(cStep, { gate: bStep.gate + 1, value: 3 })
  assert.equal(c.sent.length, 1)
})

test('a session object that restarts after the write that stored the open reads loses and replays nothing', async () => {
  const state = new SimDurableObjectState('crash')
  let session = object(state)
  await seed(session)
  const w = await open(() => session)
  await step(w.sql, 'a')
  assert.equal(w.sent.at(-1)!.open_reads?.length, 2)
  const list = stored(state)
  assert.ok(list)
  session = object(state)
  assert.equal(stored(state), list)
  const r = await open(session)
  assert.deepEqual(r.begun.kind === 'leased' && r.begun.read_ahead?.map((read) => read.rows), [
    [[[2]]],
    [[[2]]],
  ])
  assert.deepEqual(await step(r.sql, 'a'), { gate: 2, value: 2 })
  assert.equal(r.sent.length, 1)
  assert.equal(r.sent[0]!.open_reads, undefined)
  assert.deepEqual(
    direct(state, [['SELECT id FROM mws_gate ORDER BY id'], ["SELECT v FROM kv WHERE k = 'a'"]]),
    [[[1], [2], [3]], [[3]]],
  )
})

test('an open read list outlives lease changes and is replaced only by the writer that opened', async () => {
  const state = new SimDurableObjectState('epoch')
  const session = object(state)
  await seed(session)
  await step((await open(session)).sql, 'a')
  const first = stored(state)
  const hit = await open(session)
  await step(hit.sql, 'a')
  assert.equal(hit.sent.length, 1)
  assert.equal(hit.sent[0]!.open_reads, undefined)
  assert.equal(stored(state), first)
  const changed = await open(session)
  assert.deepEqual(await step(changed.sql, 'b'), { gate: 3, value: undefined })
  assert.equal(changed.sent.length, 2)
  assert.equal(changed.sent[1]!.open_reads?.length, 2)
  const second = stored(state)
  assert.notEqual(second, first)
  assert.ok(second?.includes('"b"'))
  const reused = await open(session, changed.begun.epoch)
  assert.equal(reused.begun.kind === 'leased' && reused.begun.read_ahead, undefined)
  await step(reused.sql, 'b')
  assert.equal(stored(state), second)
  const next = await open(session)
  assert.deepEqual(
    next.begun.kind === 'leased' && next.begun.read_ahead?.map((read) => read.rows),
    [[[[5]]], [[[2]]]],
  )
})

test('open reads answered from the read ahead match the store under random writers, restarts and fencing', async () => {
  let checked = 0
  const seen = { answered: 0, fenced: 0, learned: 0, restarts: 0 }
  for (let s = 1; s <= 300; s++) {
    const rng = new Rng(s)
    const state = new SimDurableObjectState('random-' + s)
    let session = object(state)
    await seed(session)
    const oracle = new Map<string, number>([['a', 1]])
    let gates = 1
    const writers: { open: Awaited<ReturnType<typeof open>>; live: boolean }[] = []
    for (let op = 0; op < 40; op++) {
      const roll = rng.int(0, 9)
      if (roll <= 3 || writers.length === 0) {
        for (const writer of writers) writer.live = false
        const o = await open(() => session)
        writers.push({ open: o, live: true })
        if (o.begun.kind === 'leased' && o.begun.read_ahead)
          for (const read of o.begun.read_ahead)
            assert.deepEqual(read.rows, direct(state, read.statements))
      } else if (roll <= 7) {
        const writer = rng.bool(0.7) ? writers.at(-1)! : writers[rng.int(0, writers.length - 1)]!
        const key = rng.pick(['a', 'b', 'c'])
        const before = stored(state)
        const sent = writer.open.sent.length
        try {
          const got = await step(writer.open.sql, key)
          seen.answered += 2 - (writer.open.sent.length - sent - 1)
          if (writer.open.sent.at(-1)!.open_reads) seen.learned++
          assert.ok(
            writer.live,
            'a fenced writer committed: seed ' +
              s +
              ' op ' +
              op +
              ' epoch ' +
              (writer.open.begun.kind === 'leased' ? writer.open.begun.epoch : -1) +
              ' latest ' +
              JSON.stringify(
                writers.map((w) => [w.open.begun.kind === 'leased' && w.open.begun.epoch, w.live]),
              ),
          )
          assert.equal(got.gate, gates)
          assert.equal(got.value, oracle.get(key))
          gates++
          oracle.set(key, (oracle.get(key) ?? 0) + 1)
        } catch (error) {
          if (error instanceof assert.AssertionError) throw error
          assert.ok(!writer.live, 'a live writer failed: ' + String(error))
          seen.fenced++
          assert.equal(stored(state), before)
        }
      } else {
        session = object(state)
        seen.restarts++
      }
      assert.deepEqual(direct(state, gateRead), [[[gates]]])
      for (const [key, value] of oracle)
        assert.deepEqual(direct(state, valueRead(key)), [[[value]]])
      checked++
    }
  }
  assert.equal(checked, 300 * 40)
  for (const count of Object.values(seen)) assert.ok(count > 0)
  if (process.env.OPEN_READS_COUNTS) console.log(JSON.stringify(seen))
})

function reply(step: number): Response {
  const events = [
    [
      'message_start',
      {
        type: 'message_start',
        message: {
          id: 'm' + step,
          type: 'message',
          role: 'assistant',
          model: 'claude-haiku-5-5',
          content: [],
          stop_reason: null,
          stop_sequence: null,
          usage: { input_tokens: 8, output_tokens: 0 },
        },
      },
    ],
    [
      'content_block_start',
      { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
    ],
    [
      'content_block_delta',
      { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'ok' } },
    ],
    ['content_block_stop', { type: 'content_block_stop', index: 0 }],
    [
      'message_delta',
      {
        type: 'message_delta',
        delta: { stop_reason: 'end_turn', stop_sequence: null },
        usage: { output_tokens: 1 },
      },
    ],
    ['message_stop', { type: 'message_stop' }],
  ] as const
  const body = events
    .map(([name, data]) => 'event: ' + name + '\ndata: ' + JSON.stringify(data) + '\n\n')
    .join('')
  return new Response(new TextEncoder().encode(body), {
    headers: { 'content-type': 'text/event-stream' },
  })
}

test("an evicted session's open read list stays under one 4,096-byte billed row", async () => {
  const module = await WebAssembly.compile(
    readFileSync(new URL('../dist/nanocode_wasm.wasm', import.meta.url)),
  )
  const state = new SimDurableObjectState('size')
  const session = object(state)
  let step = 0
  let turn = 0
  let evicted: AgentRuntime.AgentRuntime | undefined
  const sizes: number[] = []
  try {
    for (let lease = 0; lease < 8; lease++) {
      const { sql } = await open(session)
      const runtime = await AgentRuntime.instantiate(module, sql, { published() {} })
      await runtime.open(
        {
          scope: 's',
          session_id: '01a22500-0000-7000-8000-000000000002',
          provider: 'claude',
          model: 'claude-haiku-5-5',
          endpoint: 'https://api.anthropic.com/v1/messages',
          subscription: false,
          code_mode: false,
          hands: false,
          tools: [],
        },
        { dispatch: async () => reply(step++) },
      )
      await evicted?.dispose().catch(() => undefined)
      evicted = runtime
      for (let i = 0; i < 50; i++) {
        const id = 't' + turn++
        await runtime.submit('s', { request_id: id, prompt: 'go', metadata: {} })
        for (;;) {
          const next = (await runtime.pending('s'))[0]
          if (!next) break
          await runtime.drive(next.report.request_id)
        }
        assert.equal((await runtime.turn('s', id))?.report.status, 'completed')
        await runtime.snapshot({ gates: SessionOptions.snapshotGates })
      }
      const list = stored(state)
      if (list !== undefined) sizes.push(Buffer.byteLength(list))
    }
  } finally {
    await evicted?.dispose().catch(() => undefined)
  }
  assert.ok(sizes.length >= 6, sizes.join(' '))
  assert.ok(Math.max(...sizes) < 4096, sizes.join(' '))
})
