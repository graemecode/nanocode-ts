import { DurableObject } from 'cloudflare:workers'
import wasm from 'nanocode-ts/nanocode_wasm_gates.wasm'
import * as AgentRuntime from '../src/AgentRuntime.ts'
import type * as Contracts from '../src/Contracts.ts'
import * as Sql from '../src/cloudflare/Sql.ts'
import * as Lease from '../src/cloudflare/internal/Lease.ts'
import * as Metadata from '../src/cloudflare/internal/Metadata.ts'
import * as RemoteSql from '../src/cloudflare/internal/RemoteSql.ts'

// A Durable Object that drives a Claude session on its own SQLite storage: turns, a manual
// compact, and later turns, answering with the model request bodies each phase sent.

const encoder = new TextEncoder()
const span = 2 ** 32
const retiredGateBytes = 4096
const decoder = new TextDecoder()

function events(id: number, text: string): [string, unknown][] {
  const start = (input_tokens: number): [string, unknown] => [
    'message_start',
    {
      type: 'message_start',
      message: {
        id: 'msg_' + id,
        type: 'message',
        role: 'assistant',
        model: 'claude-sonnet-4-6',
        content: [],
        stop_reason: null,
        usage: { input_tokens, output_tokens: 0 },
      },
    },
  ]
  const end = (stop_reason: string, output_tokens: number): [string, unknown][] => [
    ['content_block_stop', { type: 'content_block_stop', index: 0 }],
    ['message_delta', { type: 'message_delta', delta: { stop_reason }, usage: { output_tokens } }],
    ['message_stop', { type: 'message_stop' }],
  ]
  if (text.includes('"compaction":{"type":"summarize"}'))
    return [
      start(150),
      [
        'content_block_start',
        {
          type: 'content_block_start',
          index: 0,
          content_block: { type: 'compaction', content: 'compact-summary', signature: 'sig' },
        },
      ],
      ...end('compaction', 1),
    ]
  if (text.lastIndexOf('"type":"tool_result"') < text.lastIndexOf('"text":"prompt-'))
    return [
      start(100),
      [
        'content_block_start',
        {
          type: 'content_block_start',
          index: 0,
          content_block: { type: 'tool_use', id: 'toolu_c_' + id, name: 'read', input: {} },
        },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'input_json_delta', partial_json: '{"path":"a.txt"}' },
        },
      ],
      ...end('tool_use', 5),
    ]
  return [
    start(120),
    [
      'content_block_start',
      { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
    ],
    [
      'content_block_delta',
      { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Done ' + id } },
    ],
    ...end('end_turn', 4),
  ]
}

const config = {
  auto_compact_window_tokens: 200000,
  claude_orchestration: 'direct',
  code_mode: false,
  endpoint: 'https://api.anthropic.com/v1/messages',
  model: 'claude-sonnet-4-6',
  provider: 'claude',
  scope: 's',
  session_id: '5e55104e-0800-4320-8000-00000000c0de',
  subscription: false,
  tools: [
    {
      description: 'Read a file',
      effect: 'none',
      name: 'read',
      parameters: { properties: { path: { type: 'string' } }, type: 'object' },
    },
  ],
} satisfies Contracts.AgentConfiguration

type Step =
  | { compact: true }
  | { request_id: string; prompt: string; quiet?: true }
  | { read: string[] }
  | { repost: { request_id: string; prompt: string } }

export class CompactSession extends DurableObject {
  async run(steps: Step[]): Promise<{
    compacted: unknown[]
    bodies: string[][]
    reads: string[][]
    reposts: string[]
    compactions: { deleted: number[]; retirable: number[] }[]
    gates: number
    written: number
  }> {
    const bodies: string[][] = []
    const compacted: unknown[] = []
    const reads: string[][] = []
    const reposts: string[] = []
    const compactions: { deleted: number[]; retirable: number[] }[] = []
    const stored = () => {
      const sql = this.ctx.storage.sql
      const gates = new Map<number, { bytes: number; pieces: number; spilled: number }>()
      for (const row of sql.exec(
        'SELECT id, length(body) + coalesce(length(chunks), 0) AS bytes FROM mws_gate ORDER BY id',
      ))
        gates.set(Number(row.id), { bytes: Number(row.bytes), pieces: 0, spilled: 0 })
      const spill = sql.exec(
        "SELECT count(*) AS n FROM sqlite_master WHERE type = 'table' AND name = 'mws_spill'",
      )
      if (Number(spill.one().n) > 0)
        for (const row of sql.exec(
          'SELECT gate, count(*) AS pieces, sum(length(body)) AS spilled FROM mws_spill GROUP BY gate',
        )) {
          const gate = gates.get(Number(row.gate))
          if (gate)
            Object.assign(gate, { pieces: Number(row.pieces), spilled: Number(row.spilled) })
        }
      // The root a compaction moves to is carried on the newest gate row (nanocode 0bab9e884);
      // mws_root.root is only the fallback for a store whose gates have no root column.
      const carried =
        Number(
          sql
            .exec("SELECT count(*) AS n FROM pragma_table_info('mws_gate') WHERE name = 'root'")
            .one().n,
        ) > 0
      const head = sql
        .exec(
          carried
            ? 'SELECT m.slot AS slot, coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * ? AND t.id < (m.slot + 1) * ? ORDER BY t.id DESC LIMIT 1), m.root) AS root FROM mws_root m'
            : 'SELECT slot, root FROM mws_root',
          ...(carried ? [span, span] : []),
        )
        .one()
      return { base: Number(head.slot) * span, gates, root: Number(head.root) }
    }
    let quiet = false
    let call = 0
    const runtime = await AgentRuntime.instantiate(wasm, Sql.create(this.ctx.storage), {
      live() {},
      log_restarts: 4,
      log_retained_turns: 8,
      memory_budget: Sql.valueLimitBytes,
      published() {},
      resume: true,
      wake() {},
    })
    await runtime.open(config, {
      async dispatch(request: { body: Uint8Array | ReadableStream<Uint8Array> }) {
        const bytes =
          request.body instanceof Uint8Array
            ? request.body
            : new Uint8Array(await new Response(request.body).arrayBuffer())
        const text = decoder.decode(bytes)
        bodies.at(-1)?.push(quiet ? '' : text)
        const sse = events(call++, text)
          .map(([name, data]) => 'event: ' + name + '\ndata: ' + JSON.stringify(data) + '\n\n')
          .join('')
        return new Response(encoder.encode(sse), {
          headers: { 'content-type': 'text/event-stream' },
        })
      },
      tools: { call: async () => 'file-content' },
    })
    try {
      for (const step of steps) {
        bodies.push([])
        if ('compact' in step) {
          const before = stored()
          compacted.push(await runtime.compact())
          const after = stored()
          const retires = (gate: { bytes: number; pieces: number; spilled: number }) =>
            gate.pieces === 0
              ? gate.bytes >= retiredGateBytes
              : gate.bytes + gate.spilled >= retiredGateBytes * (gate.pieces + 1)
          compactions.push({
            deleted: [...before.gates.keys()]
              .filter((id) => !after.gates.has(id))
              .map((id) => id - after.base),
            retirable: [...before.gates]
              .filter(
                ([id, gate]) =>
                  id >= after.base + before.root && id < after.base + after.root && retires(gate),
              )
              .map(([id]) => id - after.base),
          })
          continue
        }
        if ('read' in step) {
          const statuses: string[] = []
          for (const id of step.read)
            statuses.push((await runtime.turn('s', id))?.report.status ?? 'missing')
          reads.push(statuses)
          continue
        }
        if ('repost' in step) {
          const again = await runtime.submit('s', { metadata: {}, ...step.repost })
          reposts.push(again.submitted)
          for (;;) {
            const next = (await runtime.pending('s'))[0]
            if (!next) break
            await runtime.drive(next.report.request_id)
          }
          continue
        }
        quiet = step.quiet === true
        const submitted = await runtime.submit('s', {
          metadata: {},
          prompt: step.prompt,
          request_id: step.request_id,
        })
        if (submitted.submitted !== 'accepted') throw new Error(JSON.stringify(submitted))
        for (;;) {
          const next = (await runtime.pending('s'))[0]
          if (!next) break
          await runtime.drive(next.report.request_id)
        }
        const view = await runtime.turn('s', step.request_id)
        if (view?.report.status !== 'completed') throw new Error(JSON.stringify(view))
      }
    } finally {
      await runtime.dispose()
    }
    const sql = this.ctx.storage.sql
    const gates = Number(sql.exec('SELECT count(*) AS n FROM mws_gate').one().n)
    const top = sql.exec('SELECT max(g.id) - m.slot * ? AS n FROM mws_gate g, mws_root m', span)
    const written = Number(top.one().n)
    return { bodies, compacted, compactions, gates, reads, reposts, written }
  }

  async look(request: { ahead: boolean; old?: boolean; read: string[]; tail?: number }): Promise<{
    missed: number
    reads: number
    rows_read: number
    statuses: string[]
  }> {
    if (request.old) {
      // A writer from before the gate root column (nanocode 0bab9e884) moved mws_root.root at
      // each compaction. Leave the store as that writer would have, then drop the column.
      this.ctx.storage.sql.exec(
        'UPDATE mws_root SET root = coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= mws_root.slot * ? AND t.id < (mws_root.slot + 1) * ? ORDER BY t.id DESC LIMIT 1), root)',
        span,
        span,
      )
      this.ctx.storage.sql.exec('ALTER TABLE mws_gate DROP COLUMN root')
    }
    this.ctx.storage.sql.exec(
      'CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID',
    )
    const metadata = Metadata.create(this.ctx.storage)
    const writeTail = async (from: number, to: number, close: boolean) => {
      let call = 1000000 + from * 100
      const direct = Sql.create(this.ctx.storage)
      const epoch = metadata.transaction(() => Lease.take(metadata))
      const remote = RemoteSql.create(
        {
          async sqlTransaction(request) {
            return Lease.transaction(direct, { ...request, metadata })
          },
        },
        { epoch, valueLimit: Sql.valueLimitBytes },
      )
      const writer = await AgentRuntime.instantiate(wasm, remote, {
        live() {},
        log_restarts: 4,
        log_retained_turns: 8,
        memory_budget: Sql.valueLimitBytes,
        published() {},
        resume: true,
        wake() {},
      })
      await writer.open(config, {
        async dispatch(request: { body: Uint8Array | ReadableStream<Uint8Array> }) {
          const bytes =
            request.body instanceof Uint8Array
              ? request.body
              : new Uint8Array(await new Response(request.body).arrayBuffer())
          const sse = events(call++, decoder.decode(bytes))
            .map(([name, data]) => 'event: ' + name + '\ndata: ' + JSON.stringify(data) + '\n\n')
            .join('')
          return new Response(encoder.encode(sse), {
            headers: { 'content-type': 'text/event-stream' },
          })
        },
        tools: { call: async () => 'file-content' },
      })
      for (let k = from; k <= to; k++) {
        const id = 'x-' + k
        const submitted = await writer.submit('s', {
          metadata: {},
          prompt: 'tail ' + k,
          request_id: id,
        })
        if (submitted.submitted !== 'accepted') throw new Error(JSON.stringify(submitted))
        for (;;) {
          const next = (await writer.pending('s'))[0]
          if (!next) break
          await writer.drive(next.report.request_id)
        }
      }
      if (close) await writer.dispose()
    }
    if (request.tail) {
      await writeTail(1, 2, true)
      await writeTail(3, 2 + request.tail, false)
    }
    const snapshot_seq = metadata.get(Lease.snapshotSeqKey(config.session_id))
    let rows_read = 0
    const host = Sql.create(this.ctx.storage, {
      observe: (observation) => (rows_read += observation.rows_read),
    })
    const tables = new Set(
      [...this.ctx.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'")].map(
        (row) => String(row.name),
      ),
    )
    const readAhead = request.ahead
      ? Lease.readAhead(host, { session_id: config.session_id, snapshot_seq, tables })
      : []
    let reads = 0
    const sql = RemoteSql.readOnly(
      {
        async sqlRead(read) {
          reads++
          return Lease.read(host, read)
        },
      },
      { readAhead, valueLimit: Sql.valueLimitBytes },
    )
    const asked = new Set<string>()
    const runtime = await AgentRuntime.instantiate(
      wasm,
      {
        ...sql,
        transaction(kind, operation, statements, access) {
          asked.add(kind + JSON.stringify(statements))
          return sql.transaction(kind, operation, statements, access)
        },
      },
      {
        live() {},
        log_retained_turns: 8,
        memory_budget: Sql.valueLimitBytes,
        published() {},
        resume: true,
        wake() {},
      },
    )
    const statuses: string[] = []
    try {
      await runtime.open(config, {
        async dispatch() {
          throw new Error('a read-only open sends no model request')
        },
        tools: { call: async () => 'file-content' },
      })
      for (const id of request.read)
        statuses.push((await runtime.turn('s', id))?.report.status ?? 'missing')
    } finally {
      await runtime.dispose().catch(() => undefined)
    }
    const once = readAhead.filter((read) => !read.shared)
    return {
      missed: once.filter((read) => !asked.has(read.kind + JSON.stringify(read.statements))).length,
      reads,
      rows_read,
      statuses,
    }
  }
}

export default {
  async fetch(request: Request, env: { COMPACT: DurableObjectNamespace<CompactSession> }) {
    const stub = env.COMPACT.get(env.COMPACT.idFromName('compact'))
    const body = await request.json()
    if (new URL(request.url).pathname === '/look')
      return Response.json(
        await stub.look(body as { ahead: boolean; read: string[]; tail?: number }),
      )
    return Response.json(await stub.run(body as Step[]))
  },
}
