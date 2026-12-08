import * as assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import type * as AppTypes from '../src/cloudflare/internal/AppEntry.ts'
import * as SessionOptions from '../src/cloudflare/internal/SessionOptions.ts'
import { installDstHooks } from './dst/hooks.ts'
import {
  SimDurableObjectState,
  createExecutionContext,
  runInWorkerActor,
  runtimeRegistry,
  wrapDoActor,
} from './dst/sim.ts'

installDstHooks()
const App = await import('../src/cloudflare/internal/AppEntry.ts')

function makeEnv(options: { provider?: 'claude' | 'codex' } = {}) {
  const provider = options.provider ?? 'claude'
  const app = App.create({
    authenticate: async () => 'acct-events',
    egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
    provider,
  })
  const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
  const env: Record<string, unknown> = {
    ANTHROPIC_API_KEY: 'test-key',
    OPENAI_API_KEY: 'test-openai',
    SESSION_SIGNING_SECRET: 'test-secret',
  }
  env.SELF = {
    fetch(input: RequestInfo | URL, init?: RequestInit) {
      const request = input instanceof Request ? input : new Request(input, init)
      return runInWorkerActor(() => app.fetch(request, env as unknown as AppTypes.Env))
    },
  }
  env.SESSIONS = {
    get(id: { name?: string; toString(): string }) {
      const raw = id.name ?? id.toString()
      const key = raw.startsWith('do:') ? raw.slice(3) : raw
      let entry = doMap.get(key)
      if (!entry) {
        const state = new SimDurableObjectState(key)
        const instance = wrapDoActor(
          new (app.AgentSession as unknown as new (
            ctx: SimDurableObjectState,
            env: AppTypes.Env,
          ) => object)(state, env as unknown as AppTypes.Env),
        )
        entry = { instance, state }
        doMap.set(key, entry)
      }
      return entry.instance
    },
    idFromName(name: string) {
      return { name, toString: () => 'do:' + name }
    },
    idFromString(raw: string) {
      const name = raw.startsWith('do:') ? raw.slice(3) : raw
      return { name, toString: () => 'do:' + name }
    },
  }
  return { app, doMap, env: env as unknown as AppTypes.Env }
}

describe('cloudflare /events max_bytes forwarding and bounds', () => {
  it('defaults, forwards, caps, and validates max_bytes on warm and cold /events reads', async () => {
    runtimeRegistry.reset()
    const { app, doMap, env } = makeEnv()
    const session = 'events-max-bytes-basic'
    const ctx = createExecutionContext(false)

    const turnRes = await app.fetch(
      new Request('https://test.local/sessions/' + session + '/turns', {
        body: JSON.stringify({ prompt: 'seed', request_id: 'req-seed' }),
        headers: { 'content-type': 'application/json' },
        method: 'POST',
      }),
      env,
      ctx as unknown as ExecutionContext,
    )
    assert.equal(turnRes.status, 202)
    await ctx.flush()

    const entry = [...doMap.values()][0]
    assert.ok(entry, 'expected DO state')
    for (let i = 0; i < 4; i++) {
      entry.state.storage.sql.exec(
        'INSERT INTO dst_events (scope, request_id, event) VALUES (?, ?, ?)',
        'owner',
        'req-seed',
        JSON.stringify({
          event: { payload: { text: 'x'.repeat(400) + '-' + i }, type: 'assistant.message' },
          source: 'agent',
        }),
      )
    }

    const calls: Array<{ after: number; limit: number; maxBytes: number | undefined }> = []
    runtimeRegistry.faults.onPage = ({ after, limit, options }) => {
      const maxBytes =
        typeof options === 'object' && options !== null ? options.max_bytes : undefined
      calls.push({ after, limit, maxBytes })
    }

    try {
      const defaultRes = await app.fetch(
        new Request('https://test.local/sessions/' + session + '/events?after=0&limit=50'),
        env,
      )
      assert.equal(defaultRes.status, 200)
      assert.equal(calls.at(-1)?.maxBytes, SessionOptions.eventPageDefaultBytes)

      const boundedRes = await app.fetch(
        new Request(
          'https://test.local/sessions/' + session + '/events?after=0&limit=50&max_bytes=512',
        ),
        env,
      )
      assert.equal(boundedRes.status, 200)
      assert.equal(calls.at(-1)?.maxBytes, 512)
      const boundedPage = (await boundedRes.json()) as {
        events: Array<{ seq: number }>
        has_more: boolean
        next_cursor: number
      }
      assert.equal(boundedPage.has_more, true)
      assert.ok(boundedPage.events.length >= 1 && boundedPage.events.length < 5)
      assert.ok(boundedPage.next_cursor > 0)

      const cappedRes = await app.fetch(
        new Request(
          'https://test.local/sessions/' + session + '/events?after=0&limit=50&max_bytes=536870912',
        ),
        env,
      )
      assert.equal(cappedRes.status, 200)
      assert.equal(calls.at(-1)?.maxBytes, SessionOptions.eventPageMaxBytes)

      await app.evictSession({ account: 'acct-events', name: session })
      const coldRes = await app.fetch(
        new Request(
          'https://test.local/sessions/' + session + '/events?after=0&limit=50&max_bytes=768',
        ),
        env,
      )
      assert.equal(coldRes.status, 200)
      assert.equal(calls.at(-1)?.maxBytes, 768)

      for (const bad of ['0', '-5', 'abc', '1.5', '']) {
        const badRes = await app.fetch(
          new Request(
            'https://test.local/sessions/' +
              session +
              '/events?after=0&limit=50&max_bytes=' +
              encodeURIComponent(bad),
          ),
          env,
        )
        assert.equal(badRes.status, 400, 'expected 400 for max_bytes=' + JSON.stringify(bad))
      }
    } finally {
      runtimeRegistry.faults.onPage = undefined
    }
  })

  it('bounds prior-page scans in countPriorModelCalls with max_bytes', async () => {
    runtimeRegistry.reset()
    const { app, doMap, env } = makeEnv({ provider: 'codex' })
    const session = 'events-max-bytes-codex'
    const ctx = createExecutionContext(false)

    const turnRes = await app.fetch(
      new Request('https://test.local/sessions/' + session + '/turns', {
        body: JSON.stringify({ prompt: 'seed', request_id: 'req-codex' }),
        headers: { 'content-type': 'application/json' },
        method: 'POST',
      }),
      env,
      ctx as unknown as ExecutionContext,
    )
    assert.equal(turnRes.status, 202)
    await ctx.flush()

    const entry = [...doMap.values()][0]
    assert.ok(entry, 'expected DO state')

    const captured = JSON.stringify({
      'req-codex': [
        { model: 'gpt-5', usage: { input_tokens: 10, output_tokens: 5 } },
        { model: 'gpt-5', usage: { input_tokens: 20, output_tokens: 7 } },
      ],
    })
    await (
      entry.instance as {
        saveMetadata(request: { entries: Record<string, string>; epoch: number }): Promise<unknown>
      }
    ).saveMetadata({
      entries: { 'codex_calls:owner': captured },
      epoch: 1,
    })

    const modelCall = (usage: { input_tokens: number; output_tokens: number }) =>
      JSON.stringify({
        event: {
          payload: {
            duration_ns: 0,
            timing: { replayed: false },
            usage,
          },
          type: 'model.call.completed',
        },
        source: 'agent',
      })

    entry.state.storage.sql.exec(
      'INSERT INTO dst_events (scope, request_id, event) VALUES (?, ?, ?)',
      'owner',
      'req-codex',
      modelCall({ input_tokens: 10, output_tokens: 5 }),
    )
    entry.state.storage.sql.exec(
      'INSERT INTO dst_events (scope, request_id, event) VALUES (?, ?, ?)',
      'owner',
      'req-codex',
      modelCall({ input_tokens: 0, output_tokens: 0 }),
    )

    const maxSeqRow = entry.state.storage.sql
      .exec<{ seq: number }>('SELECT MAX(seq) AS seq FROM dst_events')
      .toArray()[0]
    assert.ok(maxSeqRow && maxSeqRow.seq >= 2)
    const afterSeq = maxSeqRow.seq - 1

    await app.evictSession({ account: 'acct-events', name: session })

    const calls: Array<{ after: number; maxBytes: number | undefined }> = []
    runtimeRegistry.faults.onPage = ({ after, options }) => {
      const maxBytes =
        typeof options === 'object' && options !== null ? options.max_bytes : undefined
      calls.push({ after, maxBytes })
    }

    try {
      const res = await app.fetch(
        new Request(
          'https://test.local/sessions/' +
            session +
            '/events?after=' +
            afterSeq +
            '&limit=10&max_bytes=1024',
        ),
        env,
      )
      assert.equal(res.status, 200)
      assert.ok(calls.length >= 2, 'expected main page call plus prior model call scan')
      assert.equal(calls[0]?.after, afterSeq)
      assert.equal(calls[0]?.maxBytes, 1024)
      for (const priorCall of calls.slice(1)) {
        assert.equal(priorCall.maxBytes, SessionOptions.eventPageDefaultBytes)
      }
    } finally {
      runtimeRegistry.faults.onPage = undefined
    }
  })
})
