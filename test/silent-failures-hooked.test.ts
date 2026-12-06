import * as assert from 'node:assert/strict'
import * as Module from 'node:module'
import * as Path from 'node:path'
import { describe, test } from 'node:test'
import { fileURLToPath, pathToFileURL } from 'node:url'

type MockState = {
  agentPages: unknown[]
  bashExecResult: { exitCode: number; stderr: string; stdout: string; truncated: boolean }
  bashLastStdin: string | undefined
  checkThinkingError: Error | undefined
  driveHook: ((requestId: string) => Promise<void>) | undefined
  openConfigs: Record<string, unknown>[]
  setThinkingCalls: { level: string; runtimeId: number }[]
  setThinkingError: Error | undefined
  steerCalls: { prompt: string; requestId: string }[]
  submitted: { input: Record<string, unknown>; scope: string }[]
  walletSentHeaders: [string, string][]
}

const mockState: MockState = {
  agentPages: [],
  bashExecResult: { exitCode: 0, stderr: '', stdout: 'ok', truncated: true },
  bashLastStdin: undefined,
  checkThinkingError: undefined,
  driveHook: undefined,
  openConfigs: [],
  setThinkingCalls: [],
  setThinkingError: undefined,
  steerCalls: [],
  submitted: [],
  walletSentHeaders: [],
}

;(globalThis as Record<string, unknown>).__silentAuditMock = mockState

const rootDir = Path.resolve(Path.dirname(fileURLToPath(import.meta.url)), '..')
const agentRuntimeUrl = pathToFileURL(Path.join(rootDir, 'src/AgentRuntime.ts')).href
const bashUrl = pathToFileURL(Path.join(rootDir, 'src/bash/Bash.ts')).href
const accountUrl = pathToFileURL(Path.join(rootDir, 'src/machines/Account.ts')).href

let nextRuntimeId = 1
;(globalThis as Record<string, unknown>).__nextRuntimeId = () => nextRuntimeId++

const cfWorkersSource = `
export class DurableObject {
  ctx
  env
  constructor(ctx, env) {
    this.ctx = ctx
    this.env = env
  }
}
`

const fakeAgentRuntimeSource = `
export const pooled = () => undefined
export const localEngine = () => undefined
export const instantiate = create
export async function create() {
  const state = globalThis.__silentAuditMock
  const runtimeId = globalThis.__nextRuntimeId()
  let reusable = true
  const turns = new Map()
  const pendingQueue = []
  return {
    get reusable() { return reusable },
    get memoryBytes() { return 1024 },
    get metrics() { return { wasm_memory_bytes: 1024 } },
    async open(config) {
      state.openConfigs.push(config)
    },
    async checkThinking(level) {
      if (state.checkThinkingError) throw state.checkThinkingError
      void level
    },
    async setThinking(level) {
      state.setThinkingCalls.push({ level, runtimeId })
      if (state.setThinkingError) throw state.setThinkingError
    },
    async admit() {
      return null
    },
    async submit(scope, input) {
      state.submitted.push({ scope, input })
      const report = { request_id: input.request_id, status: 'queued', ok: { message: 'done' } }
      const view = { report, first_seq: 1, last_seq: null, cancel_requested: false, metadata: input.metadata }
      turns.set(input.request_id, view)
      pendingQueue.push(view)
      return { submitted: 'accepted', turn: view }
    },
    async pending() {
      return pendingQueue.filter((v) => v.report.status === 'queued')
    },
    async drive(requestId) {
      if (state.driveHook) await state.driveHook(requestId)
      const view = turns.get(requestId)
      if (view) view.report.status = 'completed'
      return { finished: true, retry: false, waiting: false, request_id: requestId }
    },
    async settle() {
      return true
    },
    async turn(_scope, requestId) {
      return turns.get(requestId) ?? null
    },
    async steer(requestId, prompt) {
      state.steerCalls.push({ requestId, prompt })
      return true
    },
    async cancel() {
      return { dequeued: true }
    },
    async events() {
      return []
    },
    async snapshot() {},
    async dispose() {
      reusable = false
    },
    subagents: {
      async agents() {
        return []
      },
      async agentsPage(options) {
        state.agentPages.push(options)
        return { agents: [], next_after_agent_id: null }
      },
    },
  }
}
`

const fakeBashSource = `
export async function create() {
  const state = globalThis.__silentAuditMock
  return {
    cwd: '/workspace',
    workspace() {
      return {}
    },
    async exec(_command, options) {
      state.bashLastStdin = options?.stdin
      return state.bashExecResult
    },
  }
}
`

const fakeAccountSource = `
export const device = () => ({})
export const json = (data, status = 200) => Response.json(data, { status })
export const keys = () => ({})
export const paying = () => fetch
export function create() {
  const state = globalThis.__silentAuditMock
  return {
    async send(_kind, _endpoint, init) {
      state.walletSentHeaders = init.headers
      return Response.json({ ok: true })
    },
  }
}
`

Module.registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === 'cloudflare:workers')
      return {
        shortCircuit: true,
        url: 'data:text/javascript;base64,' + Buffer.from(cfWorkersSource).toString('base64'),
      }
    if (specifier === '@cloudflare/containers')
      return {
        shortCircuit: true,
        url:
          'data:text/javascript;base64,' +
          Buffer.from(
            'export class Container {}; export function getContainer() { return {} }',
          ).toString('base64'),
      }
    if (specifier.endsWith('.wasm'))
      return {
        shortCircuit: true,
        url: 'data:text/javascript;base64,' + Buffer.from('export default {}').toString('base64'),
      }
    return nextResolve(specifier, context)
  },
  load(url, context, nextLoad) {
    if (url === agentRuntimeUrl)
      return { format: 'module', shortCircuit: true, source: fakeAgentRuntimeSource }
    if (url === bashUrl) return { format: 'module', shortCircuit: true, source: fakeBashSource }
    if (url === accountUrl)
      return { format: 'module', shortCircuit: true, source: fakeAccountSource }
    return nextLoad(url, context)
  },
})

const AppRunner = await import('../src/cloudflare/internal/AppRunner.ts')
const SessionOptions = await import('../src/cloudflare/internal/SessionOptions.ts')
const Tempo = await import('../src/machines/Tempo.ts')
const Wallets = await import('../src/machines/vercel/Wallets.ts')
const PythonSci = await import('../src/bash/PythonSci.ts')
const FsInternal = await import('../src/bash/internal/Fs.ts')
const Attachments = await import('../src/vercel/internal/Attachments.ts')
const Harness = await import('../src/vercel/Harness.ts')

describe('NANOCODE-TS-002: AppRunner.configDigest includes all shapeTurn fields', () => {
  test('mutating every shaped turn option changes configDigest', () => {
    const baseDescriptor = () => ({
      account_id: 'acct-1',
      name: 'sess-1',
      scope: 'owner',
      session_id: 'sid-1',
      subscription: false,
    })
    const baseline = AppRunner.configDigest(baseDescriptor(), 'codex', 'gpt-6.1-sol', [])
    const cases: Record<string, unknown>[] = [
      { codesign: false },
      { deadline: 120_000 },
      { escalate: 3 },
      { tool_result_tokens: 4096 },
      { finish_check_min_requests: 2 },
      { finish_retries: 3 },
      { late_finish_check_ms: 15_000 },
      { result_effort: 'high' },
      { yield_floor_ms: 500 },
      { stall_nudge_ms: 30_000 },
      { yield_share: 0.5 },
      { refusal_fallback: 'session' },
      ...SessionOptions.finishLevers.map((lever) => ({ [lever]: true })),
      ...SessionOptions.codexSwitches.map((name) => ({ [name]: true })),
      { context_window: 200_000 },
      { max_output_tokens: 16_384 },
      { min_wait_ms: 250 },
    ]
    for (const input of cases) {
      const descriptor = baseDescriptor()
      AppRunner.shapeTurn(descriptor, input)
      const digest = AppRunner.configDigest(descriptor, 'codex', 'gpt-6.1-sol', [])
      assert.notEqual(digest, baseline, `configDigest did not change for ${JSON.stringify(input)}`)
    }
  })
})

function resetMock() {
  mockState.agentPages.length = 0
  mockState.bashExecResult = { exitCode: 0, stderr: '', stdout: 'ok', truncated: true }
  mockState.bashLastStdin = undefined
  mockState.checkThinkingError = undefined
  mockState.driveHook = undefined
  mockState.openConfigs.length = 0
  mockState.setThinkingCalls.length = 0
  mockState.setThinkingError = undefined
  mockState.steerCalls.length = 0
  mockState.submitted.length = 0
  mockState.walletSentHeaders.length = 0
}

function makeStub(overrides: Record<string, unknown> = {}) {
  let epoch = 0
  let initialized = false
  let pendingTurns: { input: string; request_id: string }[] = []
  const workspaceFiles = new Map<string, Uint8Array>()
  return {
    setInitialized(v: boolean) {
      initialized = v
    },
    setPendingTurns(turns: { input: string; request_id: string }[]) {
      pendingTurns = turns
    },
    setWorkspaceFile(path: string, bytes: Uint8Array) {
      workspaceFiles.set(path, bytes)
    },
    stub: {
      async begin() {
        epoch++
        const queued = pendingTurns.splice(0)
        const wasInit = initialized
        initialized = true
        return {
          attached_hands: [],
          epoch,
          has_gates: wasInit,
          has_legacy_log: false,
          initialized: wasInit,
          metadata: {},
          pending_turns: queued,
          session_id: 'sid-1',
          value_limit: 1024 * 1024,
        }
      },
      async leaseHeld(arg: { epoch: number }) {
        return { held: arg.epoch === epoch }
      },
      async enqueueTurn() {
        return { kind: 'ok' }
      },
      async setAlarm() {
        return { kind: 'ok' }
      },
      async commit() {
        return { kind: 'ok', rows: [] }
      },
      async sqlTransaction(arg: { statements?: [string, ...unknown[]][] }) {
        const stmts = arg.statements ?? []
        return {
          kind: 'ok',
          rows: stmts.map(([sql, ...params]) => {
            if (sql.includes('WHERE scope = ? AND path = ?')) {
              const p = String(params[params.length - 1] ?? '')
              const data = workspaceFiles.get(p)
              if (data) {
                if (sql.startsWith('SELECT kind, data,')) return [['file', data, 1, 0o644]]
                if (sql.startsWith('SELECT kind,'))
                  return [['file', data.byteLength, 0, 1, 0o644, data, null]]
              }
            }
            return []
          }),
        }
      },
      async readMeta() {
        return {
          attached_hands: [],
          has_gates: true,
          has_legacy_log: false,
          metadata: { model: 'claude-opus-5-5', provider: 'claude' },
          session_id: 'sid-1',
          value_limit: 1024 * 1024,
        }
      },
      async cancelled() {
        return { request_ids: [] }
      },
      async pendingSteers() {
        return { steers: [] }
      },
      async readSnapshot() {
        return { chunks: [] }
      },
      async subagentDirectory() {
        return null
      },
      ...overrides,
    },
  }
}

function fakeEnv() {
  return {
    EVENT_COALESCE_MS: '0',
    EVENT_PAGE_SIZE: '50',
    EVENT_TAIL_BYTES: '65536',
    EVENT_STREAM_KEEPALIVE_MS: '60000',
    MODEL_AUTH: 'api_key',
    MODEL_SOCKET_LINGER_MS: '0',
    RECOVERY_DELAY_MS: '500',
    REMOTE_MAX_FRAME_BYTES: '1048576',
    REMOTE_TIMEOUT_MS: '500',
    RUNTIME_MEMORY_BUDGET_BYTES: String(64 * 1024 * 1024),
  } as unknown as Parameters<ReturnType<typeof AppRunner.create>['handleTurn']>[1]
}

describe('NANOCODE-TS-003 & NANOCODE-TS-007: AppRunner thinking, runQueued, and agentsPage', () => {
  test(
    'NANOCODE-TS-003(a): queueBehindDrive copies input.thinking and applies setThinking before queued turn drives',
    { timeout: 4000 },
    async () => {
      resetMock()
      const { stub } = makeStub()
      const runner = AppRunner.create({
        app: { authenticate: () => 'acct-1', wasm: {} as WebAssembly.Module },
        session: async () => stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
        valueLimit: 1024 * 1024,
      })

      let releaseTurn1!: () => void
      const turn1Started = new Promise<void>((resolve) => {
        mockState.driveHook = async (requestId) => {
          if (requestId === 't1') {
            resolve()
            await new Promise<void>((done) => {
              releaseTurn1 = done
            })
          }
        }
      })

      const waited: Promise<unknown>[] = []
      const ctx = {
        waitUntil(promise: Promise<unknown>) {
          waited.push(promise)
        },
        passThroughOnException() {},
      } as unknown as ExecutionContext

      const env = fakeEnv()
      const params = () => ({
        account: 'acct-1',
        descriptor: {
          account_id: 'acct-1',
          name: 's1',
          scope: 'owner',
          session_id: 'sid-1',
          subscription: false,
        },
        name: 's1',
        scope: 'owner',
        stub: stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
      })

      const p1 = runner.handleTurn(
        new Request('https://app.example/sessions/s1/turns?stream=0', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ prompt: 'first', request_id: 't1', thinking: 'low' }),
        }),
        env,
        ctx,
        params(),
      )
      const res1 = await p1
      assert.equal(res1.status, 202, await res1.clone().text())
      await turn1Started

      const res2 = await runner.handleTurn(
        new Request('https://app.example/sessions/s1/turns?stream=0', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ prompt: 'second', request_id: 't2', thinking: 'max' }),
        }),
        env,
        ctx,
        params(),
      )
      assert.equal(res2.status, 202)
      releaseTurn1()
      await Promise.all(waited)

      const sub2 = mockState.submitted.find((s) => s.input.request_id === 't2')
      assert.equal((sub2?.input.metadata as { thinking?: string })?.thinking, 'max')
      assert.ok(
        mockState.setThinkingCalls.some((c) => c.level === 'max'),
        JSON.stringify(mockState.setThinkingCalls),
      )
    },
  )

  test('NANOCODE-TS-003(b,c,d): runQueued forwards images & instruction_revision, reopen applies thinking, and setThinking error returns 400', async () => {
    resetMock()
    const pngBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0])
    const holder = makeStub()
    holder.setInitialized(true)
    holder.setWorkspaceFile('/workspace/pic.png', pngBytes)
    holder.setPendingTurns([
      {
        request_id: 'q1',
        input: JSON.stringify({
          prompt: 'queued turn',
          thinking: 'medium',
          images: ['/workspace/pic.png'],
          instruction_revision: 7,
        }),
      },
    ])

    const runner = AppRunner.create({
      app: { authenticate: () => 'acct-1', wasm: {} as WebAssembly.Module },
      session: async () =>
        holder.stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
      valueLimit: 1024 * 1024,
    })
    const env = fakeEnv()
    const makeParams = () => ({
      account: 'acct-1',
      descriptor: {
        account_id: 'acct-1',
        name: 's2',
        scope: 'owner',
        session_id: 'sid-1',
        subscription: false,
      },
      name: 's2',
      scope: 'owner',
      stub: holder.stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
    })

    const res = await runner.handleTurn(
      new Request('https://app.example/sessions/s2/turns?stream=0', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ prompt: 'reopened', request_id: 'r1', thinking: 'xhigh' }),
      }),
      env,
      undefined,
      makeParams(),
    )
    assert.equal(res.status, 200, await res.clone().text())
    const queuedSub = mockState.submitted.find((s) => s.input.request_id === 'q1')
    assert.equal(queuedSub?.input.instruction_revision, 7)
    assert.ok(Array.isArray(queuedSub?.input.images) && queuedSub.input.images.length === 1)
    assert.deepEqual(
      mockState.setThinkingCalls.map((c) => c.level),
      ['medium', 'xhigh'],
    )

    mockState.setThinkingError = new Error('model does not support thinking=max')
    const warmErr = await runner.handleTurn(
      new Request('https://app.example/sessions/s2/turns?stream=0', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ prompt: 'bad thinking', request_id: 'r2', thinking: 'max' }),
      }),
      env,
      undefined,
      makeParams(),
    )
    assert.equal(warmErr.status, 400)
    assert.match(await warmErr.text(), /does not support thinking=max/)
  })

  test('NANOCODE-TS-007: handleSubagents forwards { after } instead of { after_agent_id } on warm and cold paths', async () => {
    resetMock()
    const holder = makeStub()
    const runner = AppRunner.create({
      app: { authenticate: () => 'acct-1', wasm: {} as WebAssembly.Module },
      session: async () =>
        holder.stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
      valueLimit: 1024 * 1024,
    })
    const env = fakeEnv()
    const makeParams = () => ({
      account: 'acct-1',
      descriptor: {
        account_id: 'acct-1',
        name: 's-agents',
        scope: 'owner',
        session_id: 'sid-1',
        subscription: false,
      },
      name: 's-agents',
      scope: 'owner',
      stub: holder.stub as unknown as Parameters<typeof runner.handleTurn>[3]['stub'],
    })

    const coldRes = await runner.handleSubagents(
      new Request('https://app.example/sessions/s-agents/agents?after=42&limit=10'),
      env,
      undefined,
      makeParams(),
      undefined,
      undefined,
    )
    assert.equal(coldRes.status, 200)
    assert.deepEqual(mockState.agentPages[0], { after: 42, limit: 10 })

    await runner.handleTurn(
      new Request('https://app.example/sessions/s-agents/turns?stream=0', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ prompt: 'warm it', request_id: 'w1' }),
      }),
      env,
      undefined,
      makeParams(),
    )

    const warmRes = await runner.handleSubagents(
      new Request('https://app.example/sessions/s-agents/agents?after=99&limit=5'),
      env,
      undefined,
      makeParams(),
      undefined,
      undefined,
    )
    assert.equal(warmRes.status, 200)
    assert.deepEqual(mockState.agentPages[1], { after: 99, limit: 5 })
  })
})

describe('NC-TS-01: Vercel machines Wallets forwards Codex headers', () => {
  test('Wallets.create().model forwards affinity, turn-state, and exclude headers', async () => {
    resetMock()
    const wallets = Wallets.create({
      secret: '0x1111111111111111111111111111111111111111111111111111111111111111',
      sessions: () => ({}) as never,
    })
    const res = await wallets.model('sess-1')(
      {
        provider: 'codex',
        endpoint: Tempo.endpoint + '/responses',
        headers: [
          ['content-type', 'application/json'],
          ['openai-beta', 'responses=v1'],
          ['session-id', 's-1'],
          ['thread-id', 't-1'],
          ['x-client-request-id', 'req-1'],
          ['x-codex-beta-features', 'f1'],
          ['x-codex-exclude', 'reasoning'],
          ['x-codex-exclude-stream-fields', 'usage'],
          ['x-codex-turn-metadata', 'meta'],
          ['x-codex-turn-state', 'state-1'],
          ['x-codex-window-id', 'win-1'],
          ['x-openai-internal-codex-responses-lite', '1'],
          ['x-session-affinity', 'aff-1'],
          ['authorization', 'Bearer blocked'],
        ],
        body: new Uint8Array(),
      },
      new AbortController().signal,
    )
    assert.equal(res.status, 200)
    const map = new Map(mockState.walletSentHeaders)
    for (const name of [
      'openai-beta',
      'session-id',
      'thread-id',
      'x-client-request-id',
      'x-codex-beta-features',
      'x-codex-exclude',
      'x-codex-exclude-stream-fields',
      'x-codex-turn-metadata',
      'x-codex-turn-state',
      'x-codex-window-id',
      'x-openai-internal-codex-responses-lite',
      'x-session-affinity',
    ])
      assert.ok(map.has(name), `missing forwarded header ${name}`)
    assert.equal(map.has('authorization'), false)
  })
})

describe('NC-TS-08: PythonSci.run decodes binary stdin losslessly and propagates truncated', () => {
  test('binary stdin survives Fs.decode round-trip and truncated is returned on SciResult', async () => {
    resetMock()
    const rawStdin = new Uint8Array([0x00, 0x80, 0xfe, 0xff, 0x41, 0xc3, 0x28])
    mockState.bashExecResult = { exitCode: 0, stderr: '', stdout: 'out', truncated: true }
    const result = await PythonSci.run(
      {
        argv: ['-c', 'pass'],
        cwd: '/app',
        env: {},
        files: [],
        memory: 1024 * 1024,
        stdin: rawStdin,
        timeMs: 1000,
      },
      { module: {} as WebAssembly.Module, data: new Uint8Array() },
    )
    assert.equal(result.truncated, true)
    assert.ok(mockState.bashLastStdin !== undefined)
    assert.deepEqual([...FsInternal.encode(mockState.bashLastStdin)], [...rawStdin])
  })
})

describe('NANOCODE-TS-010: Vercel Harness.steer does not silently drop attachments', () => {
  test(
    'steer submission with attachment is skipped by steer and placed with its file intact',
    { timeout: 4000 },
    async () => {
      resetMock()
      const carriedText = Attachments.carry('check this file', [
        { path: '/workspace/uploads/note.txt', data: btoa('important payload') },
      ])
      const driver = Harness.create({
        provider: 'claude',
        model: 'claude-opus-5-5',
        module: async () => ({}) as WebAssembly.Module,
        workspace: { cwd: '/workspace' },
        dispatch: async () => Response.json({}),
      })

      let releaseTurn1!: () => void
      const turn1Driving = new Promise<void>((resolve) => {
        mockState.driveHook = async (requestId) => {
          if (requestId.endsWith(':m1') || requestId === 'm1') {
            resolve()
            await new Promise<void>((done) => {
              releaseTurn1 = done
            })
          }
        }
      })

      const submissions: { id: string; kind: string; text: string }[] = [
        { id: 'm1', kind: 'prompt', text: 'first turn' },
      ]
      const effects = new Map<string, unknown>()
      const effectOrder: unknown[] = []
      const withdrawn = new Set<string>()
      const hintListeners = new Set<(hint: { eventType: string }) => void>()
      const config = {
        nanocode: {
          provider: 'claude',
          model: 'claude-opus-5-5',
          session_id: 'harness-steer-test',
          workspace: '/workspace',
        },
      }
      const ctx = {
        attempt: 0,
        config,
        runId: 'harness-steer-test',
        signal: new AbortController().signal,
        state() {
          return {
            config,
            docs: new Map(),
            effectOrder,
            effects,
            submissions: submissions.map((s, idx) => ({ ...s, seq: idx + 1, createdAt: 1 })),
            withdrawn,
          }
        },
        async refresh() {},
        live() {},
        onHint(fn: (hint: { eventType: string }) => void) {
          hintListeners.add(fn)
          return () => {
            hintListeners.delete(fn)
          }
        },
        async effect(
          key: string,
          meta: { name?: string; placed?: string[]; input?: unknown },
          fn: () => Promise<unknown>,
        ) {
          const output = await fn()
          const record = {
            key,
            name: meta.name,
            status: 'completed',
            placed: meta.placed ?? [],
            input: meta.input,
            output,
          }
          effects.set(key, record)
          effectOrder.push(record)
          return output
        },
      }

      const drivePromise = driver.drive(ctx as unknown as Parameters<typeof driver.drive>[0])
      await Promise.race([
        turn1Driving,
        drivePromise.then(() => {
          throw new Error('drive exited before turn1Driving')
        }),
      ])
      submissions.push({ id: 'm2', kind: 'steer', text: carriedText })
      for (const listener of Array.from(hintListeners)) listener({ eventType: 'hook_received' })
      await new Promise((resolve) => setTimeout(resolve, 30))
      assert.equal(mockState.steerCalls.length, 0)
      releaseTurn1()
      await drivePromise
      assert.equal(mockState.steerCalls.length, 0)
      assert.equal(mockState.submitted.length, 2)
      assert.equal(mockState.submitted[1]?.input.prompt, 'check this file')
    },
  )
})
