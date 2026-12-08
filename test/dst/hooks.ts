import * as Module from 'node:module'
import * as NodeCrypto from 'node:crypto'
import { fileURLToPath, pathToFileURL } from 'node:url'
import * as path from 'node:path'
import { createSimWebSocketPair } from './sim.ts'

let installed = false

export function installDstHooks(): void {
  if (installed) return
  installed = true

  if (typeof (crypto.subtle as { timingSafeEqual?: unknown }).timingSafeEqual !== 'function') {
    ;(
      crypto.subtle as { timingSafeEqual?: (a: ArrayBufferView, b: ArrayBufferView) => boolean }
    ).timingSafeEqual = (a: ArrayBufferView, b: ArrayBufferView) => NodeCrypto.timingSafeEqual(a, b)
  }

  if (
    typeof (globalThis as { WebSocketRequestResponsePair?: unknown })
      .WebSocketRequestResponsePair === 'undefined'
  ) {
    ;(globalThis as { WebSocketRequestResponsePair?: unknown }).WebSocketRequestResponsePair =
      class WebSocketRequestResponsePair {
        request: string
        response: string
        constructor(request: string, response: string) {
          this.request = request
          this.response = response
        }
      }
  }

  if (typeof (globalThis as { WebSocketPair?: unknown }).WebSocketPair === 'undefined') {
    ;(globalThis as { WebSocketPair?: unknown }).WebSocketPair = class WebSocketPair {
      0: unknown
      1: unknown
      constructor() {
        const [client, server] = createSimWebSocketPair()
        this[0] = client
        this[1] = server
      }
    }
  }

  const NativeResponse = globalThis.Response
  const PatchedResponse = new Proxy(NativeResponse, {
    construct(target, argArray, newTarget) {
      const init = argArray[1] as
        | { status?: number; webSocket?: unknown; headers?: HeadersInit }
        | undefined
      if (init && init.status === 101 && init.webSocket) {
        return {
          body: null,
          headers: new Headers(init.headers),
          ok: false,
          status: 101,
          statusText: 'Switching Protocols',
          webSocket: init.webSocket,
        }
      }
      return Reflect.construct(target, argArray, newTarget)
    },
  })
  globalThis.Response = PatchedResponse

  const rootDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
  const simPath = pathToFileURL(path.join(rootDir, 'test/dst/sim.ts')).href
  const agentRuntimePath = pathToFileURL(path.join(rootDir, 'src/AgentRuntime.ts')).href

  const cfWorkersSource = `
export class DurableObject {
  ctx
  env
  constructor(ctx, env) {
    this.ctx = ctx
    this.env = env
  }
}
export class WorkerEntrypoint {
  ctx
  env
  constructor(ctx, env) {
    this.ctx = ctx
    this.env = env
  }
}
`

  const cfContainersSource = `
import { containerRegistry } from '${simPath}'

export class Container {
  ctx
  env
  envVars = {}
  defaultPort = 8080
  sleepAfter = '5m'
  constructor(ctx, env) {
    this.ctx = ctx
    this.env = env
  }
  async fetch(request) {
    const name = this.ctx?.id?.name ?? 'default'
    const handler = containerRegistry.handlers.get(name) ?? containerRegistry.handlers.get('*')
    if (!handler) throw new Error('no simulated container handler registered for ' + name)
    return handler(request, name)
  }
}

export function getContainer(namespace, name) {
  return {
    async fetch(request) {
      if (namespace && typeof namespace.fetchFor === 'function') {
        return namespace.fetchFor(name, request)
      }
      const handler = containerRegistry.handlers.get(name) ?? containerRegistry.handlers.get('*')
      if (!handler) throw new Error('no simulated container handler registered for ' + name)
      return handler(request, name)
    },
  }
}
`

  const wasmStubSource = `export default { __simWasm: true }`

  const simAgentRuntimeSource = `
import { actorContext, runtimeRegistry, yieldTicks } from '${simPath}'

export function encodeError(error) {
  return { message: error instanceof Error ? error.message : String(error) }
}

export function sharedEngineFactory(module) {
  return () => module
}

export async function instantiate(_wasm, sql, options = {}) {
  if (actorContext.getStore() === 'do') runtimeRegistry.doWasmInstantiations++
  const id = runtimeRegistry.nextId++
  const inst = {
    id,
    disposed: false,
    disposeCount: 0,
    activeDrives: 0,
    activeReads: 0,
    memoryBytes: runtimeRegistry.faults.baseMemoryBytes,
    reusable: true,
    readOnly: options.blobs === undefined && options.gate_shard === undefined,
    sessionId: '',
    scope: 'owner',
    attachedHands: new Map(),
    configHandsCount: 0,
  }
  runtimeRegistry.instances.set(id, inst)
  runtimeRegistry.totalCreated++
  if (inst.readOnly) runtimeRegistry.readOnlyOpens++

  let rtOptions = {}
  let cfg = {}
  let seqCounter = 0
  let schemaReady = false
  const gateTurns = new Map()
  let gateHead = undefined
  const gateStore = options.gate_shard?.namespace?.getByName?.('shard:0')

  const checkLive = () => {
    if (inst.disposed) {
      runtimeRegistry.useAfterDisposes++
      throw new Error('use after dispose on runtime #' + id)
    }
  }

  const ensureSchema = async () => {
    if (schemaReady || inst.readOnly || gateStore) return
    await sql.transaction(
      'store',
      'dst.schema',
      [
        ['CREATE TABLE IF NOT EXISTS mws_gate (id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, request_id TEXT NOT NULL, payload TEXT NOT NULL)'],
        ['CREATE TABLE IF NOT EXISTS dst_turns (scope TEXT NOT NULL, request_id TEXT NOT NULL, prompt TEXT NOT NULL, status TEXT NOT NULL, output TEXT, PRIMARY KEY (scope, request_id))'],
        ['CREATE TABLE IF NOT EXISTS dst_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, request_id TEXT NOT NULL, event TEXT NOT NULL)'],
      ],
      'schema',
    )
    schemaReady = true
  }

  const loadTurn = async (scope, requestId) => {
    if (gateStore) {
      const saved = gateTurns.get(scope + ':' + requestId)
      if (!saved) return null
      return {
        report: {
          request_id: requestId,
          status: saved.status,
          ...(saved.output ? { ok: { message: saved.output } } : {}),
        },
        prompt: saved.prompt,
      }
    }
    try {
      const [rows] = await sql.transaction(
        'store',
        'dst.turn',
        [['SELECT request_id, prompt, status, output FROM dst_turns WHERE scope = ? AND request_id = ?', scope, requestId]],
        'read',
      )
      const row = rows?.[0]
      if (!row) return null
      return {
        report: {
          request_id: String(row[0]),
          status: String(row[2]),
          ...(row[3] ? { ok: { message: String(row[3]) } } : {}),
        },
        prompt: String(row[1]),
      }
    } catch (error) {
      if (String(error).includes('no such table')) return null
      throw error
    }
  }

  const gateSession = (scope) => ({
    id: inst.sessionId || cfg.session_id || 'sess',
    key: BigInt(id),
  })

  const runtime = {
    get reusable() {
      return !inst.disposed && inst.reusable
    },
    get memoryBytes() {
      return inst.memoryBytes
    },
    async open(nextCfg, nextOpts) {
      checkLive()
      cfg = nextCfg ?? {}
      rtOptions = nextOpts ?? {}
      inst.sessionId = String(cfg.session_id ?? '')
      inst.scope = String(cfg.scope ?? 'owner')
      inst.lastConfig = cfg
      inst.attachedHands.clear()
      inst.configHandsCount = 0
      const attachedList = cfg.attached_hands ?? cfg.hands
      if (Array.isArray(attachedList)) {
        inst.configHandsCount = attachedList.length
        for (const h of attachedList) {
          if (h && typeof h.connection === 'string') {
            inst.attachedHands.set(h.connection, String(h.hand ?? h.name ?? ''))
          } else if (h && typeof h.name === 'string') {
            inst.attachedHands.set(h.name, h.name)
          }
        }
      }
      if (runtimeRegistry.faults.failNextOpen) {
        runtimeRegistry.faults.failNextOpen = false
        throw new Error('simulated runtime.open failure')
      }
      if (gateStore) {
        const gs = gateSession(inst.scope)
        const claimed = await gateStore.claim(gs)
        gateHead = claimed
      }
    },
    async admit(requestId, storedProvider, provider) {
      checkLive()
      if (requestId.startsWith('__reserved')) return 'reserved_request_id'
      if (storedProvider && storedProvider !== provider) return 'provider_changed'
      return null
    },
    async submit(scope, input) {
      checkLive()
      await ensureSchema()
      const existing = await loadTurn(scope, input.request_id)
      if (existing) {
        if (existing.prompt !== input.prompt) return { submitted: 'conflict', turn: existing }
        return { submitted: 'duplicate', turn: existing }
      }
      if (gateStore) {
        const gs = gateSession(scope)
        const head = gateHead ?? (await gateStore.claim(gs))
        const appended = await gateStore.append({
          chunks: new Uint8Array(0),
          compaction: false,
          epoch: head.epoch,
          gate: new TextEncoder().encode(JSON.stringify({
            kind: 'submit',
            request_id: input.request_id,
            prompt: input.prompt,
            seq: ++seqCounter,
          })),
          head,
          seq: head.last + 1,
          session: gs,
        })
        if (appended.status !== 'committed') {
          throw new Error('gate store append rejected: ' + appended.status)
        }
        gateHead = appended.head
        gateTurns.set(scope + ':' + input.request_id, { prompt: input.prompt, status: 'queued', output: null })
        return {
          submitted: 'accepted',
          turn: { report: { request_id: input.request_id, status: 'queued' } },
        }
      }
      await sql.transaction(
        'store',
        'dst.submit',
        [
          ['INSERT INTO dst_turns (scope, request_id, prompt, status, output) VALUES (?, ?, ?, ?, ?)', scope, input.request_id, input.prompt, 'queued', null],
          ['INSERT INTO mws_gate (scope, request_id, payload) VALUES (?, ?, ?)', scope, input.request_id, JSON.stringify({ kind: 'submit', prompt: input.prompt })],
        ],
        'write',
      )
      return {
        submitted: 'accepted',
        turn: { report: { request_id: input.request_id, status: 'queued' } },
      }
    },
    async pending(scope) {
      checkLive()
      if (gateStore) {
        const out = []
        const prefix = scope + ':'
        for (const [k, v] of gateTurns) {
          if (k.startsWith(prefix) && (v.status === 'queued' || v.status === 'running' || v.status === 'waiting')) {
            out.push({ report: { request_id: k.slice(prefix.length), status: v.status } })
          }
        }
        return out
      }
      try {
        const [rows] = await sql.transaction(
          'store',
          'dst.pending',
          [["SELECT request_id, status FROM dst_turns WHERE scope = ? AND status IN ('queued', 'running', 'waiting') ORDER BY rowid", scope]],
          'read',
        )
        return (rows ?? []).map((row) => ({
          report: { request_id: String(row[0]), status: String(row[1]) },
        }))
      } catch (error) {
        if (String(error).includes('no such table')) return []
        throw error
      }
    },
    async drive(requestId) {
      checkLive()
      inst.activeDrives++
      if (inst.activeDrives > 1) runtimeRegistry.concurrentDrives++
      try {
        if (runtimeRegistry.faults.driveYieldMs > 0) {
          await yieldTicks(3)
        } else {
          await yieldTicks(1)
        }
        checkLive()
        if (runtimeRegistry.faults.onDriveStep) {
          await runtimeRegistry.faults.onDriveStep({
            id,
            requestId,
            scope: inst.scope,
            step: 1,
            signal: rtOptions.signal,
            options: rtOptions,
          })
        }
        checkLive()
        if (runtimeRegistry.faults.failNextDriveRetry) {
          runtimeRegistry.faults.failNextDriveRetry = false
          inst.reusable = false
          return { finished: false, retry: true, waiting: false }
        }
        if (runtimeRegistry.faults.onBeforeTurnComplete) {
          await runtimeRegistry.faults.onBeforeTurnComplete({ id, requestId, scope: inst.scope })
        }
        checkLive()
        const output = 'ok:' + requestId
        if (gateStore) {
          const gs = gateSession(inst.scope)
          const head = gateHead ?? (await gateStore.claim(gs))
          const appended = await gateStore.append({
            chunks: new Uint8Array(0),
            compaction: false,
            epoch: head.epoch,
            gate: new TextEncoder().encode(JSON.stringify({ kind: 'complete', request_id: requestId, output, seq: ++seqCounter })),
            head,
            seq: head.last + 1,
            session: gs,
          })
          if (appended.status !== 'committed') {
            throw new Error('gate store append rejected: ' + appended.status)
          }
          gateHead = appended.head
          const prev = gateTurns.get(inst.scope + ':' + requestId)
          gateTurns.set(inst.scope + ':' + requestId, { prompt: prev?.prompt ?? '', status: 'completed', output })
          const evt = { seq: ++seqCounter, event: JSON.stringify({ type: 'turn.completed', payload: { request_id: requestId, output } }) }
          options.published?.([evt], [evt.event.length])
          options.live?.([evt])
          inst.memoryBytes += runtimeRegistry.faults.memoryGrowthPerTurn
          return { finished: true, retry: false, waiting: false }
        }
        await sql.transaction(
          'store',
          'dst.complete',
          [
            ['UPDATE dst_turns SET status = ?, output = ? WHERE scope = ? AND request_id = ?', 'completed', output, inst.scope, requestId],
            ['INSERT INTO mws_gate (scope, request_id, payload) VALUES (?, ?, ?)', inst.scope, requestId, JSON.stringify({ kind: 'complete', output })],
            ['INSERT INTO dst_events (scope, request_id, event) VALUES (?, ?, ?)', inst.scope, requestId, JSON.stringify({ type: 'turn.completed', payload: { request_id: requestId, output } })],
          ],
          'write',
        )
        const evt = { seq: ++seqCounter, event: JSON.stringify({ type: 'turn.completed', payload: { request_id: requestId, output } }) }
        options.published?.([evt], [evt.event.length])
        options.live?.([evt])
        inst.memoryBytes += runtimeRegistry.faults.memoryGrowthPerTurn
        if (runtimeRegistry.faults.flipReusableFalseAfterDrive) {
          runtimeRegistry.faults.flipReusableFalseAfterDrive = false
          inst.reusable = false
        }
        return { finished: true, retry: false, waiting: false }
      } finally {
        inst.activeDrives--
      }
    },
    reads() {},
    async settle() {
      checkLive()
      return true
    },
    async snapshot() {
      checkLive()
      return { snapshot: false }
    },
    async turn(scope, requestId) {
      checkLive()
      inst.activeReads++
      try {
        await yieldTicks(runtimeRegistry.faults.driveYieldMs > 0 ? 3 : 1)
        checkLive()
        return await loadTurn(scope, requestId)
      } finally {
        inst.activeReads--
      }
    },
    async page(scope, after, limit, pageOptions) {
      checkLive()
      inst.activeReads++
      runtimeRegistry.faults.onPage?.({ after, id, limit, options: pageOptions, scope })
      try {
        await yieldTicks(runtimeRegistry.faults.driveYieldMs > 0 ? 3 : 1)
        checkLive()
        try {
          const [rows] = await sql.transaction(
            'store',
            'dst.page',
            [['SELECT seq, request_id, event FROM dst_events WHERE scope = ? AND seq > ? ORDER BY seq LIMIT ?', scope, after, limit + 1]],
            'read',
          )
          const list = rows ?? []
          const maxBytes =
            typeof pageOptions === 'object' &&
            pageOptions !== null &&
            typeof pageOptions.max_bytes === 'number'
              ? pageOptions.max_bytes
              : undefined
          let hasMore = list.length > limit
          const candidates = list.slice(0, limit).map((row) => ({
            event: String(row[2]),
            request_id: row[1] == null ? null : String(row[1]),
            seq: Number(row[0]),
          }))
          const slice = []
          let totalBytes = 0
          for (let index = 0; index < candidates.length; index++) {
            const entry = candidates[index]
            const size = entry.event.length
            if (maxBytes !== undefined && slice.length > 0 && totalBytes + size > maxBytes) {
              hasMore = true
              break
            }
            slice.push(entry)
            totalBytes += size
          }
          const nextCursor = slice.length > 0 ? slice[slice.length - 1].seq : after
          return { events: slice, has_more: hasMore, next_cursor: nextCursor }
        } catch (error) {
          if (String(error).includes('no such table')) return { events: [], has_more: false, next_cursor: after }
          throw error
        }
      } finally {
        inst.activeReads--
      }
    },
    async cancel(scope, requestId) {
      checkLive()
      await ensureSchema()
      await sql.transaction(
        'store',
        'dst.cancel',
        [['UPDATE dst_turns SET status = ? WHERE scope = ? AND request_id = ?', 'cancelled', scope, requestId]],
        'write',
      )
      return { dequeued: true, turn: { report: { request_id: requestId, status: 'cancelled' } } }
    },
    async steer(_scope, _requestId, _prompt) {
      checkLive()
      return { accepted: true }
    },
    async setThinking(_level) {
      checkLive()
    },
    async attach(hand, connection) {
      checkLive()
      inst.attachedHands.set(String(connection), String(hand))
    },
    async detach(connection) {
      checkLive()
      inst.attachedHands.delete(String(connection))
    },
    async sideQuestion(_input) {
      checkLive()
      inst.activeReads++
      try {
        await yieldTicks(runtimeRegistry.faults.driveYieldMs > 0 ? 3 : 1)
        checkLive()
        return { answer: 'side-ok' }
      } finally {
        inst.activeReads--
      }
    },
    subagents: {
      async agents() {
        checkLive()
        inst.activeReads++
        try {
          await yieldTicks(runtimeRegistry.faults.driveYieldMs > 0 ? 3 : 1)
          checkLive()
          return []
        } finally {
          inst.activeReads--
        }
      },
      async agentsPage() {
        checkLive()
        inst.activeReads++
        try {
          await yieldTicks(runtimeRegistry.faults.driveYieldMs > 0 ? 3 : 1)
          checkLive()
          return { agents: [], next_after_agent_id: null }
        } finally {
          inst.activeReads--
        }
      },
      async sendUserMessage() {
        checkLive()
        return { accepted: true }
      },
      async sideQuestion() {
        checkLive()
        return { answer: 'sub-ok' }
      },
      async setBudget() {
        checkLive()
        return { agent_id: 1, budget_usd: null }
      },
      async interrupt() {
        checkLive()
        return []
      },
      async close() {
        checkLive()
        return []
      },
    },
    children: {
      async events() {},
      async subagent() {
        return null
      },
      async tool() {
        return null
      },
    },
    async dispose() {
      inst.disposeCount++
      if (inst.disposed) {
        runtimeRegistry.doubleDisposes++
        return
      }
      if (inst.activeDrives > 0 || inst.activeReads > 0) {
        runtimeRegistry.disposedWhileInUse++
      }
      inst.disposed = true
      inst.reusable = false
      if (runtimeRegistry.faults.onDispose) {
        await runtimeRegistry.faults.onDispose({ id, sessionId: inst.sessionId })
      }
      await rtOptions.remote?.dispose?.().catch?.(() => undefined)
    },
  }
  return runtime
}
`

  Module.registerHooks({
    resolve(specifier, context, nextResolve) {
      if (specifier === 'cloudflare:workers') {
        return { shortCircuit: true, url: 'dst:cloudflare:workers' }
      }
      if (specifier === '@cloudflare/containers') {
        return { shortCircuit: true, url: 'dst:cloudflare:containers' }
      }
      if (
        specifier === 'nanocode-ts/nanocode_wasm.wasm' ||
        specifier === 'nanocode-ts/interpreter.wasm'
      ) {
        return { shortCircuit: true, url: 'dst:wasm:' + specifier }
      }
      const resolved = nextResolve(specifier, context)
      if (resolved.url === agentRuntimePath) {
        return { shortCircuit: true, url: 'dst:agent-runtime' }
      }
      return resolved
    },
    load(url, context, nextLoad) {
      if (url === 'dst:cloudflare:workers') {
        return { format: 'module', shortCircuit: true, source: cfWorkersSource }
      }
      if (url === 'dst:cloudflare:containers') {
        return { format: 'module', shortCircuit: true, source: cfContainersSource }
      }
      if (url.startsWith('dst:wasm:')) {
        return { format: 'module', shortCircuit: true, source: wasmStubSource }
      }
      if (url === 'dst:agent-runtime') {
        return { format: 'module', shortCircuit: true, source: simAgentRuntimeSource }
      }
      return nextLoad(url, context)
    },
  })
}
