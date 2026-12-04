import { DurableObject } from 'cloudflare:workers'
import type * as Bash from '../bash/Bash.ts'
import type * as FileSystem from '../bash/FileSystem.ts'
import type * as GitHub from '../bash/GitHub.ts'
import type * as Python from '../bash/Python.ts'
import * as Contracts from '../Contracts.ts'
import * as EventHub from '../EventHub.ts'
import * as Remote from '../Remote.ts'
import type * as Handoff from './Handoff.ts'
import * as AppRunner from './internal/AppRunner.ts'
import * as Blobs from './internal/Blobs.ts'
import * as Checkpoints from './internal/Checkpoints.ts'
import * as Executor from './internal/Executor.ts'
import type * as GateStore from './internal/GateStore.ts'
import * as HandToken from './internal/HandToken.ts'
import { headerJson, json } from './internal/Http.ts'
import * as Lease from './internal/Lease.ts'
import * as Metadata from './internal/Metadata.ts'
import * as Replies from './internal/Replies.ts'
import { codexSwitches, finishLevers, policy } from './internal/SessionOptions.ts'
import type * as Plans from './Plans.ts'
import * as Pool from './Pool.ts'
import * as Relay from './Relay.ts'
import * as Sql from './Sql.ts'

export type Env = {
  CLAUDE_MODEL?: string
  EVENT_COALESCE_MS: string
  EVENT_PAGE_SIZE: string
  EVENT_STREAM_KEEPALIVE_MS: string
  EVENT_TAIL_BYTES: string
  GATE_SNAPSHOT_IDLE_MS?: string
  GATE_STORE?: DurableObjectNamespace<GateStore.Store>
  MODEL_AUTH?: string
  MODEL_HANDOFF?: Handoff.Producer
  MODEL_HANDOFF_DEADLINE_MS?: string
  MODEL_PRIME_IDLE_MS?: string
  MODEL_SOCKET_LINGER_MS: string
  MODEL_WEBSOCKET_MESSAGE_BYTES_MAX?: string
  OBJECT_MEMORY_BUDGET_BYTES?: string
  PROMPT_CACHE_PRIME_MS?: string
  PYTHON_CPU_MS?: string
  RECOVERY_BACKOFF_MS?: string
  RECOVERY_DELAY_MS: string
  REMOTE_MAX_FRAME_BYTES: string
  REMOTE_TIMEOUT_MS: string
  RUNNER_ENABLED?: string
  RUNTIME_MEMORY_BUDGET_BYTES: string
  SESSION_LOCATION_HINT?: DurableObjectLocationHint
  SESSION_POOL?: DurableObjectNamespace<Pool.SessionPool>
  SESSION_POOL_BINDING_CACHE_S?: string
  SESSION_POOL_CACHED_NAMES?: string
  SESSIONS: DurableObjectNamespace
  WORKERS_AI_ACCOUNT_ID?: string
}

export type Thinking = Contracts.Thinking

export const thinkingLevels: readonly Contracts.Thinking[] = [
  'none',
  'low',
  'medium',
  'high',
  'xhigh',
  'max',
]

export const claudeOrchestrations: readonly Contracts.ClaudeOrchestration[] = [
  'code_mode',
  'direct',
]

export const refusalFallbacks: readonly Contracts.RefusalFallback[] = ['return_once', 'session']

export const defaultProvider: Contracts.ModelProvider = 'claude'

export { codexSwitches, finishLevers }

export const codexLimits = ['context_window', 'max_output_tokens', 'min_wait_ms'] as const

export const resultEfforts: readonly Contracts.Effort[] = ['low', 'medium', 'high', 'xhigh', 'max']

export const codexOrchestrations: readonly Contracts.CodexOrchestration[] = [
  'code_mode',
  'direct',
  'jobs',
]

export type SessionAuthority = {
  account_id: string
  executor_id?: string
  session_id: string
  session_name?: string
}

export type SessionDescriptor = SessionAuthority & {
  brief_final?: boolean
  brief_finish?: boolean
  claude_orchestration?: Contracts.ClaudeOrchestration
  clearing_cache_floors?: boolean
  codesign?: boolean
  codex_orchestration?: Contracts.CodexOrchestration
  codex_subscription?: boolean
  compact_instructions?: boolean
  context_window?: number
  deadline?: Contracts.Deadline
  escalate?: Contracts.Escalate
  expires_at?: number
  finish_ambiguity?: boolean
  finish_check?: boolean
  finish_check_min_requests?: number
  finish_retries?: number
  fold_finish?: boolean
  grant?: unknown
  hand?: string
  hand_token?: string
  late_finish_check_ms?: number
  lean_cells?: boolean
  lean_tool_arguments?: boolean
  lenient_patches?: boolean
  low_effort_rounds?: boolean
  max_output_tokens?: number
  min_wait_ms?: number
  model?: string
  omit_media_on_empty_cut?: boolean
  payer?: Contracts.Payer
  persist_finish?: boolean
  persistence_nudge?: boolean
  project_instructions?: string
  provider?: Contracts.ModelProvider
  read_only?: boolean
  recorded?: boolean
  refusal_fallback?: Contracts.RefusalFallback
  result_effort?: Contracts.Effort
  session_name: string
  single_verification?: boolean
  skip_finish_check?: boolean
  stall_nudge_ms?: number
  stop_at_target?: boolean
  subagents?: boolean
  subscription: boolean
  thinking?: Contracts.Thinking
  tool_repair?: boolean
  tool_result_clearing?: Contracts.ToolResultClearing
  tool_result_tokens?: number
  verification_requested?: boolean
  web_search?: boolean
  yield_floor_ms?: number
  yield_share?: number
}

export type ModelDispatch = {
  authority: SessionAuthority
  endpoint: string
  headers: [string, string][]
  length?: number
  origin: string | null
  payer?: Contracts.Payer
  provider?: Contracts.ModelProvider
  subagent: Contracts.Subagent | null
  subscription: boolean
}

export type SocketDispatch = Pick<
  ModelDispatch,
  | 'authority'
  | 'endpoint'
  | 'headers'
  | 'origin'
  | 'payer'
  | 'provider'
  | 'subagent'
  | 'subscription'
>

export type PrivateBinding = {
  fetch(request: Request): Promise<Response>
}

export type HostToolCall = {
  authority: SessionAuthority
  context: Contracts.ToolCallContext
  grant?: unknown
  input: unknown
  name: string
}

export type Principal = {
  account: string
  expires_at?: number | null
  grant?: unknown
  read_only?: boolean
  recorded?: boolean
}

type Binding = {
  account: string
  bound: Map<string, string>
  host: string
  name: string
}

type HandExecutor = Remote.Executor<WebSocket>

type Watch = {
  cursor: number
  live?: boolean
  watch: string
}

type Watcher = {
  descriptor: SessionDescriptor
  scope: string
  state: Watch
}

const decoder = new TextDecoder()

const encoder = new TextEncoder()

const gateSlotSpan = 4294967296n

const handReplaced = 'another hand attached under this name'

const handTag = 'hand'

const invalidHand =
  'hand names are 1 to 48 lowercase letters, digits, _ or -, starting with a letter or digit; pass --name'

const ownerScope = 'owner'

function uuidv7(now = Date.now()): string {
  const bytes = new Uint8Array(16)
  crypto.getRandomValues(bytes)
  const ms = BigInt(now)
  bytes[0] = Number((ms >> 40n) & 0xffn)
  bytes[1] = Number((ms >> 32n) & 0xffn)
  bytes[2] = Number((ms >> 24n) & 0xffn)
  bytes[3] = Number((ms >> 16n) & 0xffn)
  bytes[4] = Number((ms >> 8n) & 0xffn)
  bytes[5] = Number(ms & 0xffn)
  bytes[6] = (bytes[6]! & 0x0f) | 0x70
  bytes[8] = (bytes[8]! & 0x3f) | 0x80
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

const tooLarge = "request exceeds the session's storage limit"

const watchTag = 'watch'

const optionalTables = {
  hand_requests: [
    'CREATE TABLE IF NOT EXISTS hand_requests (hand TEXT NOT NULL, runtime TEXT NOT NULL, id INTEGER NOT NULL, scope TEXT NOT NULL, session_id TEXT NOT NULL, call_id TEXT NOT NULL, deadline INTEGER NOT NULL, reply TEXT, replied INTEGER, PRIMARY KEY (hand, runtime, id)) WITHOUT ROWID',
    'CREATE INDEX IF NOT EXISTS hand_request_calls ON hand_requests (session_id, call_id)',
  ],
  hand_sockets: [
    'CREATE TABLE IF NOT EXISTS hand_sockets (connection TEXT PRIMARY KEY, scope TEXT NOT NULL, hand TEXT NOT NULL, catalog TEXT NOT NULL, descriptor TEXT NOT NULL DEFAULT "") WITHOUT ROWID',
  ],
  hand_updates: [
    'CREATE TABLE IF NOT EXISTS hand_updates (hand TEXT NOT NULL, runtime TEXT NOT NULL, id INTEGER NOT NULL, seq INTEGER NOT NULL, frame TEXT NOT NULL, PRIMARY KEY (hand, runtime, id, seq)) WITHOUT ROWID',
  ],
  pending_steers: [
    'CREATE TABLE IF NOT EXISTS pending_steers (id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, request_id TEXT NOT NULL, prompt TEXT NOT NULL, created_at INTEGER NOT NULL)',
  ],
  pending_turns: [Lease.pendingTurnsTable],
  subagent_directories: [
    'CREATE TABLE IF NOT EXISTS subagent_directories (scope TEXT PRIMARY KEY, body TEXT NOT NULL) WITHOUT ROWID',
  ],
  watch_sockets: [
    'CREATE TABLE IF NOT EXISTS watch_sockets (id TEXT PRIMARY KEY, scope TEXT NOT NULL, descriptor TEXT NOT NULL) WITHOUT ROWID',
  ],
} as const

type OptionalTable = keyof typeof optionalTables

function handName(value: unknown): value is string {
  return typeof value === 'string' && Executor.idPattern.test(value)
}

function handRequestKey(hand: string, runtime: string, id: number): string {
  return `${hand}\0${runtime}\0${id}`
}

function runtimeOf(catalog: string | undefined): string | undefined {
  if (!catalog) return undefined
  try {
    const parsed = JSON.parse(catalog) as { runtime_id?: unknown }
    return typeof parsed.runtime_id === 'string' && parsed.runtime_id
      ? parsed.runtime_id
      : undefined
  } catch {
    return undefined
  }
}

function advertisedNameOf(catalog: string | undefined): string | undefined {
  if (!catalog) return undefined
  try {
    const parsed = JSON.parse(catalog) as { hand?: unknown; name?: unknown }
    const candidate = typeof parsed.name === 'string' ? parsed.name : parsed.hand
    return typeof candidate === 'string' && handName(candidate) ? candidate : undefined
  } catch {
    return undefined
  }
}

function requestedYield(operation: unknown): number {
  const value = (operation as { yield_time_ms?: unknown } | null)?.yield_time_ms
  return typeof value === 'number' && Number.isFinite(value) && value > 0
    ? Math.min(value, 600_000)
    : 0
}

function resetAfterDelete(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /deleted|reset|abort/i.test(message)
}

function sessionKey(options: Pick<Binding, 'account' | 'name'>): string {
  return JSON.stringify([options.account, options.name])
}

function bindingCache(env: Env, options: Binding): Request | undefined {
  if (!env.SESSION_POOL || !env.SESSION_POOL_BINDING_CACHE_S) return undefined
  return new Request(
    `https://${options.host}/_nanocode/session-pool/${encodeURIComponent(sessionKey(options))}`,
  )
}

async function boundSession(env: Env, options: Binding): Promise<string | undefined> {
  const key = sessionKey(options)
  const hit = options.bound.get(key)
  if (hit) {
    options.bound.delete(key)
    options.bound.set(key, hit)
    return hit
  }
  const shared = bindingCache(env, options)
  if (!shared) return undefined
  const cached = await caches.default.match(shared)
  const id = cached ? await cached.text() : undefined
  if (id) remember(env, options, { id, shared: undefined })
  return id
}

function remember(
  env: Env,
  options: Binding,
  value: { id: string; shared: Request | undefined },
): void {
  const key = sessionKey(options)
  options.bound.delete(key)
  options.bound.set(key, value.id)
  const cap = env.SESSION_POOL_CACHED_NAMES ? Number(env.SESSION_POOL_CACHED_NAMES) : 1024
  while (options.bound.size > cap) options.bound.delete(options.bound.keys().next().value!)
  if (value.shared && env.SESSION_POOL_BINDING_CACHE_S) {
    const ttl = Number(env.SESSION_POOL_BINDING_CACHE_S)
    void caches.default
      .put(
        value.shared,
        new Response(value.id, { headers: { 'cache-control': `public, max-age=${ttl}` } }),
      )
      .catch(() => undefined)
  }
}

async function sessionObject(env: Env, options: Binding): Promise<DurableObjectStub> {
  const id = await (async () => {
    if (!env.SESSION_POOL) return env.SESSIONS.idFromName(sessionKey(options))
    const cached = await boundSession(env, options)
    if (cached) return env.SESSIONS.idFromString(cached)

    const resolved = await Pool.resolve(env.SESSION_POOL, {
      key: sessionKey(options),
      locationHint: env.SESSION_LOCATION_HINT,
    })
    remember(env, options, { id: resolved, shared: bindingCache(env, options) })
    return env.SESSIONS.idFromString(resolved)
  })()
  return env.SESSIONS.get(id, { locationHint: env.SESSION_LOCATION_HINT })
}

async function sessionFetch(
  env: Env,
  options: Binding & { request: Request },
): Promise<{ resolved: number; response: Response; route: 'object' | 'pool' }> {
  const started = performance.now()
  const pool = env.SESSION_POOL
  if (!pool || options.request.headers.has('upgrade')) {
    const session = await sessionObject(env, options)
    const resolved = performance.now() - started
    return { resolved, response: await session.fetch(options.request), route: 'object' }
  }

  const cached = await boundSession(env, options)
  const resolved = performance.now() - started
  if (cached)
    return {
      resolved,
      response: await env.SESSIONS.get(env.SESSIONS.idFromString(cached), {
        locationHint: env.SESSION_LOCATION_HINT,
      }).fetch(options.request),
      route: 'object',
    }

  options.request.headers.set(Pool.sentHeader, String(Date.now()))
  const forwarded = await Pool.forward(pool, {
    key: sessionKey(options),
    locationHint: env.SESSION_LOCATION_HINT,
    request: options.request,
  })
  const id = forwarded.headers.get(Pool.objectHeader)
  if (!id) throw new Error(`the session pool answered without ${Pool.objectHeader}`)
  remember(env, options, { id, shared: bindingCache(env, options) })
  const headers = new Headers(forwarded.headers)
  headers.delete(Pool.objectHeader)
  headers.delete(Pool.returnedHeader)
  headers.append(
    'server-timing',
    `pool_out;dur=${Date.now() - Number(forwarded.headers.get(Pool.returnedHeader))}`,
  )
  return {
    resolved,
    response: new Response(forwarded.body, {
      headers,
      status: forwarded.status,
      statusText: forwarded.statusText,
    }),
    route: 'pool',
  }
}

function toBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value
  if (value instanceof ArrayBuffer) return new Uint8Array(value)
  throw new Error('expected blob bytes from SQLite')
}

function gateCheckSigned(body: Uint8Array): string {
  if (body.length < 8) throw new Error('a gate body is shorter than its check word')
  const view = new DataView(body.buffer, body.byteOffset + body.byteLength - 8, 8)
  return BigInt.asIntN(64, view.getBigUint64(0, true)).toString()
}

export function create<E extends Env>(options: create.Options<E>): create.ReturnType<E> {
  const valueLimit = options.valueLimit ?? Sql.valueLimitBytes
  const runner = AppRunner.create<E>({ app: options, valueLimit })
  const plans = runner.plans
  const egress = (env: E): PrivateBinding =>
    plans ? plans.egress(env as E & Plans.Env) : options.egress(env)
  const bound = new Map<string, string>()

  class AgentSession extends DurableObject<E> implements AppRunner.AgentSessionStub {
    private activeCache = new Map<string, { allowed: boolean; at: number }>()
    private readonly blobs: Blobs.Blobs
    private readonly cancelled = new Set<string>()
    private readonly checkpoints: Checkpoints.Checkpoints
    private readonly connections = new Map<
      string,
      { executor: HandExecutor; hand: string; runtime: string | undefined }
    >()
    private crash: number | undefined
    private readonly counts = {
      alarms: 0,
      events_written: 0,
      requests: 0,
      rpcs: 0,
    }
    private alarmAt: number | null | undefined = undefined
    private alarmIdle = false
    private deleted = false
    private readonly eventHub: EventHub.EventHub
    private readonly handAuthority = new Map<string, SessionDescriptor>()
    private readonly handChecks = new Map<string, { allowed: boolean; at: number }>()
    private readonly handRequested = new Map<string, number>()
    private handRequestsPruned = 0
    private readonly handSockets = new Map<WebSocket, HandExecutor>()
    private readonly handUpdates = new Map<string, { bytes: number; frames: string[] }>()
    private handVersion = 0
    private inAlarm = false
    private lastActivity: number | null = null
    private readonly hands = new Map<
      string,
      Map<string, { connection: string; executor: HandExecutor; ready: boolean }>
    >()
    private readonly heldCatalogs = new Map<string, { definitions: string; holders: number }>()
    private readonly metadata: Metadata.Metadata
    private sseWatchers = 0
    private readonly store: Sql.Host
    private readonly tables: Set<string>
    private readonly watchSockets = new Map<WebSocket, Watcher>()

    constructor(ctx: DurableObjectState, env: E) {
      super(ctx, env)
      this.checkpoints = Checkpoints.create(ctx.storage, { valueLimit })
      this.store = this.checkpoints
      this.metadata = Metadata.create(ctx.storage)
      this.tables = new Set(
        ctx.storage.sql
          .exec<{ name: string }>("SELECT name FROM sqlite_schema WHERE type = 'table'")
          .toArray()
          .map((row) => row.name),
      )
      if (!this.tables.has('metadata')) {
        ctx.storage.transactionSync(() => {
          ctx.storage.sql.exec(
            'CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID',
          )
          this.metadata.insert('schema', '1')
        })
        this.tables.add('metadata')
      } else if (this.metadata.get('schema') !== '1') {
        ctx.storage.transactionSync(() => {
          for (const legacy of ['scoped_events', 'scoped_request_events', 'grant_fences']) {
            if (this.tables.has(legacy)) {
              ctx.storage.sql.exec(`DROP TABLE IF EXISTS ${legacy}`)
              this.tables.delete(legacy)
            }
          }
          if (this.tables.has('blobs')) {
            Blobs.migrate(ctx.storage)
            this.tables.delete('blobs')
            this.tables.add('blob_parts')
          }
          this.metadata.set('schema', '1')
        })
      }
      this.blobs = Blobs.create(ctx.storage, { partBytes: valueLimit })
      this.eventHub = EventHub.create(
        () => policy(env.EVENT_PAGE_SIZE, 'EVENT_PAGE_SIZE'),
        () => policy(env.EVENT_TAIL_BYTES, 'EVENT_TAIL_BYTES'),
      )
      ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
      this.restoreHands()
      this.restoreWatchers()
    }

    async ackSteers(request: {
      epoch: number
      ids: readonly number[]
    }): Promise<Lease.Stale | { kind: 'acked' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        if (this.tables.has('pending_steers') && request.ids.length > 0) {
          for (const id of request.ids)
            this.ctx.storage.sql.exec('DELETE FROM pending_steers WHERE id = ?', id)
        }
        return { kind: 'acked' }
      })
    }

    override async alarm(): Promise<void> {
      if (this.deleted) return
      this.counts.alarms++
      const wasIdle = this.alarmIdle
      this.alarmAt = null
      this.alarmIdle = false
      const idleMs = this.idleMs()
      if (wasIdle && idleMs !== null && this.lastActivity !== null) {
        const due = this.lastActivity + idleMs
        if (due > Date.now()) {
          this.alarmAt = due
          this.alarmIdle = true
          await this.ctx.storage.setAlarm(due)
          return
        }
      }
      this.inAlarm = true
      try {
        await this.recover()
      } finally {
        this.inAlarm = false
      }
    }

    private async recover(): Promise<void> {
      const authorityRaw = this.metadata.get('authority')
      if (!authorityRaw) return
      let authority: { account_id: string; session_name: string }
      try {
        authority = JSON.parse(authorityRaw) as { account_id: string; session_name: string }
      } catch {
        return
      }
      const descriptor: SessionDescriptor = {
        account_id: authority.account_id,
        session_id: this.metadata.get('session_id') ?? '',
        session_name: authority.session_name,
        subscription: this.env.MODEL_AUTH === 'subscription',
      }
      let state: 'busy' | 'done' = 'done'
      try {
        state = await runner.resumeSession(this.env, {
          account: authority.account_id,
          descriptor,
          name: authority.session_name,
          scope: ownerScope,
          stub: this,
        })
        if (state === 'busy') {
          const recoveryMs = policy(this.env.RECOVERY_DELAY_MS, 'RECOVERY_DELAY_MS')
          await this.writeAlarm(Date.now() + recoveryMs)
        }
      } finally {
        if (state !== 'busy') await runner.evict(authority.account_id, authority.session_name)
      }
    }

    private idleMs(): number | null {
      if (!options.gateSnapshots || this.env.GATE_SNAPSHOT_IDLE_MS === undefined) return null
      return policy(this.env.GATE_SNAPSHOT_IDLE_MS, 'GATE_SNAPSHOT_IDLE_MS')
    }

    // Arms the idle alarm once per busy period. It never moves an alarm that is already set, so
    // a recovery alarm keeps its earlier time, and when the idle alarm fires early because the
    // session stayed busy, alarm() re-arms it once from the last write. Each setAlarm is billed
    // as a row written.
    private async armIdle(): Promise<void> {
      const idleMs = this.idleMs()
      if (idleMs === null || this.inAlarm || this.alarmIdle) return
      if (this.alarmAt === undefined) {
        const stored = await this.ctx.storage.getAlarm()
        if (this.alarmAt === undefined) this.alarmAt = stored
      }
      if (this.alarmAt !== null || this.alarmIdle) return
      this.alarmAt = Date.now() + idleMs
      this.alarmIdle = true
      await this.ctx.storage.setAlarm(this.alarmAt)
    }

    // A finished turn drops its recovery alarm. With idle snapshots on, the alarm is kept as the
    // idle alarm instead, which costs the same one row as deleting it.
    private async releaseAlarm(): Promise<void> {
      const idleMs = this.idleMs()
      if (idleMs !== null && !this.inAlarm) {
        if (this.alarmIdle) return
        this.alarmAt = Date.now() + idleMs
        this.alarmIdle = true
        await this.ctx.storage.setAlarm(this.alarmAt)
        return
      }
      if (this.alarmAt === null) return
      this.alarmAt = null
      this.alarmIdle = false
      await this.ctx.storage.deleteAlarm()
    }

    private async writeAlarm(at: number): Promise<void> {
      this.alarmAt = at
      this.alarmIdle = false
      await this.ctx.storage.setAlarm(at)
    }

    async begin(request: Lease.BeginRequest): Promise<Lease.Begun> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const leased = this.metadata.transaction(() => {
        const currentEpoch = Lease.current(this.metadata)
        const epoch =
          request.reuse_epoch !== undefined &&
          request.reuse_epoch === currentEpoch &&
          currentEpoch > 0
            ? currentEpoch
            : Lease.take(this.metadata)
        const sessionId = this.sessionId(request.scope)
        return { epoch, session_id: sessionId }
      })
      const sessionDate = this.metadata.get(this.dateKey(request.scope))
      return {
        attached_hands: this.attachedHands(request.scope),
        epoch: leased.epoch,
        has_gates: this.hasRows('mws_gate'),
        has_legacy_log: this.hasRows('nanocode_log'),
        kind: 'leased',
        metadata: {
          ...Lease.bound(this.metadata, request),
          ...(this.metadata.get('gatestore_migrated') === '1' ? { gatestore_migrated: '1' } : {}),
        },
        marked: this.tables.has('nanocode_gatelog_migrated'),
        migrated: this.logMigrated(request.scope),
        migrating: this.metadata.get('migrating_to_gatelog') === '1',
        pending_turns: this.pendingTurns(request.scope),
        recorded: this.metadata.get('recorded') === '1',
        session_date: sessionDate,
        session_id: leased.session_id,
        sideband: this.sideband(request.scope),
        value_limit: valueLimit,
      }
    }

    async blobGet(request: Lease.get.Request): Promise<Lease.get.ReturnType> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return Lease.get(this.blobs, {
        ...request,
        metadata: this.metadata,
        storage: this.ctx.storage,
      })
    }

    async blobPut(request: Lease.put.Request): Promise<Lease.put.ReturnType> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return Lease.put(this.blobs, {
        ...request,
        metadata: this.metadata,
        storage: this.ctx.storage,
      })
    }

    async cancelTurn(request: Lease.CancelRequest): Promise<Lease.CancelResult> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      this.cancelled.add(request.request_id)
      return { cancelled: false, running: true }
    }

    async clearCancelled(request: {
      epoch: number
      request_id: string
    }): Promise<Lease.Stale | { kind: 'cleared' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.cancelled.delete(request.request_id)
      return { kind: 'cleared' }
    }

    async clearPartialGates(request: {
      epoch: number
    }): Promise<Lease.Stale | { kind: 'cleared' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        for (const table of ['mws_gate', 'mws_root', 'mws_spill', 'mws_template']) {
          if (this.tables.has(table)) this.ctx.storage.sql.exec(`DELETE FROM ${table}`)
        }
        if (this.tables.has('nanocode_gatelog_migrated')) {
          this.ctx.storage.sql.exec('DROP TABLE nanocode_gatelog_migrated')
          this.tables.delete('nanocode_gatelog_migrated')
        }
        return { kind: 'cleared' }
      })
    }

    async deliverEvents(
      request: Lease.DeliverEventsRequest,
    ): Promise<Lease.Stale | { kind: 'delivered'; watched: boolean }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      if (request.published?.length)
        this.published(request.scope, request.published, request.published_bytes ?? [])
      if (request.live?.length) this.lived(request.scope, request.live)
      return { kind: 'delivered', watched: this.isWatched() }
    }

    async enqueueSteer(
      request: Lease.SteerRequest,
    ): Promise<{ accepted: boolean; id?: number; running: boolean }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch <= 0) return { accepted: false, running: false }
      const id = this.ctx.storage.transactionSync(() => {
        this.ensureTable('pending_steers')
        this.ctx.storage.sql.exec(
          'INSERT INTO pending_steers (scope, request_id, prompt, created_at) VALUES (?, ?, ?, ?)',
          request.scope,
          request.request_id,
          request.prompt,
          Date.now(),
        )
        const row = this.ctx.storage.sql
          .exec<{ id: number }>('SELECT last_insert_rowid() AS id')
          .one()
        return Number(row.id)
      })
      return { accepted: true, id, running: true }
    }

    async enqueueTurn(request: {
      alarm_ms: number
      bind?: Record<string, string> | undefined
      epoch: number
      input: string
      request_id: string
      scope: string
    }): Promise<Lease.Stale | { kind: 'queued' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const stored = this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' as const }
        if (request.bind) {
          for (const [key, value] of Object.entries(request.bind)) this.metadata.insert(key, value)
        }
        this.ensureTable('pending_turns')
        this.ctx.storage.sql.exec(
          'INSERT OR IGNORE INTO pending_turns (scope, request_id, input, created_at) VALUES (?, ?, ?, ?)',
          request.scope,
          request.request_id,
          request.input,
          Date.now(),
        )
        return { kind: 'queued' as const }
      })
      if (stored.kind === 'queued') await this.writeAlarm(Date.now() + request.alarm_ms)
      return stored
    }

    async exportGateLog(request: {
      epoch: number
      scope: string
    }): Promise<Lease.Stale | { data: Lease.ExportedGateLog | null; kind: 'exported' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        if (!this.tables.has('mws_root') || !this.tables.has('mws_gate'))
          return { data: null, kind: 'exported' }
        const sessionId = this.metadata.get(this.sessionKey(request.scope))
        const rootRow = sessionId
          ? this.ctx.storage.sql
              .exec(
                'SELECT CAST(session AS TEXT), CAST(slot AS TEXT), CAST(root AS TEXT), id FROM mws_root WHERE id = ?1 LIMIT 1',
                sessionId,
              )
              .raw()
              .next()
          : this.ctx.storage.sql
              .exec(
                'SELECT CAST(session AS TEXT), CAST(slot AS TEXT), CAST(root AS TEXT), id FROM mws_root LIMIT 1',
              )
              .raw()
              .next()
        if (rootRow.done || !rootRow.value) return { data: null, kind: 'exported' }
        const sessionSigned = BigInt(String(rootRow.value[0]))
        const slot = BigInt(String(rootRow.value[1]))
        const root = Number(rootRow.value[2])
        const id = String(rootRow.value[3])
        const lower = slot * gateSlotSpan
        const upper = (slot + 1n) * gateSlotSpan

        const gates: Lease.ExportedGate[] = []
        for (const row of this.ctx.storage.sql
          .exec(
            'SELECT CAST(id - CAST(?1 AS INTEGER) AS TEXT), body, chunks FROM mws_gate WHERE id >= CAST(?1 AS INTEGER) AND id < CAST(?2 AS INTEGER) ORDER BY id',
            lower.toString(),
            upper.toString(),
          )
          .raw()) {
          const seq = Number(row[0])
          const body = toBytes(row[1])
          const chunks = row[2] === null || row[2] === undefined ? null : toBytes(row[2])
          gates.push({ body, check_word: gateCheckSigned(body), chunks, seq })
        }

        const spills: Lease.ExportedSpill[] = []
        if (this.tables.has('mws_spill')) {
          for (const row of this.ctx.storage.sql
            .exec(
              'SELECT CAST(gate - CAST(?1 AS INTEGER) AS TEXT), piece, body FROM mws_spill WHERE gate >= CAST(?1 AS INTEGER) AND gate < CAST(?2 AS INTEGER) ORDER BY gate, piece',
              lower.toString(),
              upper.toString(),
            )
            .raw()) {
            spills.push({
              body: toBytes(row[2]),
              piece: Number(row[1]),
              seq: Number(row[0]),
            })
          }
        }

        const templates: Lease.ExportedTemplate[] = []
        if (this.tables.has('mws_template')) {
          for (const row of this.ctx.storage.sql
            .exec('SELECT digest, body FROM mws_template')
            .raw()) {
            templates.push({
              body: toBytes(row[1]),
              digest: toBytes(row[0]),
            })
          }
        }

        return {
          data: {
            gates,
            root,
            session_id: id,
            session_key: BigInt.asUintN(64, sessionSigned).toString(),
            spills,
            templates,
          },
          kind: 'exported',
        }
      })
    }

    override async fetch(request: Request): Promise<Response> {
      this.counts.requests++
      const started = performance.now()
      const response = await this.serve(request)
      if (response.webSocket || response.status === 101) return response
      const headers = new Headers(response.headers)
      headers.append('server-timing', `session;dur=${Math.round(performance.now() - started)}`)
      headers.set(Pool.returnedHeader, String(Date.now()))
      return new Response(response.body, {
        headers,
        status: response.status,
        statusText: response.statusText,
      })
    }

    async handAllowed(request: {
      connection: string
      epoch: number
    }): Promise<Lease.Stale | { allowed: boolean; kind: 'checked' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      const descriptor = this.handAuthority.get(request.connection)
      if (!descriptor) return { allowed: true, kind: 'checked' }
      return { allowed: await this.allowed(descriptor), kind: 'checked' }
    }

    async handCancel(request: {
      epoch: number
      id: number
    }): Promise<Lease.Stale | { kind: 'cancelled' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      for (const entry of this.connections.values()) entry.executor.cancel(request.id)
      return { kind: 'cancelled' }
    }

    async handExecute(request: Lease.HandExecuteRequest): Promise<Lease.HandExecuteResult> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      const entry = this.connections.get(request.connection)
      if (!entry) return { error: 'hand is not connected', kind: 'refused' }
      try {
        const value = await entry.executor.execute(request.request, request.id)
        return { kind: 'result', value }
      } catch (error) {
        return { error: error instanceof Error ? error.message : String(error), kind: 'refused' }
      }
    }

    async handList(request: {
      scope: string
    }): Promise<{ hands: Lease.AttachedHand[]; version: number }> {
      this.counts.rpcs++
      return { hands: this.attachedHands(request.scope), version: this.handVersion }
    }

    async handRecord(request: {
      connection: string
      epoch: number
      request: Contracts.RemoteRequest
      scope: string
    }): Promise<Lease.Stale | { kind: 'recorded' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.recordHandRequests(request.scope, request.connection, request.request)
      return { kind: 'recorded' }
    }

    async takeCrash(): Promise<number | null> {
      const crash = this.crash
      this.crash = undefined
      return options.chaos && crash !== undefined ? crash : null
    }

    async handRecover(request: {
      call_id?: unknown
      epoch: number
      session_id?: unknown
    }): Promise<Lease.Stale | { frame: string | null; kind: 'recovered' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      if (
        !this.tables.has('hand_requests') ||
        typeof request.session_id !== 'string' ||
        typeof request.call_id !== 'string'
      )
        return { frame: null, kind: 'recovered' }
      const row = this.ctx.storage.sql
        .exec<{ hand: string; id: number; reply: string | null; runtime: string }>(
          'SELECT hand, runtime, id, reply FROM hand_requests WHERE session_id = ? AND call_id = ? LIMIT 1',
          request.session_id,
          request.call_id,
        )
        .toArray()[0]
      if (!row?.reply) return { frame: null, kind: 'recovered' }
      const updates = this.tables.has('hand_updates')
        ? this.ctx.storage.sql
            .exec<{ frame: string }>(
              'SELECT frame FROM hand_updates WHERE hand = ? AND runtime = ? AND id = ? ORDER BY seq',
              row.hand,
              row.runtime,
              row.id,
            )
            .toArray()
            .map((entry) => entry.frame)
        : []
      return { frame: Replies.complete(row.reply, updates), kind: 'recovered' }
    }

    async handoffBody(_dispatch: string): Promise<Uint8Array | null> {
      return null
    }

    async handoffDeliver(_part: Handoff.Part): Promise<Handoff.Receipt> {
      return 'dropped'
    }

    async markGateStoreMigrated(request: {
      epoch: number
      session_id: string
    }): Promise<Lease.Stale | { kind: 'marked' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        this.metadata.set('gatestore_migrated', '1')
        this.metadata.set('gatestore_session_id', request.session_id)
        return { kind: 'marked' }
      })
    }

    async markRecorded(request: { epoch: number }): Promise<Lease.Stale | { kind: 'recorded' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        this.metadata.set('recorded', '1')
        return { kind: 'recorded' }
      })
    }

    async readMeta(request: { scope: string }): Promise<AppRunner.ReadMeta> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.describeRead(request)
    }

    /**
     * readMeta plus, in the same call, the gate log reads a read-only runtime makes when it
     * opens (Lease.readAhead), so a GET that opens one costs this one object request. It skips
     * them when no read-only open follows: no gate log, a turn log not yet moved onto it, or the
     * request id still queued in pending_turns.
     */
    async readOpen(request: {
      request_id?: string | undefined
      scope: string
    }): Promise<AppRunner.ReadMeta> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const meta = this.describeRead({ scope: request.scope })
      if (
        !meta.has_gates ||
        (meta.has_legacy_log && !meta.migrated) ||
        meta.session_id === undefined ||
        meta.pending_turns.some((turn) => turn.request_id === request.request_id)
      )
        return meta
      return {
        ...meta,
        read_ahead: Lease.readAhead(this.store, {
          session_id: meta.session_id,
          tables: this.tables,
        }),
      }
    }

    private describeRead(request: { scope: string }): AppRunner.ReadMeta {
      return {
        attached_hands: this.attachedHands(request.scope),
        has_gates: this.hasRows('mws_gate'),
        has_legacy_log: this.hasRows('nanocode_log'),
        metadata: {
          ...Lease.bound(this.metadata, request),
          ...(this.metadata.get('gatestore_migrated') === '1' ? { gatestore_migrated: '1' } : {}),
        },
        migrated: this.logMigrated(request.scope),
        migrating: this.metadata.get('migrating_to_gatelog') === '1',
        pending_turns: this.pendingTurns(request.scope),
        recorded: this.metadata.get('recorded') === '1',
        session_date: this.metadata.get(this.dateKey(request.scope)),
        session_id: this.metadata.get(this.sessionKey(request.scope)),
        value_limit: valueLimit,
        watched: this.isWatched(),
      }
    }

    async saveSubagentDirectory(request: {
      body: string
      epoch: number
      scope: string
    }): Promise<Lease.Stale | { kind: 'saved' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        this.ensureTable('subagent_directories')
        this.ctx.storage.sql.exec(
          'INSERT INTO subagent_directories (scope, body) VALUES (?, ?) ON CONFLICT(scope) DO UPDATE SET body = excluded.body',
          request.scope,
          request.body,
        )
        return { kind: 'saved' }
      })
    }

    async setAlarm(request: {
      delay_ms: number | null
      epoch: number
    }): Promise<Lease.Stale | { kind: 'set' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      if (request.delay_ms === null) await this.releaseAlarm()
      else await this.writeAlarm(Date.now() + request.delay_ms)
      return { kind: 'set' }
    }

    async setMigrating(request: {
      active: boolean
      epoch: number
    }): Promise<Lease.Stale | { kind: 'updated' }> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        if (request.active) this.metadata.set('migrating_to_gatelog', '1')
        else this.metadata.delete('migrating_to_gatelog')
        return { kind: 'updated' }
      })
    }

    async sqlRead(request: Lease.read.Request): Promise<Lease.read.ReturnType> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      return Lease.read(this.store, request)
    }

    async sqlTransaction(
      request: Lease.transaction.Request,
    ): Promise<Lease.transaction.ReturnType> {
      if (this.deleted) throw new Error('session deleted')
      this.counts.rpcs++
      const result = Lease.transaction(this.store, { ...request, metadata: this.metadata })
      if (result.kind === 'rows') {
        if (request.access !== 'read') {
          for (const statement of request.statements) {
            const sql = statement[0]
            if (typeof sql !== 'string') continue
            if (sql.includes('mws_gate_bce3756')) this.tables.add('mws_gate_bce3756')
            if (sql.includes('mws_root_bce3756')) this.tables.add('mws_root_bce3756')
            if (sql.includes('mws_spill_bce3756')) this.tables.add('mws_spill_bce3756')
            if (sql.includes('mws_gate')) this.tables.add('mws_gate')
            if (sql.includes('mws_root')) this.tables.add('mws_root')
            if (sql.includes('mws_spill')) this.tables.add('mws_spill')
            if (sql.includes('mws_template')) this.tables.add('mws_template')
            if (sql.includes('nanocode_gatelog_migrated'))
              this.tables.add('nanocode_gatelog_migrated')
            if (sql.includes('nanocode_log')) this.tables.add('nanocode_log')
            if (sql.includes('pending_turns')) this.tables.add('pending_turns')
          }
          if (request.clear_pending_turn !== undefined && this.tables.has('pending_turns')) {
            this.ctx.storage.sql.exec(
              'DELETE FROM pending_turns WHERE request_id = ?',
              request.clear_pending_turn,
            )
          }
          if (request.alarm_ms === null) void this.releaseAlarm().catch(() => undefined)
          else if (request.alarm_ms !== undefined)
            void this.writeAlarm(Date.now() + request.alarm_ms).catch(() => undefined)
          if (!this.inAlarm) {
            this.lastActivity = Date.now()
            if (request.alarm_ms === undefined) void this.armIdle().catch(() => undefined)
          }
        }
        return {
          kind: 'rows',
          rows: result.rows,
          sideband: this.sideband(ownerScope),
        }
      }
      return result
    }

    async subagentDirectory(request: { scope: string }): Promise<string | null> {
      this.counts.rpcs++
      if (!this.tables.has('subagent_directories')) return null
      const row = this.ctx.storage.sql
        .exec<{ body: string }>(
          'SELECT body FROM subagent_directories WHERE scope = ?',
          request.scope,
        )
        .toArray()[0]
      return row?.body ?? null
    }

    override async webSocketClose(socket: WebSocket, code: number, reason: string): Promise<void> {
      const executor = this.handSockets.get(socket)
      if (executor) {
        if (code === Remote.handLeft) executor.disconnected(reason)
        else executor.park()
        this.handSockets.delete(socket)
      }
      this.forgetWatcher(socket)
      try {
        socket.close(code, reason)
      } catch {}
    }

    override async webSocketError(socket: WebSocket): Promise<void> {
      const executor = this.handSockets.get(socket)
      if (executor) {
        executor.park()
        this.handSockets.delete(socket)
      }
      this.forgetWatcher(socket)
    }

    override async webSocketMessage(
      socket: WebSocket,
      message: string | ArrayBuffer,
    ): Promise<void> {
      if (this.handSockets.has(socket)) {
        this.handFrame(socket, message)
        return
      }
      if (this.ctx.getTags(socket).includes(watchTag)) {
        await this.watcherMessage(socket, message)
        return
      }
      try {
        socket.close(1011, 'unexpected websocket message')
      } catch {}
    }

    private async allowed(descriptor: SessionDescriptor): Promise<boolean> {
      if (descriptor.expires_at !== undefined && descriptor.expires_at <= Date.now()) return false
      if (!options.active) return true
      const cacheKey = JSON.stringify([descriptor.account_id, descriptor.grant ?? null])
      const ttl = options.activeCacheMs ?? 30_000
      const hit = this.activeCache.get(cacheKey)
      if (hit && Date.now() - hit.at < ttl) return hit.allowed
      const allowed = await options.active(descriptor.account_id, descriptor.grant, this.env)
      this.activeCache.set(cacheKey, { allowed, at: Date.now() })
      return allowed
    }

    private attachHand(
      scope: string,
      requested: string | undefined,
      request: Request,
      descriptor: SessionDescriptor,
    ): Response {
      if (requested !== undefined && !handName(requested))
        return json({ error: 'invalid hand' }, 400)
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket')
        return json({ error: 'hands attach over WebSocket' }, 426)
      const accepted: Record<string, string> = Remote.bearerAccepted(request)
      const offered = request.headers.get(Remote.catalogHeader) ?? undefined
      const held = offered === undefined ? undefined : this.heldCatalogs.get(offered)
      if (held) accepted[Remote.catalogHeader] = offered!
      const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket]
      this.ctx.acceptWebSocket(server, [handTag])
      server.send(Remote.handAccepted)
      const executor = Remote.accept(
        server,
        this.handLimits(),
        held && { catalog_hash: offered!, definitions: held.definitions },
      )
      this.handSockets.set(server, executor)
      this.ctx.waitUntil(this.registerHand(scope, requested, executor, descriptor))
      return new Response(null, { headers: accepted, status: 101, webSocket: client })
    }

    private attachWatcher(
      scope: string,
      url: URL,
      request: Request,
      descriptor: SessionDescriptor,
    ): Response {
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket')
        return json({ error: 'socket requires WebSocket upgrade' }, 426)
      const after = Number(url.searchParams.get('after') ?? '0')
      if (!Number.isSafeInteger(after) || after < 0)
        return json({ error: 'invalid event cursor' }, 400)
      const live = url.searchParams.get('live') === '1'
      const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket]
      const watchId = crypto.randomUUID()
      const state: Watch = { cursor: after, ...(live ? { live: true } : {}), watch: watchId }
      this.ctx.acceptWebSocket(server, [watchTag])
      server.serializeAttachment(state)
      this.ensureTable('watch_sockets')
      this.ctx.storage.sql.exec(
        'INSERT INTO watch_sockets (id, scope, descriptor) VALUES (?, ?, ?)',
        watchId,
        scope,
        JSON.stringify(descriptor),
      )
      this.watchSockets.set(server, { descriptor, scope, state })
      return new Response(null, {
        headers: Remote.bearerAccepted(request),
        status: 101,
        webSocket: client,
      })
    }

    private attachedHands(scope: string): Lease.AttachedHand[] {
      const scoped = this.hands.get(scope)
      if (!scoped) return []
      const list: Lease.AttachedHand[] = []
      for (const [hand, entry] of scoped) {
        if (entry.ready) list.push({ connection: entry.connection, hand })
      }
      return list
    }

    private dateKey(scope: string): string {
      return scope === ownerScope ? 'session_date' : `session_date:${scope}`
    }

    private deliver(socket: WebSocket, state: Watch, event: Contracts.LoggedEvent): void {
      if (event.seq <= state.cursor) return
      try {
        socket.send(JSON.stringify({ event, type: 'event' }))
        state.cursor = event.seq
      } catch {
        this.forgetWatcher(socket)
      }
    }

    private async destroy(): Promise<Response> {
      this.deleted = true
      for (const socket of this.ctx.getWebSockets()) {
        try {
          socket.close(1001, 'session deleted')
        } catch {}
      }
      this.handSockets.clear()
      this.watchSockets.clear()
      this.hands.clear()
      this.connections.clear()
      this.alarmAt = null
      this.alarmIdle = false
      await this.ctx.storage.deleteAlarm()
      await this.ctx.storage.deleteAll()
      this.metadata.reset()
      this.tables.clear()
      return json({ deleted: true })
    }

    private detachHand(scope: string, hand: string, connection: string): void {
      const scoped = this.hands.get(scope)
      if (scoped?.get(hand)?.connection === connection) {
        scoped.delete(hand)
        this.handVersion++
      }
      this.connections.delete(connection)
      this.handAuthority.delete(connection)
      this.handChecks.delete(connection)
      if (this.tables.has('hand_sockets'))
        this.ctx.storage.sql.exec('DELETE FROM hand_sockets WHERE connection = ?', connection)
    }

    private ensureTable(name: OptionalTable): void {
      if (this.tables.has(name)) return
      for (const statement of optionalTables[name]) this.ctx.storage.sql.exec(statement)
      this.tables.add(name)
    }

    private forgetWatcher(socket: WebSocket): void {
      const watcher = this.watchSockets.get(socket)
      if (!watcher) return
      this.watchSockets.delete(socket)
      if (this.tables.has('watch_sockets'))
        this.ctx.storage.sql.exec('DELETE FROM watch_sockets WHERE id = ?', watcher.state.watch)
    }

    private handFrame(socket: WebSocket, message: string | ArrayBuffer): void {
      const executor = this.handSockets.get(socket)
      if (!executor) return
      const text = typeof message === 'string' ? message : decoder.decode(message)
      executor.receive(text)
      this.recordHandReply(socket, text)
    }

    private handLimits() {
      return {
        max_frame_bytes: policy(this.env.REMOTE_MAX_FRAME_BYTES, 'REMOTE_MAX_FRAME_BYTES'),
        resumes: true,
        timeout_ms: policy(this.env.REMOTE_TIMEOUT_MS, 'REMOTE_TIMEOUT_MS'),
      }
    }

    private hasRows(table: string): boolean {
      if (!this.tables.has(table)) return false
      const found = this.ctx.storage.sql.exec(`SELECT 1 FROM ${table} LIMIT 1`).raw().next()
      return !found.done
    }

    private indexHand(
      scope: string,
      hand: string,
      connection: string,
      executor: HandExecutor,
      ready: boolean,
    ): void {
      let scoped = this.hands.get(scope)
      if (!scoped) this.hands.set(scope, (scoped = new Map()))
      scoped.set(hand, { connection, executor, ready })
      this.connections.set(connection, { executor, hand, runtime: runtimeOf(executor.catalog) })
      this.handVersion++
      void executor.closed.then(() => this.detachHand(scope, hand, connection))
    }

    private isWatched(): boolean {
      return this.watchSockets.size > 0 || this.sseWatchers > 0
    }

    private lived(scope: string, events: Contracts.LoggedEvent[]): void {
      if (!events.length || this.deleted) return
      this.eventHub.live(events)
      for (const [socket, watcher] of this.watchSockets) {
        if (watcher.scope !== scope || !watcher.state.live) continue
        try {
          socket.send(JSON.stringify({ events, type: 'live' }))
        } catch {
          this.forgetWatcher(socket)
        }
      }
    }

    private logMigrated(scope: string): boolean {
      if (!this.tables.has('nanocode_gatelog_migrated')) return false
      if (!this.tables.has('nanocode_log')) return true
      return Boolean(
        this.ctx.storage.sql
          .exec(
            "SELECT NOT EXISTS (SELECT 1 FROM nanocode_log WHERE scope = ?1) OR EXISTS (SELECT 1 FROM nanocode_gatelog_migrated WHERE migrated_at = (SELECT 'log ' || max(seq) || ' ' || ?1 FROM nanocode_log WHERE scope = ?1))",
            scope,
          )
          .raw()
          .next().value?.[0],
      )
    }

    private pendingSteers(scope: string): Lease.PendingSteer[] {
      if (!this.tables.has('pending_steers')) return []
      return this.ctx.storage.sql
        .exec<{
          created_at: number
          id: number
          prompt: string
          request_id: string
          scope: string
        }>(
          'SELECT id, scope, request_id, prompt, created_at FROM pending_steers WHERE scope = ? ORDER BY id',
          scope,
        )
        .toArray()
        .map((row) => ({
          created_at: Number(row.created_at),
          id: Number(row.id),
          prompt: row.prompt,
          request_id: row.request_id,
          scope: row.scope,
        }))
    }

    private pendingTurns(scope: string): Lease.PendingTurn[] {
      if (!this.tables.has('pending_turns')) return []
      return this.ctx.storage.sql
        .exec<{ input: string; request_id: string; scope: string }>(
          'SELECT scope, request_id, input FROM pending_turns WHERE scope = ? ORDER BY created_at',
          scope,
        )
        .toArray()
    }

    private published(scope: string, events: Contracts.LoggedEvent[], bytes: number[]): void {
      if (!events.length || this.deleted) return
      this.counts.events_written += events.length
      this.eventHub.publish(events, bytes)
      for (const [socket, watcher] of this.watchSockets) {
        if (watcher.scope !== scope) continue
        const before = watcher.state.cursor
        for (const event of events) this.deliver(socket, watcher.state, event)
        if (watcher.state.cursor !== before) socket.serializeAttachment(watcher.state)
      }
    }

    private recordHandReply(socket: WebSocket, text: string): void {
      if (!this.tables.has('hand_requests')) return
      const attachment = socket.deserializeAttachment() as { connection?: string } | null
      const identity = attachment?.connection
        ? this.connections.get(attachment.connection)
        : undefined
      if (!identity?.runtime) return
      let parsed: { id?: unknown; type?: unknown }
      try {
        parsed = JSON.parse(text) as { id?: unknown; type?: unknown }
      } catch {
        return
      }
      if (typeof parsed.id !== 'number') return
      const key = handRequestKey(identity.hand, identity.runtime, parsed.id)
      if (parsed.type === 'update') {
        const entry = this.handUpdates.get(key) ?? { bytes: 0, frames: [] }
        const max = this.handLimits().max_frame_bytes
        if (entry.bytes + text.length <= max) {
          entry.bytes += text.length
          entry.frames.push(text)
          this.handUpdates.set(key, entry)
        }
        return
      }
      if (parsed.type === 'reply') {
        const updates = this.handUpdates.get(key)?.frames ?? []
        this.handUpdates.delete(key)
        this.ctx.storage.transactionSync(() => {
          this.ctx.storage.sql.exec(
            'UPDATE hand_requests SET reply = ?, replied = ? WHERE hand = ? AND runtime = ? AND id = ?',
            text,
            Date.now(),
            identity.hand,
            identity.runtime!,
            parsed.id as number,
          )
          if (updates.length > 0 && text.includes('"delivered":true')) {
            this.ensureTable('hand_updates')
            for (let seq = 0; seq < updates.length; seq++) {
              this.ctx.storage.sql.exec(
                'INSERT OR REPLACE INTO hand_updates (hand, runtime, id, seq, frame) VALUES (?, ?, ?, ?, ?)',
                identity.hand,
                identity.runtime!,
                parsed.id as number,
                seq,
                updates[seq]!,
              )
            }
          }
        })
      }
    }

    private recordHandRequests(
      scope: string,
      connection: string,
      request: Contracts.RemoteRequest,
    ): void {
      const identity = this.connections.get(connection)
      if (!identity?.runtime) return
      const refused = new Set(request.refused ?? [])
      const now = Date.now()
      const timeout = policy(this.env.REMOTE_TIMEOUT_MS, 'REMOTE_TIMEOUT_MS')
      const rows: { call_id: string; deadline: number; id: number; session_id: string }[] = []
      for (const [index, frame] of (request.frames ?? []).entries()) {
        if (refused.has(index) || !frame.includes('"type":"request"')) continue
        let parsed: { id?: unknown; operation?: Record<string, unknown>; type?: unknown }
        try {
          parsed = JSON.parse(frame) as {
            id?: unknown
            operation?: Record<string, unknown>
            type?: unknown
          }
        } catch {
          continue
        }
        const operation = parsed.operation && Object.values(parsed.operation)[0]
        const context = (
          operation as { context?: { call_id?: unknown; session_id?: unknown } } | undefined
        )?.context
        if (
          parsed.type !== 'request' ||
          typeof parsed.id !== 'number' ||
          typeof context?.session_id !== 'string' ||
          typeof context.call_id !== 'string'
        )
          continue
        rows.push({
          call_id: context.call_id,
          deadline: now + timeout + requestedYield(operation),
          id: parsed.id,
          session_id: context.session_id,
        })
      }
      const prune = now - this.handRequestsPruned >= timeout
      if (!rows.length && !prune) return
      this.ctx.storage.transactionSync(() => {
        this.ensureTable('hand_requests')
        this.ensureTable('hand_updates')
        for (const row of rows)
          this.ctx.storage.sql.exec(
            'INSERT OR REPLACE INTO hand_requests (hand, runtime, id, scope, session_id, call_id, deadline) VALUES (?, ?, ?, ?, ?, ?, ?)',
            identity.hand,
            identity.runtime!,
            row.id,
            scope,
            row.session_id,
            row.call_id,
            row.deadline,
          )
        if (!prune) return
        this.ctx.storage.sql.exec(
          'DELETE FROM hand_requests WHERE replied < ? OR deadline < ?',
          now - timeout,
          now - timeout,
        )
        this.ctx.storage.sql.exec(
          'DELETE FROM hand_updates WHERE NOT EXISTS (SELECT 1 FROM hand_requests WHERE hand_requests.hand = hand_updates.hand AND hand_requests.runtime = hand_updates.runtime AND hand_requests.id = hand_updates.id)',
        )
      })
      for (const row of rows) {
        const key = handRequestKey(identity.hand, identity.runtime, row.id)
        this.handRequested.set(key, row.deadline)
        this.handUpdates.set(key, { bytes: 0, frames: [] })
      }
      if (prune) this.handRequestsPruned = now
    }

    private async registerHand(
      scope: string,
      requested: string | undefined,
      executor: HandExecutor,
      descriptor: SessionDescriptor,
    ): Promise<void> {
      try {
        await executor.ready()
      } catch {
        this.handSockets.delete(executor.socket)
        return
      }
      const hand = requested ?? advertisedNameOf(executor.catalog)
      if (!hand || !handName(hand)) {
        this.handSockets.delete(executor.socket)
        executor.refuse(invalidHand)
        return
      }
      const runtimeId = runtimeOf(executor.catalog)
      const resumed = this.hands.get(scope)?.get(hand)
      if (
        resumed &&
        runtimeId !== undefined &&
        resumed.executor.failure === undefined &&
        runtimeOf(resumed.executor.catalog) === runtimeId
      ) {
        const earlier = resumed.executor.socket
        if (resumed.executor.rebind(executor.socket, executor.catalog!)) {
          this.handSockets.delete(earlier)
          this.handSockets.set(executor.socket, resumed.executor)
          executor.socket.serializeAttachment({ connection: resumed.connection })
          this.handAuthority.set(resumed.connection, descriptor)
          this.ctx.storage.sql.exec(
            'UPDATE hand_sockets SET descriptor = ? WHERE connection = ?',
            JSON.stringify(descriptor),
            resumed.connection,
          )
          if (earlier !== executor.socket) {
            try {
              earlier.close(1000, 'the hand reconnected')
            } catch {}
          }
          return
        }
      }
      const connection = `${hand}#${crypto.randomUUID()}`
      this.ensureTable('hand_sockets')
      this.ctx.storage.sql.exec(
        'INSERT INTO hand_sockets (connection, scope, hand, catalog, descriptor) VALUES (?, ?, ?, ?, ?)',
        connection,
        scope,
        hand,
        executor.catalog!,
        JSON.stringify(descriptor),
      )
      this.handAuthority.set(connection, descriptor)
      executor.socket.serializeAttachment({ connection })
      const previous = this.hands.get(scope)?.get(hand)
      this.indexHand(scope, hand, connection, executor, true)
      if (previous) {
        const previousRuntime = runtimeOf(previous.executor.catalog)
        if (previousRuntime && runtimeId && previousRuntime !== runtimeId)
          previous.executor.refuse(handReplaced)
        else await previous.executor.dispose()
      }
    }

    private restoreHands(): void {
      if (!this.tables.has('hand_sockets')) return
      const rows = new Map(
        this.ctx.storage.sql
          .exec<{
            catalog: string
            connection: string
            descriptor: string
            hand: string
            scope: string
          }>('SELECT connection, scope, hand, catalog, descriptor FROM hand_sockets')
          .toArray()
          .map((row) => [row.connection, row]),
      )
      const live = new Set<string>()
      for (const socket of this.ctx.getWebSockets(handTag)) {
        const attachment = socket.deserializeAttachment() as { connection?: string } | null
        const row = attachment?.connection ? rows.get(attachment.connection) : undefined
        if (!row) {
          try {
            socket.close(1011, 'hand registration was lost')
          } catch {}
          continue
        }
        live.add(row.connection)
        const executor = Remote.restore(socket, {
          catalog: row.catalog,
          policy: this.handLimits(),
        })
        this.handSockets.set(socket, executor)
        if (row.descriptor) {
          try {
            this.handAuthority.set(row.connection, JSON.parse(row.descriptor) as SessionDescriptor)
          } catch {}
        }
        this.indexHand(row.scope, row.hand, row.connection, executor, true)
      }
      for (const connection of rows.keys()) {
        if (!live.has(connection))
          this.ctx.storage.sql.exec('DELETE FROM hand_sockets WHERE connection = ?', connection)
      }
    }

    private restoreWatchers(): void {
      if (!this.tables.has('watch_sockets')) return
      const rows = new Map(
        this.ctx.storage.sql
          .exec<{ descriptor: string; id: string; scope: string }>(
            'SELECT id, scope, descriptor FROM watch_sockets',
          )
          .toArray()
          .map((row) => [row.id, row]),
      )
      const live = new Set<string>()
      for (const socket of this.ctx.getWebSockets(watchTag)) {
        const state = socket.deserializeAttachment() as Watch | null
        const row = state?.watch ? rows.get(state.watch) : undefined
        if (!state || !row) {
          try {
            socket.close(1011, 'watch registration was lost')
          } catch {}
          continue
        }
        live.add(row.id)
        try {
          const descriptor = JSON.parse(row.descriptor) as SessionDescriptor
          this.watchSockets.set(socket, { descriptor, scope: row.scope, state })
        } catch {
          try {
            socket.close(1011, 'watch registration was corrupted')
          } catch {}
        }
      }
      for (const id of rows.keys()) {
        if (!live.has(id)) this.ctx.storage.sql.exec('DELETE FROM watch_sockets WHERE id = ?', id)
      }
    }

    private async serve(request: Request): Promise<Response> {
      const url = new URL(request.url)
      const parts = url.pathname.split('/')
      if (parts[2] === 'prestart' && request.method === 'POST') {
        this.metadata.set('prestarted', '1')
        return new Response(null, { status: 204 })
      }
      if (parts[2] === 'delete' && request.method === 'POST') return this.destroy()
      if (this.deleted) return json({ error: 'session deleted' }, 410)

      const header = request.headers.get('x-nanocode-descriptor')
      if (!header) return json({ error: 'missing session descriptor' }, 400)
      const descriptor = JSON.parse(header) as SessionDescriptor
      if (descriptor.hand_token !== undefined) {
        const expected = this.metadata.get('hand_token')
        if (!expected) return Relay.refuse(request, { reason: 'unauthorized', status: 401 })
        const actualBytes = encoder.encode(descriptor.hand_token)
        const expectedBytes = encoder.encode(expected)
        if (
          actualBytes.byteLength !== expectedBytes.byteLength ||
          !(
            crypto.subtle as unknown as {
              timingSafeEqual(a: Uint8Array, b: Uint8Array): boolean
            }
          ).timingSafeEqual(actualBytes, expectedBytes)
        )
          return Relay.refuse(request, { reason: 'unauthorized', status: 401 })
      }

      const scope = ownerScope
      if (parts[2] === 'metrics' && request.method === 'GET') {
        return json({
          alarm_at: await this.ctx.storage.getAlarm(),
          attached_hands: this.attachedHands(scope).length,
          checkpoints: this.checkpoints.metrics,
          counts: this.counts,
          database_bytes: this.ctx.storage.sql.databaseSize,
          log: this.checkpoints.log,
          mode: 'worker-runner',
          object_id: this.ctx.id.toString(),
          resident_runtimes: 0,
          runner_epoch: Lease.current(this.metadata),
          watched: this.isWatched(),
        })
      }

      if (parts[2] === 'blobs' && parts.length === 4 && request.method === 'GET') {
        const bytes = this.blobs.get(decodeURIComponent(parts[3]!))
        if (bytes === null) return json({ error: 'blob not found' }, 404)
        return new Response(bytes as Uint8Array<ArrayBuffer>, {
          headers: {
            'cache-control': 'private, max-age=31536000, immutable',
            'content-type': 'application/octet-stream',
          },
        })
      }

      if (parts[2] === 'socket') return this.attachWatcher(scope, url, request, descriptor)

      if (parts[2] === 'events' && request.method === 'GET') {
        const after = Math.max(
          Number(url.searchParams.get('after') ?? '0'),
          Number(request.headers.get('last-event-id') ?? '0'),
        )
        const keepalive = policy(this.env.EVENT_STREAM_KEEPALIVE_MS, 'EVENT_STREAM_KEEPALIVE_MS')
        const live = url.searchParams.get('live') === '1'
        this.sseWatchers++
        const response = this.eventHub.stream(
          after,
          keepalive,
          async () => ({ events: [], has_more: false, next_cursor: after }),
          undefined,
          { live },
        )
        if (!response.body) {
          this.sseWatchers = Math.max(0, this.sseWatchers - 1)
          return response
        }
        const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>()
        void response.body
          .pipeTo(writable)
          .catch(() => undefined)
          .finally(() => {
            this.sseWatchers = Math.max(0, this.sseWatchers - 1)
          })
        return new Response(readable, { headers: response.headers, status: response.status })
      }

      if (parts[2] === 'hands') {
        if (request.method === 'POST' && parts.length === 3) {
          if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
          const secret = HandToken.secret()
          this.metadata.set('hand_token', secret)
          return json({ token: HandToken.encode({ account: descriptor.account_id, secret }) })
        }
        if (request.method === 'GET' && parts.length === 3 && !request.headers.get('upgrade')) {
          return json({
            hands: this.attachedHands(scope).map((entry) => ({
              connection: entry.connection,
              name: entry.hand,
            })),
            tools_only: options.hands === 'attached',
          })
        }
        const requested = parts[3] === undefined ? undefined : decodeURIComponent(parts[3])
        return this.attachHand(scope, requested, request, descriptor)
      }

      if (parts[2] === 'crash' && options.chaos && request.method === 'POST') {
        const after = Number(
          ((await request.json().catch(() => null)) as { after_ms?: unknown } | null)?.after_ms ??
            0,
        )
        if (!Number.isSafeInteger(after) || after < 0)
          return json({ error: 'after_ms must be a nonnegative integer' }, 400)
        this.crash = after
        return json({ armed: true, after_ms: after })
      }

      return json({ error: 'route not found' }, 404)
    }

    private sessionId(scope: string): string {
      const key = this.sessionKey(scope)
      const existing = this.metadata.get(key)
      if (existing) return existing
      const created = uuidv7()
      this.metadata.insert(key, created)
      this.metadata.insert(this.dateKey(scope), new Date().toISOString().slice(0, 10))
      return created
    }

    private sessionKey(scope: string): string {
      return scope === ownerScope ? 'session_id' : `session_id:${scope}`
    }

    private sideband(scope: string): Lease.Sideband {
      return {
        cancelled: [...this.cancelled],
        hand_version: this.handVersion,
        pending_steers: this.pendingSteers(scope),
        watched: this.isWatched(),
      }
    }

    private async watcherMessage(socket: WebSocket, message: string | ArrayBuffer): Promise<void> {
      const watcher = this.watchSockets.get(socket)
      if (!watcher) {
        try {
          socket.close(1011, 'watch registration was lost')
        } catch {}
        return
      }
      if (!(await this.allowed(watcher.descriptor))) {
        try {
          socket.close(1008, 'session access revoked')
        } catch {}
        this.forgetWatcher(socket)
        return
      }
      let input: Record<string, unknown>
      try {
        input = JSON.parse(
          typeof message === 'string' ? message : decoder.decode(message),
        ) as Record<string, unknown>
      } catch {
        socket.send(JSON.stringify({ error: 'messages must be JSON', type: 'error' }))
        return
      }
      const params: AppRunner.SessionParams = {
        account: watcher.descriptor.account_id,
        descriptor: watcher.descriptor,
        name: watcher.descriptor.session_name,
        scope: watcher.scope,
        stub: this,
      }
      if (input.type === 'turn') {
        const turn: Record<string, unknown> = { ...input }
        delete turn.type
        const response = await runner.handleTurn(
          new Request('https://session.internal/internal/turns', {
            body: JSON.stringify(turn),
            headers: { 'content-type': 'application/json' },
            method: 'POST',
          }),
          this.env,
          undefined,
          params,
        )
        socket.send(
          JSON.stringify({
            body: await response.json(),
            request_id: turn.request_id,
            status: response.status,
            type: 'turn',
          }),
        )
      } else if (input.type === 'cancel' && typeof input.request_id === 'string') {
        const response = await runner.handleCancel(input.request_id, this.env, params)
        socket.send(
          JSON.stringify({
            body: await response.json(),
            request_id: input.request_id,
            status: response.status,
            type: 'cancel',
          }),
        )
      } else if (input.type === 'warm') {
        const response = await runner.handleWarm(
          new Request('https://session.internal/internal/warm', {
            body: '{}',
            headers: { 'content-type': 'application/json' },
            method: 'POST',
          }),
          this.env,
          params,
        )
        socket.send(JSON.stringify({ type: 'warm', warmed: response.ok }))
      } else {
        socket.send(JSON.stringify({ error: 'unknown message type', type: 'error' }))
      }
    }
  }

  async function fetch(request: Request, env: E, ctx?: ExecutionContext): Promise<Response> {
    const started = performance.now()
    const url = new URL(request.url)
    const planned = await plans?.routes(request, env as E & Plans.Env)
    if (planned) return planned

    const minted = HandToken.pattern.exec(Remote.bearerToken(request) ?? '')
    const handing =
      minted && /^\/sessions\/[^/]+\/hands(?:\/[^/]+)?$/.test(url.pathname) ? minted : null
    const principal = handing
      ? HandToken.account(handing[1]!)
      : await options.authenticate(request, env)
    if (!principal) return Relay.refuse(request, { reason: 'unauthorized', status: 401 })

    const account = typeof principal === 'string' ? principal : principal.account
    const claude = env.CLAUDE_MODEL ?? 'claude-opus-5-5'
    if (url.pathname === '/health')
      return json({
        auth: env.MODEL_AUTH ?? 'api_key',
        mode: 'worker-runner',
        model: claude,
        models: { claude, codex: 'gpt-6.1-sol' },
        ok: true,
      })

    const head = request.method === 'HEAD'
    if (url.pathname === '/metrics' && (request.method === 'GET' || head))
      return egress(env).fetch(
        new Request(
          url.searchParams.get('probe') === 'codex'
            ? 'https://egress.internal/probe/codex'
            : 'https://egress.internal/metrics',
        ),
      )

    const files = /^\/sessions\/([^/]+)\/files(\/.*)?$/.exec(url.pathname)
    const match = files
      ? undefined
      : /^\/sessions\/([^/]+)(?:\/(turns|events|metrics|socket|hands|crash|warm|subagents|side_question|blobs)(?:\/([^/]+)(?:\/(budget|cancel|close|events|interrupt|messages|side_question))?)?)?$/.exec(
          url.pathname,
        )
    const routed = (() => {
      if (files) return true
      if (!match) return false
      const route = match[2]
      const item = match[3]
      const action = match[4]
      if (route === 'subagents') return action !== 'cancel'
      if (action !== undefined) return route === 'turns' && action === 'cancel'
      return item === undefined || route === 'turns' || route === 'hands' || route === 'blobs'
    })()
    if (!routed) return json({ error: 'route not found' }, 404)

    let name: string
    try {
      name = decodeURIComponent((files ?? match)![1]!)
    } catch {
      return json({ error: 'invalid session encoding' }, 400)
    }
    if (!name || name.includes('\0')) return json({ error: 'invalid session name' }, 400)
    if (Number(request.headers.get('content-length') ?? 0) > valueLimit)
      return json({ error: tooLarge }, 413)

    const subscribes = plans?.subscription ?? options.subscription
    const subscription = !subscribes && env.MODEL_AUTH === 'subscription'
    const caller = typeof principal === 'object' ? principal : undefined
    const descriptor: SessionDescriptor = {
      account_id: account,
      codex_subscription: subscription,
      ...(typeof caller?.expires_at === 'number' ? { expires_at: caller.expires_at } : {}),
      ...(caller?.grant !== undefined ? { grant: caller.grant } : {}),
      ...(handing ? { hand_token: handing[2]! } : {}),
      ...(caller?.read_only ? { read_only: true } : {}),
      ...(caller?.recorded ? { recorded: true } : {}),
      session_id: '',
      session_name: name,
      subscription,
    }

    const route = match?.[2]
    const item = match?.[3] === undefined ? undefined : decodeURIComponent(match[3])
    const action = match?.[4]

    if (
      files ||
      route === 'turns' ||
      route === 'warm' ||
      route === 'events' ||
      route === 'side_question' ||
      route === 'subagents'
    ) {
      const stub = (await sessionObject(env, {
        account,
        bound,
        host: url.hostname,
        name,
      })) as unknown as AppRunner.AgentSessionStub
      const params: AppRunner.SessionParams = {
        account,
        descriptor,
        name,
        scope: ownerScope,
        stub,
      }
      if (files) return runner.handleFiles(request, env, params, files[2] ?? '')
      if (route === 'turns') {
        if (action === 'cancel' && item !== undefined) return runner.handleCancel(item, env, params)
        if (item !== undefined && request.method === 'GET')
          return runner.handleReadTurn(item, env, ctx, params)
        return runner.handleTurn(request, env, ctx, params)
      }
      if (route === 'warm') return runner.handleWarm(request, env, params)
      if (route === 'events') {
        if (
          url.searchParams.get('live') === '1' &&
          request.headers.get('accept')?.includes('text/event-stream')
        ) {
          const headers = new Headers(request.headers)
          headers.delete('authorization')
          headers.set('x-nanocode-descriptor', headerJson(descriptor))
          const target = new URL(request.url)
          target.pathname = '/internal/events'
          return stub.fetch(new Request(target, { headers, method: 'GET' }))
        }
        return runner.handleEvents(request, env, params)
      }
      if (route === 'side_question') return runner.handleSideQuestion(request, env, params)
      if (route === 'subagents')
        return runner.handleSubagents(request, env, ctx, params, item, action)
    }

    let path = `/internal/${route ?? 'metrics'}`
    if (action) path += `/${match![3]}/${action}`
    else if (match?.[3]) path += `/${match[3]}`

    const headers = new Headers(request.headers)
    headers.delete('authorization')
    if (head) headers.delete('upgrade')
    headers.set('x-nanocode-descriptor', headerJson(descriptor))
    const target = new URL(request.url)
    target.pathname = path

    const resolving = performance.now()
    const sent = await sessionFetch(env, {
      account,
      bound,
      host: target.hostname,
      name,
      request: new Request(target, {
        body: head ? null : request.body,
        headers,
        method: head ? 'GET' : request.method,
        redirect: 'manual',
      }),
    })
    const response = sent.response
    if (response.webSocket) return response
    const responseHeaders = new Headers(response.headers)
    responseHeaders.delete(Pool.returnedHeader)
    responseHeaders.append(
      'server-timing',
      `public_pre_session;dur=${resolving - started}, session_resolve;dur=${sent.resolved}, session_response;dur=${performance.now() - resolving - sent.resolved}, session_route;desc=${sent.route}`,
    )
    if (head) await response.body?.cancel()
    return new Response(head ? null : response.body, {
      headers: responseHeaders,
      status: response.status,
      statusText: response.statusText,
    })
  }

  async function deleteSession(
    env: E,
    target: { account: string; name: string },
  ): Promise<boolean> {
    await runner.evict(target.account, target.name)
    const stub = await sessionObject(env, {
      account: target.account,
      bound,
      host: 'session.internal',
      name: target.name,
    })
    let response: Response
    try {
      response = await stub.fetch(
        new Request('https://session.internal/internal/delete', { method: 'POST' }),
      )
    } catch (error) {
      if (resetAfterDelete(error)) return true
      throw error
    }
    await response.body?.cancel()
    return response.ok || response.status === 410
  }

  return { AgentSession, deleteSession, fetch }
}

export declare namespace create {
  type Limits = Pick<
    Contracts.AgentConfiguration,
    'auto_compact_window_tokens' | 'max_tokens' | 'subagent_models'
  >

  type Options<E extends Env> = {
    active?(account: string, grant: unknown, env: E): Promise<boolean> | boolean
    activeCacheMs?: number
    authenticate(
      request: Request,
      env: E,
    ): Promise<string | Principal | null> | string | Principal | null
    cellInterruptChecks?: number
    cellMemoryBytes?: number
    cellYieldMs?: number
    chaos?: boolean
    codeMode?: {
      fetch?(authority: SessionAuthority, env: E, subagent?: Contracts.Subagent): typeof fetch
    }
    driver?: 'object' | 'worker'
    durableSubagents?: boolean
    egress(env: E): PrivateBinding
    gateSnapshots?: boolean
    github?: {
      token?(
        env: E,
        authority: SessionAuthority,
      ): string | null | undefined | Promise<string | null | undefined>
    }
    handInstructions?: string
    hands?: 'always' | 'attached'
    harnesses?: 'both' | 'session'
    headless?: boolean
    hedge?: Contracts.AgentConfiguration['hedge']
    instructions?: string
    limits?(session: Session, env: E): Limits | undefined | Promise<Limits | undefined>
    liveDeltas?: boolean
    logQuery?: boolean
    maxConcurrentSubagents?: number
    maxResidentSubagents?: number
    mcp?: {
      fetch?(authority: SessionAuthority, env: E, subagent?: Contracts.Subagent): typeof fetch
      servers:
        | Contracts.McpServer[]
        | ((authority: SessionAuthority, env: E) => Contracts.McpServer[])
      store?(env: E): Contracts.McpStore | undefined
    }
    payers?: readonly Contracts.Payer[]
    plans?: Plans.Options<E>
    recordSession?(account: string, name: string, env: E): Promise<boolean> | boolean
    remoteCoordinators?: boolean
    remoteSubagents?: boolean
    retainedTurns?: number
    rootRegion?: boolean
    streamToolInput?: boolean
    subagentBudgets?: boolean
    subagentPageLimit?: number
    subagents?: boolean
    subscription?(
      account: string,
      env: E,
      provider: Contracts.ModelProvider,
    ): Promise<boolean> | boolean
    tools?: {
      call(call: HostToolCall, env: E, signal: AbortSignal): Promise<unknown>
      definitions: Contracts.HostTool[]
    }
    valueLimit?: number
    version?(env: E): string | undefined
    workspace?:
      | false
      | {
          cwd?: string
          files?: Record<string, string>
          github?: GitHub.Options
          limits?: Partial<Bash.Limits>
          maxFileBytes?: number
          mounts?(authority: SessionAuthority, env: E): Record<string, FileSystem.FileSystem>
          psh?: WebAssembly.Module | Promise<WebAssembly.Module>
          pythonCpuMs?: number
          pythonData?(
            env: E,
          ): Uint8Array | ArrayBuffer | Promise<Uint8Array | ArrayBuffer | undefined>
          pythonModule?:
            | WebAssembly.Module
            | Promise<WebAssembly.Module>
            | (() => Promise<WebAssembly.Module>)
            | false
          pythonSci?(
            env: E,
          ):
            | Python.Sci
            | { fetch(input: string, init?: RequestInit): Promise<Response> }
            | undefined
          pythonUnavailable?: string
        }
    workspaceTools?: Contracts.AgentConfiguration['workspace_tools']
  }

  type ReturnType<E extends Env> = {
    AgentSession: new (
      ctx: DurableObjectState,
      env: E,
    ) => DurableObject<E> & AppRunner.AgentSessionStub & { alarm(): Promise<void> }
    deleteSession(env: E, options: { account: string; name: string }): Promise<boolean>
    fetch(request: Request, env: E, ctx?: ExecutionContext): Promise<Response>
  }

  type Session = {
    authority: SessionAuthority
    model: string | undefined
    provider: Contracts.ModelProvider
  }
}
