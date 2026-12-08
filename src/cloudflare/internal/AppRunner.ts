import interpreter from 'nanocode-ts/interpreter.wasm'
import wasm from 'nanocode-ts/nanocode_wasm.wasm'
import * as AgentRuntime from '../../AgentRuntime.ts'
import * as Bash from '../../bash/Bash.ts'
import * as GitHub from '../../bash/GitHub.ts'
import * as Mount from '../../bash/Mount.ts'
import type * as Python from '../../bash/Python.ts'
import * as PythonSci from '../../bash/PythonSci.ts'
import * as SqlFileSystem from '../../bash/SqlFileSystem.ts'
import * as PlanModels from '../../client/Plans.ts'
import * as Subagents from '../../client/Subagents.ts'
import * as Contracts from '../../Contracts.ts'
import * as Egress from '../../internal/Egress.ts'
import * as Files from '../../internal/Files.ts'
import * as Published from '../../internal/Published.ts'
import type * as App from '../App.ts'
import * as Plans from '../Plans.ts'
import * as Executor from './Executor.ts'
import { headerJson, json } from './Http.ts'
import {
  captureCodexCalls,
  enrichCodexCalls,
  hasZeroUsageModelCall,
  isReplayedModelCall,
} from './CodexCalls.ts'
import * as IsolateMemory from './IsolateMemory.ts'
import * as Lease from './Lease.ts'
import * as RemoteSql from './RemoteSql.ts'
import * as SessionOptions from './SessionOptions.ts'
import {
  codexSwitches,
  eventPageDefaultBytes,
  eventPageMaxBytes,
  eventPageSize,
  eventStreamKeepaliveMs,
  finishLevers,
  isolateMemoryBudgetBytes,
  maxConcurrentActiveRuntimes,
  modelSocketLingerMs,
  recoveryDelayMs,
  remoteMaxFrameBytes,
  remoteTimeoutMs,
  runtimeMemoryBudgetBytes,
  snapshotGates,
  workersAiModel,
  workspaceShellOverheadBytes,
} from './SessionOptions.ts'

export type ReadMeta = {
  active_cancelled?: boolean | undefined
  active_running?: boolean | undefined
  attached_hands: Lease.AttachedHand[]
  has_gates: boolean
  has_subagent_events?: boolean | undefined
  lease_fresh?: boolean | undefined
  metadata: Record<string, string>
  pending_turns: Lease.PendingTurn[]
  /** The gate log reads of a read-only open, run by readOpen in the same object call. */
  read_ahead?: Lease.ReadAhead[] | undefined
  recorded: boolean
  session_date: string | undefined
  session_id: string | undefined
  /** Persisted settled TurnReport JSON when the requested turn has already reached a terminal state. */
  turn_report?: string | undefined
  value_limit: number
  watched: boolean
}

export type AgentSessionStub = RemoteSql.Stub & {
  ackSteers(request: {
    epoch: number
    ids: readonly number[]
  }): Promise<Lease.Stale | { kind: 'acked' }>
  armRecoveryAlarm(request: { delay_ms: number; handoff?: boolean }): Promise<void>
  begin(request: Lease.BeginRequest): Promise<Lease.Begun>
  claimSelfTicket(ticket: string): Promise<App.SelfTicket | null>
  clearRecoveryAlarm(request: { expected_alarm_at: number }): Promise<void>
  cancelTurn(request: Lease.CancelRequest): Promise<Lease.CancelResult>
  childDone(request: Lease.ChildNotice): Promise<{ kind: 'stored' }>
  childPending(): Promise<ChildPending | null>
  leaseHeld(request: {
    epoch: number
    scope: string
  }): Promise<{ attached_hands: Lease.AttachedHand[]; held: boolean }>
  clearCancelled(request: {
    epoch: number
    request_id: string
  }): Promise<Lease.Stale | { kind: 'cleared' }>
  deliverEvents(
    request: Lease.DeliverEventsRequest,
  ): Promise<Lease.Stale | { kind: 'delivered'; watched: boolean }>
  enqueueSteer(
    request: Lease.SteerRequest,
  ): Promise<{ accepted: boolean; id?: number; running: boolean }>
  enqueueTurn(request: {
    alarm_ms: number
    bind?: Record<string, string> | undefined
    epoch: number
    input: string
    request_id: string
    scope: string
  }): Promise<Lease.Stale | { kind: 'queued' }>
  fetch(request: Request): Promise<Response>
  handAllowed(request: {
    connection: string
    epoch: number
    scope?: string | undefined
  }): Promise<Lease.Stale | { allowed: boolean; kind: 'checked' }>
  handCancel(request: { epoch: number; id: number }): Promise<Lease.Stale | { kind: 'cancelled' }>
  handExecute(request: Lease.HandExecuteRequest): Promise<Lease.HandExecuteResult>
  handList(request: { scope: string }): Promise<{ hands: Lease.AttachedHand[]; version: number }>
  handRecord(request: {
    connection: string
    epoch: number
    request: Contracts.RemoteRequest
    scope: string
  }): Promise<Lease.Stale | { kind: 'recorded' }>
  takeCrash(): Promise<number | null>
  handRecover(request: {
    call_id?: unknown
    epoch: number
    scope?: string | undefined
    session_id?: unknown
  }): Promise<Lease.Stale | { frame: string | null; kind: 'recovered' }>
  heartbeat?(request: {
    epoch: number
    request_id?: string | undefined
  }): Promise<Lease.Stale | { cancelled?: string[]; hand_version?: number; kind: 'ok' }>
  markRecorded(request: { epoch: number }): Promise<Lease.Stale | { kind: 'recorded' }>
  readMeta(request: { scope: string }): Promise<ReadMeta>
  readOpen(request: { request_id?: string | undefined; scope: string }): Promise<ReadMeta>
  appendSubagentEvents?(request: {
    epoch: number
    events: ReadonlyArray<{ created_at: number; event: string; request_id: string }>
    scope: string
  }): Promise<Lease.Stale | { kind: 'appended' }>
  readSubagentEvents?(request: {
    after_id: number
    limit: number
    scope: string
  }): Promise<{ events: Contracts.LoggedEvent[]; has_more: boolean }>
  saveMetadata?(request: {
    entries: Record<string, string>
    epoch: number
  }): Promise<Lease.Stale | { kind: 'saved' }>
  saveSubagentDirectory(request: {
    body: string
    epoch: number
    scope: string
  }): Promise<Lease.Stale | { kind: 'saved' }>
  saveTurnReport?(request: {
    epoch?: number | undefined
    report: string
    request_id: string
    scope: string
  }): Promise<Lease.Stale | { kind: 'saved' }>
  setAlarm(request: {
    delay_ms: number | null
    epoch: number
  }): Promise<Lease.Stale | { kind: 'set' }>
  sqlRead(request: Lease.read.Request): Promise<Lease.read.ReturnType>
  subagentDirectory(request: { scope: string }): Promise<string | null>
}

export type ChildPending = {
  instruction_revision: number | null
  prompt: string
  request_id: string
}

export type SessionParams = {
  account: string
  descriptor: App.SessionDescriptor
  name: string
  scope: string
  stub: AgentSessionStub
}

const claudeOrchestrations: readonly Contracts.ClaudeOrchestration[] = ['code_mode', 'direct']

const codexLimits = ['context_window', 'max_output_tokens', 'min_wait_ms'] as const

const codexOrchestrations: readonly Contracts.CodexOrchestration[] = ['code_mode', 'direct', 'jobs']

const cyberAccessPrograms: readonly Contracts.CyberAccessProgram[] = [
  'daybreak_blue',
  'daybreak_red',
  'standard',
]

const defaultMaxWarmSessions = 4

const encoder = new TextEncoder()

const instructionsError = 'project_instructions must be a string of at most 32768 characters'

const perRequestSocketHeaders = new Set(['thread-id', 'x-client-request-id', 'x-codex-turn-state'])

const pythonCpuMs = 5_000

const pythonDataPath = '/nanocode-ts/python.data'

const pythonStepsPerMs = 42_000

const refusalFallbacks: readonly Contracts.RefusalFallback[] = ['return_once', 'session']

const resultEfforts: readonly Contracts.Effort[] = ['low', 'medium', 'high', 'xhigh', 'max']

const subagentScanPages = 32

const thinkingLevels: readonly Contracts.Thinking[] = [
  'none',
  'low',
  'medium',
  'high',
  'xhigh',
  'max',
]

const tooLarge = "request exceeds the session's storage limit"

const unfinishedStatuses = new Set(['queued', 'running', 'waiting'])

const workspaceFileBytes = 32 * 1024 * 1024

const workspaceMemoryBytes = 48 * 1024 * 1024

type ActiveDrive = {
  abort: AbortController
  cancelApplied: Set<string>
  cancelled: Set<string>
  cancelRequested: Set<string>
  done: Promise<void>
  epoch: number
  evictApplied: boolean
  evicting: boolean
  hasHeartbeat: boolean
  lastHeartbeatAt: number
  lastProgressAt: number
  release: () => void
  requestId: string
  runtime: AgentRuntime.AgentRuntime
  steer: (steer: Lease.PendingSteer) => Promise<void>
}

type ChildRequest = {
  id: string
  key: string
  parentSessionId: string
  prompt: string
  requestId: string
  revision: number | null
  spec: Contracts.ChildOpen
}

type ChildRun = {
  done: Promise<Contracts.ChildTurn>
  started: Promise<Contracts.ChildStart>
  turn: Contracts.ChildTurn | undefined
}

type HeldSpare = {
  expiresAt: number
  spare: Contracts.SpareSocket
}

type Subscribing = {
  model: string | undefined
  provider: Contracts.ModelProvider
  result: Promise<boolean>
}

type RunnerRef<E extends App.Env> = {
  abort: AbortController
  attachedHands: Lease.AttachedHand[]
  cancelled: Set<string>
  child: SessionOptions.Child | undefined
  childAlarm: boolean
  childNotices: Lease.ChildNotice[]
  childSpecs: Map<string, Contracts.ChildOpen>
  // The turn a drive is running, so cancelling a turn queued behind it does not abort the drive.
  current?: string | undefined
  descriptor: App.SessionDescriptor
  env: E
  epoch: number
  handCancels: Set<Promise<unknown>>
  handPending: Set<Promise<unknown>>
  handSync?: Promise<void> | undefined
  handVersion: number
  syncedHandVersion: number
  syncHands?: (() => Promise<void>) | undefined
  hasSubagentEvents?: boolean | undefined
  live: (events: Contracts.LoggedEvent[]) => void
  metadata: Record<string, string>
  pendingSteers: Lease.PendingSteer[]
  published: (events: Contracts.LoggedEvent[], bytes: number[]) => void
  releaseHands: () => void
  remoteSql?: RemoteSql.Host | undefined
  scope: string
  steerAcks: Map<string, number[]>
  steering: Set<Promise<void>>
  stub: AgentSessionStub
  takenSteers: Set<number>
  waitUntil?: ((promise: Promise<unknown>) => void) | undefined
  watched: boolean
}

type WarmSession<E extends App.Env> = {
  attachedHands: Lease.AttachedHand[]
  configKey: string
  epoch: number
  handVersion: number
  isolateId: symbol
  lastUsedAt: number
  metadata: Record<string, string>
  recorded: boolean
  ref: RunnerRef<E>
  remoteSql: RemoteSql.Host
  runtime: AgentRuntime.AgentRuntime
  sessionDate: string
  sessionId: string
  watched: boolean
}

const subagentSeqBase = 4_398_046_511_104

const runnerReads = ['model.call.completed', 'run.started']

const runConfigKeys = [
  'effort',
  'model',
  'orchestration',
  'reasoning_mode',
  'transport',
  'websocket_url',
] as const

async function countPriorModelCalls(
  runtime: AgentRuntime.AgentRuntime,
  scope: string,
  after: number,
  pageSize: number,
  maxBytes: number = eventPageDefaultBytes,
): Promise<Map<string, number>> {
  const counts = new Map<string, number>()
  let cursor = 0
  for (;;) {
    const page = await runtime.page(scope, cursor, pageSize, { max_bytes: maxBytes })
    for (const entry of page.events) {
      if (entry.seq > after) return counts
      const outer = parseEventObject(entry.event)
      if (!outer) continue
      const inner =
        outer.source === 'agent' && outer.event && typeof outer.event === 'object'
          ? (outer.event as Record<string, unknown>)
          : outer
      if (inner.type !== 'model.call.completed') continue
      const payload =
        inner.payload && typeof inner.payload === 'object'
          ? (inner.payload as Record<string, unknown>)
          : undefined
      if (!payload || isReplayedModelCall(payload)) continue
      const requestId = entry.request_id ?? ''
      if (requestId) counts.set(requestId, (counts.get(requestId) ?? 0) + 1)
    }
    if (!page.has_more || page.next_cursor <= cursor || page.next_cursor >= after) return counts
    cursor = page.next_cursor
  }
}

function extractSubagentEvents(
  events: readonly Contracts.LoggedEvent[],
): Array<{ created_at: number; event: string; request_id: string }> {
  const out: Array<{ created_at: number; event: string; request_id: string }> = []
  for (const entry of events) {
    if (Published.agentType(entry) !== undefined) continue
    const outer = parseEventObject(entry.event)
    if (outer?.source !== 'subagent') continue
    out.push({
      created_at: entry.created_at,
      event: typeof entry.event === 'string' ? entry.event : JSON.stringify(entry.event),
      request_id: entry.request_id ?? '',
    })
  }
  return out
}

function parseEventObject(raw: unknown): Record<string, unknown> | undefined {
  if (typeof raw === 'string') {
    try {
      const parsed = JSON.parse(raw) as unknown
      return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : undefined
    } catch {
      return undefined
    }
  }
  return raw && typeof raw === 'object' ? (raw as Record<string, unknown>) : undefined
}

function runStartedPayload(raw: unknown): Record<string, unknown> | undefined {
  const outer = parseEventObject(raw)
  if (!outer) return undefined
  const inner =
    outer.source === 'agent' && outer.event && typeof outer.event === 'object'
      ? (outer.event as Record<string, unknown>)
      : outer
  if (inner.type !== 'run.started') return undefined
  return inner.payload && typeof inner.payload === 'object'
    ? (inner.payload as Record<string, unknown>)
    : undefined
}

function captureRunConfig<E extends App.Env>(
  ref: RunnerRef<E>,
  events: readonly Contracts.LoggedEvent[],
): void {
  for (const entry of events) {
    const type = Published.agentType(entry)
    if (type !== undefined && type !== 'run.started') continue
    const payload = runStartedPayload(entry.event)
    if (!payload) continue
    const next: Record<string, string> = {}
    for (const field of runConfigKeys) {
      const value = payload[field]
      if (typeof value === 'string' && value.length > 0) next[field] = value
    }
    if (Object.keys(next).length === 0) continue
    const serialized = JSON.stringify(next)
    if (ref.metadata.run_config === serialized) continue
    ref.metadata.run_config = serialized
    ref.remoteSql?.commitNext({
      set_metadata: { [`run_config:${ref.scope}`]: serialized },
    })
  }
}

function enrichRunStarted(
  events: readonly Contracts.LoggedEvent[],
  runConfigJson: string | undefined,
): Contracts.LoggedEvent[] {
  if (!runConfigJson || events.length === 0) return [...events]
  let config: Record<string, unknown>
  try {
    const parsed = JSON.parse(runConfigJson) as unknown
    if (!parsed || typeof parsed !== 'object') return [...events]
    config = parsed as Record<string, unknown>
  } catch {
    return [...events]
  }
  return events.map((entry) => {
    const wasString = typeof entry.event === 'string'
    const outer = parseEventObject(entry.event)
    if (!outer) return entry
    const isWrapped =
      outer.source === 'agent' && outer.event !== null && typeof outer.event === 'object'
    const inner = isWrapped ? (outer.event as Record<string, unknown>) : outer
    if (inner.type !== 'run.started') return entry
    const payload =
      inner.payload && typeof inner.payload === 'object'
        ? (inner.payload as Record<string, unknown>)
        : undefined
    if (!payload) return entry
    let changed = false
    const nextPayload: Record<string, unknown> = { ...payload }
    for (const field of runConfigKeys) {
      const current = nextPayload[field]
      const value = config[field]
      if (
        (current === undefined || current === null || current === '') &&
        typeof value === 'string' &&
        value.length > 0
      ) {
        nextPayload[field] = value
        changed = true
      }
    }
    if (!changed) return entry
    const nextInner = { ...inner, payload: nextPayload }
    const nextOuter = isWrapped ? { ...outer, event: nextInner } : nextInner
    return { ...entry, event: wasString ? JSON.stringify(nextOuter) : nextOuter }
  })
}

function childEvents(events: readonly Contracts.LoggedEvent[]): unknown[] {
  const forwarded: unknown[] = []
  for (const entry of events) {
    const event = (typeof entry.event === 'string' ? JSON.parse(entry.event) : entry.event) as {
      payload?: unknown
      type?: unknown
    } | null
    if (!entry.seq || typeof event?.type !== 'string' || event.type.endsWith('.delta')) continue
    forwarded.push({ payload: event.payload ?? null, type: event.type })
  }
  return forwarded
}

function childTurn(report: Contracts.TurnReport): Contracts.ChildTurn {
  if (report.status === 'completed') {
    const ok = report.ok as { message?: unknown; usage?: unknown } | undefined
    return {
      final_message: String(ok?.message ?? ''),
      status: 'completed',
      turn_id: null,
      usage: ok?.usage ?? null,
    }
  }
  if (report.status === 'cancelled') return { status: 'cancelled' }
  return { detail: String(report.error ?? report.status), status: 'failed' }
}

function failure(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function handName(value: unknown): value is string {
  return typeof value === 'string' && Executor.idPattern.test(value)
}

function instructionsText(value: unknown): boolean {
  return typeof value === 'string' && value.length <= 32_768
}

function spareKey(request: Contracts.SpareSocket['request']): string {
  return JSON.stringify([
    request.provider,
    request.origin,
    request.subagent,
    request.headers.filter((pair) => !perRequestSocketHeaders.has(pair[0].toLowerCase())),
  ])
}

async function assetData(env: unknown): Promise<ArrayBuffer | undefined> {
  const assets = (env as { ASSETS?: { fetch(input: string): Promise<Response> } } | undefined)
    ?.ASSETS
  if (!assets) return undefined
  const response = await assets.fetch('https://assets.invalid' + pythonDataPath)
  if (!response.ok) throw new Error('ASSETS answered ' + response.status + ' for ' + pythonDataPath)
  return response.arrayBuffer()
}

function sciOption(
  sci: Python.Sci | { fetch(input: string, init?: RequestInit): Promise<Response> } | undefined,
): { sci?: Python.Sci } {
  if (!sci) return {}
  return { sci: 'run' in sci || 'module' in sci ? sci : PythonSci.remote(sci) }
}

async function bodyText(request: Request, limit: number): Promise<string | undefined> {
  if (!request.body) return ''
  const reader = request.body.getReader()
  const chunks: Uint8Array[] = []
  let total = 0
  for (;;) {
    const chunk = await reader.read()
    if (chunk.done) break
    total += chunk.value.byteLength
    if (total > limit) {
      await reader.cancel().catch(() => undefined)
      return undefined
    }
    chunks.push(chunk.value)
  }
  const bytes = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) {
    bytes.set(chunk, offset)
    offset += chunk.byteLength
  }
  return new TextDecoder().decode(bytes)
}

function planProvider(provider: Contracts.ModelProvider, model?: string): PlanModels.Provider {
  return Contracts.wireProvider(provider, model)
}

export function invalidTurn(
  input: Record<string, unknown>,
  options: invalidTurn.Options,
): Response | undefined {
  if (
    input.provider !== undefined &&
    input.provider !== 'antigravity' &&
    input.provider !== 'claude' &&
    input.provider !== 'codex' &&
    input.provider !== 'pi'
  )
    return json({ error: 'provider must be antigravity, claude, codex or pi' }, 400)
  if (input.model !== undefined && (typeof input.model !== 'string' || !input.model))
    return json({ error: 'model must be a nonempty model ID' }, 400)
  if (
    input.thinking !== undefined &&
    !thinkingLevels.includes(input.thinking as Contracts.Thinking)
  )
    return json({ error: `thinking must be one of ${thinkingLevels.join(', ')}` }, 400)
  if (
    input.executor !== undefined &&
    (typeof input.executor !== 'string' || !Executor.idPattern.test(input.executor))
  )
    return json({ error: 'invalid executor' }, 400)
  if (input.hand !== undefined && !handName(input.hand))
    return json({ error: 'hand must be the name of an attached hand' }, 400)
  if (input.steer !== undefined && typeof input.steer !== 'boolean')
    return json({ error: 'steer must be a boolean' }, 400)
  if (input.web_search !== undefined && typeof input.web_search !== 'boolean')
    return json({ error: 'web_search must be a boolean' }, 400)
  if (input.project_instructions !== undefined && !instructionsText(input.project_instructions))
    return json({ error: instructionsError }, 400)
  if (
    input.claude_orchestration !== undefined &&
    !claudeOrchestrations.includes(input.claude_orchestration as Contracts.ClaudeOrchestration)
  )
    return json(
      { error: `claude_orchestration must be one of ${claudeOrchestrations.join(', ')}` },
      400,
    )
  if (
    input.codex_orchestration !== undefined &&
    !codexOrchestrations.includes(input.codex_orchestration as Contracts.CodexOrchestration)
  )
    return json(
      { error: `codex_orchestration must be one of ${codexOrchestrations.join(', ')}` },
      400,
    )
  if (input.subagents !== undefined && typeof input.subagents !== 'boolean')
    return json({ error: 'subagents must be a boolean' }, 400)
  if (input.codesign !== undefined && typeof input.codesign !== 'boolean')
    return json({ error: 'codesign must be a boolean' }, 400)
  if (input.deadline !== undefined) {
    const deadline = input.deadline as Record<string, unknown> | null
    if (
      !(
        typeof deadline === 'object' &&
        deadline !== null &&
        Number.isSafeInteger(deadline.at_ms) &&
        Number.isSafeInteger(deadline.limit_ms) &&
        (deadline.at_ms as number) > 0 &&
        (deadline.limit_ms as number) > 0 &&
        Object.keys(deadline).length === 2
      )
    )
      return json(
        { error: 'deadline must be { at_ms, limit_ms } with positive whole milliseconds' },
        400,
      )
  }
  if (
    input.refusal_fallback !== undefined &&
    !refusalFallbacks.includes(input.refusal_fallback as Contracts.RefusalFallback)
  )
    return json({ error: `refusal_fallback must be one of ${refusalFallbacks.join(', ')}` }, 400)
  for (const lever of [...finishLevers, ...codexSwitches])
    if (input[lever] !== undefined && typeof input[lever] !== 'boolean')
      return json({ error: `${lever} must be a boolean` }, 400)
  if (
    input.cyber_access_program !== undefined &&
    !cyberAccessPrograms.includes(input.cyber_access_program as Contracts.CyberAccessProgram)
  )
    return json(
      { error: `cyber_access_program must be one of ${cyberAccessPrograms.join(', ')}` },
      400,
    )
  if (
    input.tool_result_tokens !== undefined &&
    !(Number.isSafeInteger(input.tool_result_tokens) && (input.tool_result_tokens as number) > 0)
  )
    return json({ error: 'tool_result_tokens must be a positive whole number' }, 400)
  if (
    input.result_effort !== undefined &&
    !resultEfforts.includes(input.result_effort as Contracts.Effort)
  )
    return json({ error: `result_effort must be one of ${resultEfforts.join(', ')}` }, 400)
  for (const limit of [
    'finish_check_min_requests',
    'finish_retries',
    'late_finish_check_ms',
    'yield_floor_ms',
    'stall_nudge_ms',
    ...codexLimits,
  ] as const)
    if (
      input[limit] !== undefined &&
      !(Number.isSafeInteger(input[limit]) && (input[limit] as number) > 0)
    )
      return json({ error: `${limit} must be a positive whole number` }, 400)
  if (
    input.yield_share !== undefined &&
    !(
      Number.isSafeInteger(input.yield_share) &&
      (input.yield_share as number) > 0 &&
      (input.yield_share as number) <= 100
    )
  )
    return json({ error: 'yield_share must be a whole percent from 1 to 100' }, 400)
  if (input.escalate !== undefined) {
    const escalate = input.escalate as Record<string, unknown> | null
    if (
      !(
        typeof escalate === 'object' &&
        escalate !== null &&
        typeof escalate.model === 'string' &&
        escalate.model.length > 0 &&
        (escalate.context_tokens !== undefined || escalate.tool_errors !== undefined) &&
        [escalate.context_tokens, escalate.tool_errors].every(
          (value) => value === undefined || (Number.isSafeInteger(value) && (value as number) > 0),
        ) &&
        Object.keys(escalate).every((key) =>
          ['context_tokens', 'model', 'tool_errors'].includes(key),
        )
      )
    )
      return json(
        {
          error:
            'escalate must be { model, context_tokens?, tool_errors? } with a model and at least one positive whole trigger',
        },
        400,
      )
  }
  if (input.subagents === true && options.subagents === false)
    return json({ error: 'subagents are disabled for this app' }, 400)
  if (input.payer !== undefined && !options.offered.includes(input.payer as Contracts.Payer))
    return json({ error: `payer must be one of ${options.offered.join(', ')}` }, 400)
  if (
    input.images !== undefined &&
    (!Array.isArray(input.images) ||
      input.images.length > 8 ||
      input.images.some((path) => typeof path !== 'string'))
  )
    return json({ error: 'images must be at most 8 workspace paths' }, 400)
  return undefined
}

export declare namespace invalidTurn {
  type Options = {
    offered: readonly Contracts.Payer[]
    subagents: boolean | undefined
  }
}

export function shapeTurn(descriptor: App.SessionDescriptor, input: Record<string, unknown>): void {
  const target = descriptor as Record<string, unknown>
  target.codesign = input.codesign
  target.deadline = input.deadline
  target.escalate = input.escalate
  target.tool_result_tokens = input.tool_result_tokens
  target.finish_check_min_requests = input.finish_check_min_requests
  target.finish_retries = input.finish_retries
  target.late_finish_check_ms = input.late_finish_check_ms
  target.result_effort = input.result_effort
  target.yield_floor_ms = input.yield_floor_ms
  target.stall_nudge_ms = input.stall_nudge_ms
  target.yield_share = input.yield_share
  target.refusal_fallback = input.refusal_fallback
  for (const lever of finishLevers) target[lever] = input[lever]
  for (const name of codexSwitches) target[name] = input[name]
  for (const name of codexLimits) target[name] = input[name]
  target.cyber_access_program = input.cyber_access_program
}

export function extractTurnShape(
  descriptor: App.SessionDescriptor,
): Record<string, unknown> | undefined {
  const source = descriptor as Record<string, unknown>
  const shape: Record<string, unknown> = {}
  for (const key of [
    'codesign',
    'deadline',
    'escalate',
    'tool_result_tokens',
    'finish_check_min_requests',
    'finish_retries',
    'late_finish_check_ms',
    'result_effort',
    'yield_floor_ms',
    'stall_nudge_ms',
    'yield_share',
    'refusal_fallback',
    'cyber_access_program',
    'web_search',
    'project_instructions',
    ...finishLevers,
    ...codexSwitches,
    ...codexLimits,
  ] as const) {
    if (source[key] !== undefined) shape[key] = source[key]
  }
  return Object.keys(shape).length === 0 ? undefined : shape
}

const retireTimeoutMs = 2_000

function settledWithin(promise: Promise<unknown>, ms = retireTimeoutMs): Promise<void> {
  return new Promise((resolve) => {
    let done = false
    const finish = () => {
      if (done) return
      done = true
      clearTimeout(timer)
      resolve()
    }
    const timer = setTimeout(finish, ms)
    if (typeof (timer as unknown as { unref?: () => void }).unref === 'function') {
      ;(timer as unknown as { unref: () => void }).unref()
    }
    promise.then(finish, finish)
  })
}

export function configDigest(
  descriptor: App.SessionDescriptor,
  provider: Contracts.ModelProvider,
  model: string | undefined,
  attachedHands: readonly Lease.AttachedHand[],
): string {
  return JSON.stringify([
    provider,
    model ?? '',
    descriptor.subscription,
    descriptor.codex_subscription,
    descriptor.claude_orchestration ?? 'code_mode',
    descriptor.codex_orchestration ?? 'code_mode',
    descriptor.executor_id ?? '',
    descriptor.hand ?? '',
    descriptor.payer ?? '',
    descriptor.subagents ?? null,
    descriptor.web_search ?? null,
    descriptor.project_instructions ?? '',
    descriptor.codesign ?? null,
    descriptor.deadline ?? null,
    descriptor.escalate ?? null,
    descriptor.tool_result_tokens ?? null,
    descriptor.finish_check_min_requests ?? null,
    descriptor.finish_retries ?? null,
    descriptor.late_finish_check_ms ?? null,
    descriptor.result_effort ?? null,
    descriptor.yield_floor_ms ?? null,
    descriptor.stall_nudge_ms ?? null,
    descriptor.yield_share ?? null,
    descriptor.cyber_access_program ?? null,
    descriptor.refusal_fallback ?? null,
    ...finishLevers.map((lever) => descriptor[lever] ?? null),
    ...codexSwitches.map((name) => descriptor[name] ?? null),
    ...codexLimits.map((name) => descriptor[name] ?? null),
    attachedHands,
  ])
}

export function create<E extends App.Env>(options: create.Options<E>): create.ReturnType<E> {
  const app = options.app
  const valueLimit = options.valueLimit
  const isolateBudget = app.isolateMemoryBudgetBytes ?? isolateMemoryBudgetBytes
  const maxConcurrentActive = app.maxConcurrentActiveRuntimes ?? maxConcurrentActiveRuntimes
  const isolateSoftBudget = Math.floor(isolateBudget * 0.75)
  const plans = app.plans
    ? Plans.create<E & Plans.Env>({
        ...app.plans,
        authenticate: app.authenticate,
        egress: app.egress,
      })
    : undefined
  const egress = (env: E): App.PrivateBinding =>
    plans ? plans.egress(env as E & Plans.Env) : app.egress(env)
  const subscribes =
    app.subscription ??
    (plans &&
      ((account: string, env: E, provider: Contracts.ModelProvider, model?: string) =>
        plans.subscription(account, env as E & Plans.Env, planProvider(provider, model))))
  const offered: readonly Contracts.Payer[] =
    app.payers ?? (plans || app.subscription ? ['deployment', 'plan'] : ['deployment'])
  const warm = new Map<string, WarmSession<E>>()
  const reading = new Map<string, number>()
  const readingPromises = new Map<AgentRuntime.AgentRuntime, Set<Promise<unknown>>>()
  const acquiring = new Map<string, Promise<void>>()
  const childRuns = new Map<string, ChildRun>()
  const driving = new Map<string, ActiveDrive>()
  const resuming = new Set<string>()
  const spares = new Map<string, HeldSpare[]>()

  function served(
    provider: Contracts.ModelProvider,
    model: string | undefined,
    subscribed: boolean,
    payer: Contracts.Payer | undefined,
  ): boolean {
    if (payer === 'deployment' || payer === 'wallet') return false
    if (!subscribed) return false
    const wireProvider = Contracts.wireProvider(provider, model)
    if (wireProvider === 'codex' && workersAiModel(model)) return false
    if (plans && !PlanModels.serves(wireProvider, model)) return false
    return true
  }

  function defaultModel(env: E, provider: Contracts.ModelProvider): string {
    return provider === 'codex'
      ? 'gpt-6.1-sol'
      : provider === 'antigravity'
        ? 'gemini-4-neon'
        : (env.CLAUDE_MODEL ?? 'claude-opus-5-5')
  }

  function warmKey(account: string, name: string, scope: string): string {
    return `${account}\0${name}\0${scope}`
  }

  function childName(ref: RunnerRef<E>, id: string): string {
    return `${ref.descriptor.session_name}/child/${id}`
  }

  function childKey(ref: RunnerRef<E>, id: string): string {
    return warmKey(ref.descriptor.account_id, childName(ref, id), ref.scope)
  }

  function childStub(ref: RunnerRef<E>, id: string): Promise<AgentSessionStub> {
    return options.session(ref.env, {
      account: ref.descriptor.account_id,
      name: childName(ref, id),
    })
  }

  function parentKey(child: SessionOptions.Child, scope: string): string {
    const parent = JSON.parse(child.parent) as { account_id: string; session_name: string }
    return warmKey(parent.account_id, parent.session_name, scope)
  }

  async function childProvider(ref: RunnerRef<E>, model: string): Promise<Contracts.ModelProvider> {
    const parent = warm.get(
      warmKey(ref.descriptor.account_id, ref.descriptor.session_name, ref.scope),
    )
    const catalog = await parent?.runtime.modelCatalog().catch(() => undefined)
    return (
      catalog?.harnesses.find((harness) => harness.models.some((entry) => entry.id === model))
        ?.id ??
      ref.descriptor.provider ??
      'claude'
    )
  }

  async function runChild(
    ref: RunnerRef<E>,
    start: ChildRequest,
    settle: (turn: Contracts.ChildTurn) => Contracts.ChildTurn,
  ): Promise<Contracts.ChildStart> {
    const root = ref.descriptor
    const scope = ref.scope
    const env = ref.env
    const key = childKey(ref, start.id)
    const rootKey = warmKey(root.account_id, root.session_name, scope)
    const stub = await childStub(ref, start.id)
    if (!ref.childAlarm) {
      ref.childAlarm = true
      await ref.stub.setAlarm({
        delay_ms: recoveryDelayMs,
        epoch: ref.epoch,
      })
    }

    const info: SessionOptions.Child = {
      parent: JSON.stringify({ account_id: root.account_id, session_name: root.session_name }),
      parent_session_id: start.parentSessionId,
      spec: start.spec,
    }
    const turn: ChildPending = {
      instruction_revision: start.revision,
      prompt: start.prompt,
      request_id: start.requestId,
    }
    const input: Record<string, unknown> = {
      model: start.spec.model,
      prompt: start.prompt,
      provider: await childProvider(ref, start.spec.model),
      request_id: start.requestId,
      thinking: start.spec.thinking,
      ...(root.claude_orchestration ? { claude_orchestration: root.claude_orchestration } : {}),
      ...(root.codex_orchestration ? { codex_orchestration: root.codex_orchestration } : {}),
      ...(root.max_output_tokens === undefined
        ? {}
        : { max_output_tokens: root.max_output_tokens }),
      ...(root.web_search === false ? { web_search: false } : {}),
      ...(root.payer ? { payer: root.payer } : {}),
    }
    const acquired = await acquireSession({
      child: { info: JSON.stringify(info), turn: JSON.stringify(turn) },
      descriptor: {
        account_id: root.account_id,
        ...(root.codex_subscription === undefined
          ? {}
          : { codex_subscription: root.codex_subscription }),
        ...(root.grant === undefined ? {} : { grant: root.grant }),
        recorded: true,
        session_id: '',
        session_name: childName(ref, start.id),
        subscription: root.subscription,
      },
      env,
      forceBegin: true,
      input,
      key,
      scope,
      stub,
    })
    if (acquired.error)
      return {
        detail: `remote child ${start.id} refused the turn: ${acquired.error.status} ${await acquired.error.text()}`,
        status: 'failed',
      }

    const session = acquired.session!
    const child = session.ref
    let forwarding = Promise.resolve()
    const delivery = attachEventDelivery(child, session.runtime, stub, scope, {
      onPublished: (events) => {
        const forwarded = childEvents(events)
        if (forwarded.length === 0) return
        forwarding = forwarding
          .then(() => warm.get(rootKey)?.runtime.children.events(start.id, forwarded))
          .then(
            () => undefined,
            () => undefined,
          )
      },
    })

    const rejected = await session.runtime.admit(
      start.requestId,
      session.metadata.model_provider ?? null,
      child.descriptor.provider ?? 'claude',
    )
    if (rejected)
      return { detail: `remote child ${start.id} refused the turn: ${rejected}`, status: 'failed' }
    const submitted = await session.runtime.submit(scope, {
      ...(start.revision === null ? {} : { instruction_revision: start.revision }),
      metadata: child.descriptor,
      prompt: start.prompt,
      request_id: start.requestId,
    })
    if (submitted.submitted === 'too_large' || submitted.submitted === 'conflict')
      return {
        detail: `remote child ${start.id} refused the turn: ${submitted.submitted}`,
        status: 'failed',
      }
    if (!unfinishedStatuses.has(submitted.turn.report.status))
      return childTurn(submitted.turn.report)

    void driveToCompletion({
      activeKey: key,
      descriptor: child.descriptor,
      ref: child,
      remoteSql: session.remoteSql,
      requestId: start.requestId,
      runtime: session.runtime,
      scope,
      sessionId: session.sessionId,
    }).then(
      async (report) => {
        await delivery.flush()
        await forwarding
        const turn = childTurn(report)
        // A root drive that was reset or cancelled still waits on this turn and keeps the request
        // that runs both alive, so the root's object stores the turn before it settles.
        const active = driving.get(rootKey)
        if (!active || active.abort.signal.aborted) {
          const rootStub = await options.session(child.env, {
            account: root.account_id,
            name: root.session_name,
          })
          await rootStub
            .childDone({ request_id: start.requestId, session_id: start.id, turn })
            .catch(() => undefined)
        }
        if (keepsCrossRequestIo(session)) await evict(key, session)
        settle(turn)
      },
      async (error: unknown) => {
        await evict(key)
        const turn: Contracts.ChildTurn = { detail: failure(error), status: 'failed' }
        const active = driving.get(rootKey)
        if (!active || active.abort.signal.aborted) {
          const rootStub = await options.session(child.env, {
            account: root.account_id,
            name: root.session_name,
          })
          await rootStub
            .childDone({ request_id: start.requestId, session_id: start.id, turn })
            .catch(() => undefined)
        }
        settle(turn)
      },
    )
    return { status: 'running' }
  }

  function startChild(ref: RunnerRef<E>, start: ChildRequest): ChildRun {
    let finish!: (turn: Contracts.ChildTurn) => void
    const run: ChildRun = {
      done: new Promise((resolve) => (finish = resolve)),
      started: Promise.resolve({ status: 'running' }),
      turn: undefined,
    }
    const settle = (turn: Contracts.ChildTurn) => {
      run.turn ??= turn
      finish(run.turn)
      return run.turn
    }
    run.started = runChild(ref, start, settle).then((started) =>
      started.status === 'running' ? started : settle(started),
    )
    run.started.catch((error: unknown) => {
      settle({ detail: failure(error), status: 'failed' })
      if (childRuns.get(start.key) === run) childRuns.delete(start.key)
    })
    childRuns.set(start.key, run)
    return run
  }

  async function releaseChildAlarm(ref: RunnerRef<E>): Promise<void> {
    if (!ref.childAlarm) return
    const prefix = `${ref.descriptor.account_id}\0${ref.descriptor.session_name}/child/`
    for (const [key, run] of childRuns) if (key.startsWith(prefix) && !run.turn) return
    ref.childAlarm = false
    await ref.stub.setAlarm({ delay_ms: null, epoch: ref.epoch }).catch(() => undefined)
  }

  /**
   * Sessions with attached hands or an outbound executor hold background DO RPCs
   * (such as `remote_poll`) or sockets bound to the creating request's `IoContext`.
   * Evicting them before the request finishes cancels those handles cleanly instead
   * of letting workerd drop them across requests.
   */
  function keepsCrossRequestIo(session: WarmSession<E>): boolean {
    return session.attachedHands.length > 0 || !!session.ref.descriptor.executor_id
  }

  const retiredRuntimes = new WeakMap<AgentRuntime.AgentRuntime, Promise<void>>()
  const runtimeIsolateIds = new WeakMap<AgentRuntime.AgentRuntime, symbol>()
  const inUse = new Map<string, number>()

  function syncActive(key: string, session?: WarmSession<E>): void {
    const entry = session ?? warm.get(key)
    if (!entry) return
    IsolateMemory.setActive(entry.isolateId, isKeyActive(key))
  }

  const effectiveRecoveryDelayMs = app.recoveryDelayMs ?? recoveryDelayMs
  const driveStaleMs = Math.max(effectiveRecoveryDelayMs * 2, 100)
  const readFreshMs = Math.min(
    effectiveRecoveryDelayMs,
    Math.max(Math.floor((effectiveRecoveryDelayMs * 2) / 3), 40),
  )

  function isDriveStale(active: ActiveDrive, now = Date.now()): boolean {
    if (active.evicting || active.evictApplied || active.abort.signal.aborted) return true
    if (!active.hasHeartbeat) return false
    return now - Math.max(active.lastHeartbeatAt, active.lastProgressAt) >= driveStaleMs
  }

  function isDriveFreshForRead(active: ActiveDrive, now = Date.now()): boolean {
    if (isDriveStale(active, now)) return false
    if (!active.hasHeartbeat) return true
    return now - Math.max(active.lastHeartbeatAt, active.lastProgressAt) < readFreshMs
  }

  async function reclaimZombieDrive(key: string, active: ActiveDrive): Promise<void> {
    active.evicting = true
    if (!active.abort.signal.aborted) active.abort.abort(new Error('stale drive reclaimed'))
    active.release()
    const held = warm.get(key)
    if (held && held.runtime === active.runtime) {
      warm.delete(key)
      inUse.delete(key)
      syncActive(key)
      await retireRuntime(held.ref, held.runtime)
      return
    }
    const isolateId = runtimeIsolateIds.get(active.runtime)
    if (isolateId !== undefined) {
      runtimeIsolateIds.delete(active.runtime)
      IsolateMemory.unregister(isolateId)
    }
  }

  function isKeyActive(key: string): boolean {
    const active = driving.get(key)
    const liveDrive = active !== undefined && !isDriveStale(active)
    return liveDrive || reading.has(key) || (inUse.get(key) ?? 0) > 0
  }

  function beginUse(key: string, session?: WarmSession<E>): void {
    inUse.set(key, (inUse.get(key) ?? 0) + 1)
    syncActive(key, session)
  }

  function endUse(key: string, session?: WarmSession<E>): void {
    const next = (inUse.get(key) ?? 1) - 1
    if (next <= 0) inUse.delete(key)
    else inUse.set(key, next)
    syncActive(key, session)
  }

  async function retireRuntime(
    ref: RunnerRef<E>,
    runtime: AgentRuntime.AgentRuntime,
  ): Promise<void> {
    const existing = retiredRuntimes.get(runtime)
    if (existing) {
      await existing
      return
    }
    const work = (async () => {
      const reads = readingPromises.get(runtime)
      if (reads && reads.size > 0) await settledWithin(Promise.allSettled(reads))
      try {
        ref.releaseHands()
        await settledWithin(runtime.dispose().catch(() => undefined))
      } finally {
        const isolateId = runtimeIsolateIds.get(runtime)
        if (isolateId !== undefined) {
          runtimeIsolateIds.delete(runtime)
          IsolateMemory.unregister(isolateId)
        }
      }
      const pending = [...ref.handCancels, ...ref.handPending]
      if (pending.length > 0) await settledWithin(Promise.allSettled(pending))
    })()
    retiredRuntimes.set(runtime, work)
    await work
  }

  async function evict(key: string, expected?: WarmSession<E>): Promise<void> {
    const held = warm.get(key)
    if (!held) return
    if (expected !== undefined && held !== expected) return
    warm.delete(key)
    const active = driving.get(key)
    if (active && active.runtime === held.runtime) {
      held.ref.releaseHands()
      if (!active.abort.signal.aborted) active.abort.abort(new Error('session evicted'))
      await settledWithin(active.done.catch(() => undefined))
      if (driving.get(key) === active) {
        driving.delete(key)
        syncActive(key)
      }
    }
    await retireRuntime(held.ref, held.runtime)
  }

  async function evictAccountSession(
    account: string,
    name: string,
    options?: { deferActive?: boolean },
  ): Promise<void> {
    const prefix = `${account}\0${name}\0`
    const deferred: [string, ActiveDrive][] = []
    const matches: string[] = []
    for (const key of warm.keys()) if (key.startsWith(prefix)) matches.push(key)
    for (const key of matches) {
      const held = warm.get(key)
      if (!held) continue
      const active = driving.get(key)
      if (options?.deferActive && active && active.runtime === held.runtime) {
        warm.delete(key)
        active.evicting = true
        deferred.push([key, active])
        continue
      }
      await evict(key)
    }
    if (options?.deferActive) {
      for (const [key, active] of driving) {
        if (key.startsWith(prefix)) {
          active.evicting = true
          if (!deferred.some(([, entry]) => entry === active)) deferred.push([key, active])
        }
      }
      for (let wait = 0; wait < 40; wait++) {
        const pending = deferred.some(
          ([key, active]) => driving.get(key) === active && !active.evictApplied,
        )
        if (!pending) break
        await new Promise((resolve) => setTimeout(resolve, 5))
      }
    }
  }

  async function withWarmRead<T>(
    key: string,
    runtime: AgentRuntime.AgentRuntime,
    run: () => Promise<T>,
  ): Promise<T> {
    reading.set(key, (reading.get(key) ?? 0) + 1)
    syncActive(key)
    let set = readingPromises.get(runtime)
    if (!set) {
      set = new Set()
      readingPromises.set(runtime, set)
    }
    const promise = run()
    set.add(promise)
    try {
      return await promise
    } finally {
      set.delete(promise)
      if (set.size === 0) readingPromises.delete(runtime)
      const next = (reading.get(key) ?? 1) - 1
      if (next <= 0) reading.delete(key)
      else reading.set(key, next)
      syncActive(key)
    }
  }

  async function evictOldest(
    retireBytes?: number,
    limit = Math.max(0, defaultMaxWarmSessions - 1),
  ): Promise<void> {
    const budgetTarget =
      retireBytes === undefined ? isolateBudget : Math.min(isolateBudget, retireBytes)
    await IsolateMemory.evictIdleToFit(budgetTarget)
    while (warm.size > limit) {
      let oldestKey: string | undefined
      let oldestAt = Infinity
      for (const [key, entry] of warm) {
        if (isKeyActive(key)) continue
        if (entry.lastUsedAt < oldestAt) {
          oldestAt = entry.lastUsedAt
          oldestKey = key
        }
      }
      if (oldestKey === undefined) break
      await evict(oldestKey)
    }
  }

  async function persistTurnReport(persistOptions: {
    env: E
    epoch?: number | undefined
    ref: RunnerRef<E>
    requestId: string
    runtime: AgentRuntime.AgentRuntime
    scope: string
    sessionId: string
    turnView?: Contracts.TurnView | undefined
  }): Promise<void> {
    const { env, epoch, ref, requestId, runtime, scope, sessionId } = persistOptions
    if (!ref.stub.saveTurnReport) return
    const view =
      persistOptions.turnView ?? (await runtime.turn(scope, requestId).catch(() => null))
    if (!view || unfinishedStatuses.has(view.report.status)) return
    const full = await reported(
      runtime,
      scope,
      sessionId,
      eventPageSize,
      view,
      env,
      ref.metadata.codex_calls,
    ).catch(() => view.report)
    if (unfinishedStatuses.has(full.status)) return
    const serialized = JSON.stringify(full)
    if (encoder.encode(serialized).byteLength > valueLimit) return
    await ref.stub
      .saveTurnReport({
        ...(epoch === undefined ? {} : { epoch }),
        report: serialized,
        request_id: requestId,
        scope,
      })
      .catch(() => undefined)
  }

  function takeSpare(request: Contracts.SpareSocket['request']): Contracts.SpareSocket | undefined {
    const key = spareKey(request)
    const list = spares.get(key)
    if (!list?.length) return undefined
    const now = Date.now()
    while (list.length > 0) {
      const candidate = list.shift()!
      if (candidate.expiresAt > now) {
        if (list.length === 0) spares.delete(key)
        return candidate.spare
      }
      try {
        candidate.spare.socket.close(1000, 'idle')
      } catch {}
    }
    spares.delete(key)
    return undefined
  }

  function keepSpare(spare: Contracts.SpareSocket, lingerMs: number): void {
    if (lingerMs <= 0) {
      try {
        spare.socket.close(1000, 'idle')
      } catch {}
      return
    }
    const key = spareKey(spare.request)
    const list = spares.get(key) ?? []
    list.push({ expiresAt: Date.now() + lingerMs, spare })
    spares.set(key, list)
  }

  async function buildShell(
    sql: Contracts.SqlHost,
    scope: string,
    env: E,
    descriptor: App.SessionDescriptor,
    authority: App.SessionAuthority,
    cellFetch: typeof fetch,
  ): Promise<Bash.Bash | undefined> {
    if (app.workspace === false || descriptor.executor_id) return undefined
    const workspace = app.workspace
    const storage = SqlFileSystem.create(sql, {
      maxFileBytes: workspace?.maxFileBytes ?? workspaceFileBytes,
      scope,
    })
    const fs = workspace?.mounts
      ? Mount.create(storage, { mounts: workspace.mounts(authority, env) })
      : storage
    const resolved = await workspace?.resolve?.({ authority, env, fs })
    const cwd = resolved?.cwd ?? workspace?.cwd ?? '/workspace'
    const baseEnv =
      typeof workspace?.env === 'function' ? await workspace.env(authority, env) : workspace?.env
    const shellEnv = baseEnv || resolved?.env ? { ...baseEnv, ...resolved?.env } : undefined
    const commands =
      typeof workspace?.commands === 'function'
        ? workspace.commands(authority, env)
        : workspace?.commands
    const pythonModule =
      workspace?.pythonModule && workspace.pythonModule !== false
        ? workspace.pythonModule
        : undefined
    const sci = workspace?.pythonSci?.(env)
    const python =
      pythonModule || sci || workspace?.pythonUnavailable
        ? {
            cpuMs: workspace?.pythonCpuMs ?? pythonCpuMs,
            data: workspace?.pythonData ? () => workspace.pythonData!(env) : () => assetData(env),
            module: pythonModule,
            ...sciOption(sci),
            stepsPerMs: pythonStepsPerMs,
            unavailable: workspace?.pythonUnavailable,
          }
        : undefined
    return Bash.create({
      ...(commands ? { commands } : {}),
      cwd,
      ...(shellEnv ? { env: shellEnv } : {}),
      fetch: cellFetch,
      ...(workspace?.files ? { files: workspace.files } : {}),
      fs,
      github: { archive: false, ...workspace?.github },
      limits: { maxMemoryBytes: workspaceMemoryBytes, ...workspace?.limits },
      ...(workspace?.psh ? { psh: workspace.psh } : {}),
      ...(python ? { python } : {}),
      wasm: { interpreter },
    })
  }

  function buildMcp(authority: App.SessionAuthority, env: E) {
    const rawServers = app.mcp?.servers
    const servers =
      typeof rawServers === 'function' ? rawServers(authority, env) : (rawServers ?? [])
    const sessionFetch: SessionOptions.Fetch = app.mcp?.fetch
      ? app.mcp.fetch(authority, env)
      : (input, init) => fetch(input, init)
    return {
      fetch: (subagent?: Contracts.Subagent): SessionOptions.Fetch =>
        app.mcp?.fetch ? app.mcp.fetch(authority, env, subagent) : sessionFetch,
      servers: [...servers],
      session: sessionFetch,
      store: app.mcp?.store?.(env),
    }
  }

  function buildCellFetch(authority: App.SessionAuthority, env: E) {
    const token = app.github?.token
    const base = (subagent?: Contracts.Subagent): typeof fetch => {
      const raw = app.codeMode?.fetch
        ? app.codeMode.fetch(authority, env, subagent)
        : GitHub.archives(fetch)
      const authed = token
        ? GitHub.wrap(raw, {
            token: () => token(env, authority),
          })
        : raw
      return Egress.guard(authed)
    }
    const cell = base()
    return {
      cell,
      guarded: (subagent: Contracts.Subagent) => base(subagent),
    }
  }

  function subscribing(
    descriptor: App.SessionDescriptor,
    input: Record<string, unknown>,
    env: E,
  ): Subscribing | undefined {
    const provider =
      (input.provider as Contracts.ModelProvider | undefined) ?? descriptor.provider ?? 'claude'
    const model = (input.model as string | undefined) ?? descriptor.model
    const wireProvider = Contracts.wireProvider(provider, model)
    const payer = (input.payer as Contracts.Payer | undefined) ?? descriptor.payer
    if (!subscribes || payer === 'deployment' || payer === 'wallet') return undefined
    const result = Promise.resolve(subscribes(descriptor.account_id, env, wireProvider, model))
    result.catch(() => undefined)
    return { model, provider: wireProvider, result }
  }

  async function resolveSubscription(
    descriptor: App.SessionDescriptor,
    provider: Contracts.ModelProvider,
    model: string | undefined,
    payer: Contracts.Payer | undefined,
    env: E,
    started?: Subscribing,
  ): Promise<void> {
    if (!subscribes || payer === 'deployment' || payer === 'wallet') return
    const wireProvider = Contracts.wireProvider(provider, model)
    const result =
      started?.provider === wireProvider && started.model === model
        ? await started.result
        : await subscribes(descriptor.account_id, env, wireProvider, model)
    if (wireProvider === 'codex') descriptor.codex_subscription = result
    descriptor.subscription = result
  }

  async function openRuntime(openOptions: {
    attachedHands: Lease.AttachedHand[]
    descriptor: App.SessionDescriptor
    env: E
    epoch: number
    readOnly?: boolean | undefined
    ref: RunnerRef<E>
    scope: string
    sessionDate: string
    sessionId: string
    sql: Contracts.SqlHost
    stub: AgentSessionStub
  }): Promise<AgentRuntime.AgentRuntime> {
    const { descriptor, env, ref, scope, sessionId, sql } = openOptions
    const provider = descriptor.provider ?? 'claude'
    const model = descriptor.model ?? defaultModel(env, provider)
    const parent = ref.child
      ? (JSON.parse(ref.child.parent) as { account_id: string; session_name: string })
      : undefined
    const authority: App.SessionAuthority = {
      account_id: descriptor.account_id,
      ...(descriptor.executor_id ? { executor_id: descriptor.executor_id } : {}),
      session_id: ref.child ? ref.child.parent_session_id : sessionId,
      session_name: parent ? parent.session_name : descriptor.session_name,
    }
    const parentRuntime = () =>
      ref.child ? warm.get(parentKey(ref.child, ref.scope))?.runtime : undefined
    const both = app.harnesses === 'both' && (provider === 'claude' || provider === 'codex')
    const other: 'claude' | 'codex' = provider === 'codex' ? 'claude' : 'codex'
    const limits = await app.limits?.({ authority, model, provider }, env)
    const otherLimits = both
      ? await app.limits?.(
          {
            authority,
            model: defaultModel(env, other),
            provider: other,
          },
          env,
        )
      : undefined
    const enabled = !!descriptor.executor_id
    const handsMode =
      app.hands === 'always' || (app.hands === 'attached' && openOptions.attachedHands.length > 0)
    const mcp = {
      ...buildMcp(authority, env),
      waitUntil: (promise: Promise<unknown>) => {
        if (ref.waitUntil) ref.waitUntil(promise)
        else void promise
      },
    }
    const cellFetch = buildCellFetch(authority, env)
    const shell = openOptions.readOnly
      ? undefined
      : await buildShell(sql, scope, env, descriptor, authority, cellFetch.cell)
    const wireProvider = Contracts.wireProvider(provider, model)
    const codexEndpoint =
      wireProvider === 'codex' && descriptor.subscription
        ? 'https://chatgpt.com/backend-api/codex'
        : 'https://api.openai.com/v1'
    const lingerMs = modelSocketLingerMs

    let outboundFailed = false
    const outboundConnecting = enabled
      ? Executor.connect(egress(env), {
          authority,
          policy: {
            max_frame_bytes: remoteMaxFrameBytes,
            timeout_ms: remoteTimeoutMs,
          },
        }).then((connected) => {
          void connected.closed.then(() => {
            outboundFailed = true
          })
          return connected
        })
      : undefined

    const handExecutors = new Map<string, SessionOptions.HandExecutor>()
    ref.releaseHands = () => {
      for (const executor of handExecutors.values()) {
        ;(executor as unknown as { release?: () => void }).release?.()
      }
    }
    const remoteHandExecutor = (connection: string): SessionOptions.HandExecutor => {
      const existing = handExecutors.get(connection)
      if (existing) return existing
      let owner: unknown = null
      const proxy = {
        catalog: undefined,
        claim(next: unknown) {
          owner = next
        },
        closed: new Promise<void>(() => {}),
        async dispose() {},
        async execute(request: Contracts.RemoteRequest, id: number) {
          const call = ref.stub.handExecute({
            connection,
            epoch: ref.epoch,
            id,
            request,
            scope: ref.scope,
          })
          ref.handPending.add(call)
          void call.finally(() => ref.handPending.delete(call))
          const result = await call
          if (result.kind === 'stale')
            throw new RemoteSql.StaleLeaseError({ current: result.epoch, epoch: ref.epoch })
          if (result.kind === 'refused') throw new Contracts.RemoteRefusalError(result.error)
          return result.value
        },
        failure: undefined,
        owns(candidate: unknown) {
          return owner === null || owner === candidate
        },
        async ready() {},
        rebind() {
          return false
        },
        refuse() {},
        reject() {},
        release() {
          owner = {}
        },
        socket: undefined as unknown as WebSocket,
      } as unknown as SessionOptions.HandExecutor
      handExecutors.set(connection, proxy)
      return proxy
    }

    const host: SessionOptions.Host = {
      blocked: () =>
        ref.abort.signal.aborted ||
        (ref.current === undefined ? ref.cancelled.size > 0 : ref.cancelled.has(ref.current)),
      chaos(name) {
        if (!app.chaos) return
        void ref.stub.takeCrash().then(
          (after) => {
            if (after !== null)
              setTimeout(() => {
                const reason = new Error(`chaos: the runner was reset during ${name}`)
                ref.stub = new Proxy({} as AgentSessionStub, {
                  get: (_, key) => (key === 'then' ? undefined : () => Promise.reject(reason)),
                })
                ref.abort.abort(reason)
                void evictAccountSession(descriptor.account_id, descriptor.session_name)
              }, after)
          },
          () => undefined,
        )
      },
      children: {
        async cancel(id, requestId) {
          const active = driving.get(childKey(ref, id))
          if (active && active.requestId === requestId) {
            active.cancelled.add(requestId)
            active.abort.abort(new Error('turn cancelled'))
          }
          await (await childStub(ref, id)).cancelTurn({ request_id: requestId, scope: ref.scope })
        },
        async close(id) {
          ref.childSpecs.delete(id)
          const key = childKey(ref, id)
          if (!driving.has(key)) await evict(key)
        },
        open(spec) {
          ref.childSpecs.set(spec.session_id, spec)
        },
        async pending(id) {
          return (await childStub(ref, id)).childPending()
        },
        async run(id, requestId, prompt, revision) {
          const notice = ref.childNotices.find(
            (entry) => entry.session_id === id && entry.request_id === requestId,
          )
          if (notice) {
            ref.childNotices = ref.childNotices.filter((entry) => entry !== notice)
            return notice.turn
          }
          const key = `${childKey(ref, id)}\0${requestId}`
          const spec = ref.childSpecs.get(id)
          const run =
            childRuns.get(key) ??
            (spec &&
              startChild(ref, {
                id,
                key,
                parentSessionId: sessionId,
                prompt,
                requestId,
                revision,
                spec,
              }))
          if (!run) return { detail: `remote child ${id} is not open`, status: 'failed' }
          const started = await run.started
          if (!run.turn) return started
          childRuns.delete(key)
          return run.turn
        },
        async steer(id, requestId, steerId, prompt) {
          const active = driving.get(childKey(ref, id))
          if (!active || active.requestId !== requestId) return false
          const steer = steerId ?? crypto.randomUUID()
          const queued = await (
            await childStub(ref, id)
          ).enqueueSteer({ prompt, request_id: steer, scope: ref.scope })
          if (!queued.accepted || queued.id === undefined) return queued.accepted
          await active.steer({
            created_at: Date.now(),
            id: queued.id,
            prompt,
            request_id: steer,
            scope: ref.scope,
          })
          return true
        },
        async wait(id, requestId) {
          const key = `${childKey(ref, id)}\0${requestId}`
          const run = childRuns.get(key)
          if (!run) throw new Error(`remote child ${id} runs no turn ${requestId}`)
          const turn = await run.done
          childRuns.delete(key)
          return turn
        },
      },
      count() {},
      diagnostic() {},
      dispatched() {},
      dispatching() {},
      async durable() {},
      egress: () => egress(ref.env),
      finishing: () => ({}),
      grant: () => ref.descriptor.grant,
      hand: {
        active() {},
        async allowed(connection: string) {
          const checked = await ref.stub.handAllowed({
            connection,
            epoch: ref.epoch,
            scope: ref.scope,
          })
          if (checked.kind === 'stale')
            throw new RemoteSql.StaleLeaseError({ current: checked.epoch, epoch: ref.epoch })
          return checked.allowed
        },
        cancel(id: number) {
          const cancelling = ref.stub.handCancel({ epoch: ref.epoch, id }).catch(() => undefined)
          ref.handCancels.add(cancelling)
          void cancelling.finally(() => ref.handCancels.delete(cancelling))
        },
        executor(connection: string) {
          const exact = ref.attachedHands.find((entry) => entry.connection === connection)
          if (exact) return remoteHandExecutor(exact.connection)
          const hash = connection.lastIndexOf('#')
          const hand = hash > 0 ? connection.slice(0, hash) : connection
          const renamed = ref.attachedHands.find((entry) => entry.hand === hand)
          return remoteHandExecutor(renamed ? renamed.connection : connection)
        },
        async record(connection: string, request: Contracts.RemoteRequest) {
          const recorded = await ref.stub.handRecord({
            connection,
            epoch: ref.epoch,
            request,
            scope: ref.scope,
          })
          if (recorded.kind === 'stale')
            throw new RemoteSql.StaleLeaseError({ current: recorded.epoch, epoch: ref.epoch })
        },
        async recover(request: { call_id?: unknown; session_id?: unknown }) {
          const recovered = await ref.stub.handRecover({
            call_id: request.call_id,
            epoch: ref.epoch,
            scope: ref.scope,
            session_id: request.session_id,
          })
          if (recovered.kind === 'stale')
            throw new RemoteSql.StaleLeaseError({ current: recovered.epoch, epoch: ref.epoch })
          return recovered.frame === null ? null : { frame: recovered.frame }
        },
      },
      modelStarted() {},
      signal: () => ref.abort.signal,
      parent: {
        async subagent() {
          const runtime = parentRuntime()
          return runtime && ref.child ? runtime.children.subagent(ref.child.spec.session_id) : null
        },
        async tool(name, input, context) {
          const runtime = parentRuntime()
          if (!runtime || !ref.child) throw new Error('parent session is not open')
          return runtime.children.tool(ref.child.spec.session_id, name, input, context)
        },
      },
      sleep: undefined,
      spares: {
        adopt: async () => undefined,
        keep: (spare) => keepSpare(spare, lingerMs),
        park() {},
        take: (request) => takeSpare(request),
      },
    }

    const memoryBudget = runtimeMemoryBudgetBytes
    const runtime = await AgentRuntime.instantiate(wasm, sql, {
      ...(openOptions.readOnly
        ? {}
        : { blobs: RemoteSql.blobs(() => ref.stub, { epoch: openOptions.epoch }) }),
      live: (events) => ref.live(events),
      log_retained_turns: app.retainedTurns,
      memory_budget: memoryBudget,
      published: (events, bytes) => ref.published(events, bytes),
      reads: runnerReads,
      resume: true,
      wake() {},
    })

    const cfg = SessionOptions.config(descriptor, {
      app,
      attached: openOptions.attachedHands,
      both,
      child: ref.child,
      codexEndpoint,
      date: () => openOptions.sessionDate,
      enabled,
      env,
      hands: handsMode,
      limits,
      mcpServers: mcp.servers,
      model,
      other,
      otherLimits,
      provider,
      scope,
      sessionId,
      shell,
    })

    const rtOptions = SessionOptions.runtime(descriptor, {
      app,
      authority,
      child: ref.child,
      codexEndpoint,
      env,
      fetch: cellFetch,
      host,
      mcp,
      outbound: {
        cancel(id: number) {
          void outboundConnecting?.then(
            (exec) => exec.cancel?.(id),
            () => undefined,
          )
        },
        connecting: outboundConnecting,
        failed: () => outboundFailed,
      },
      shell,
      valueLimit,
    })

    try {
      await runtime.open(cfg, rtOptions)
      if (!openOptions.readOnly) ref.syncHands = () => syncHands(runtime, ref, scope)
      return runtime
    } catch (error) {
      ref.releaseHands()
      await runtime.dispose().catch(() => undefined)
      const pending = [...ref.handCancels, ...ref.handPending]
      if (pending.length > 0) await Promise.allSettled(pending)
      if (outboundConnecting) {
        await outboundConnecting.then((exec) => exec.dispose?.()).catch(() => undefined)
      }
      throw error
    }
  }

  function applySideband(ref: RunnerRef<E>, sideband: Lease.Sideband): Promise<void> | void {
    ref.watched = sideband.watched
    for (const id of sideband.cancelled) {
      ref.cancelled.add(id)
      if (ref.current === undefined || ref.current === id)
        ref.abort.abort(new Error('turn cancelled'))
    }
    if (sideband.pending_steers.length > 0) {
      const seen = new Set(ref.pendingSteers.map((steer) => steer.id))
      for (const steer of sideband.pending_steers) {
        if (!seen.has(steer.id) && !ref.takenSteers.has(steer.id)) ref.pendingSteers.push(steer)
      }
    }
    if (sideband.hand_version > ref.handVersion) {
      ref.handVersion = sideband.hand_version
      return ref.syncHands?.()
    }
  }

  async function syncHands(
    runtime: AgentRuntime.AgentRuntime,
    ref: RunnerRef<E>,
    scope: string,
  ): Promise<void> {
    if (ref.handVersion === ref.syncedHandVersion) return
    if (ref.handSync) {
      await ref.handSync
      if (ref.handVersion === ref.syncedHandVersion) return
    }
    const run = (async () => {
      while (ref.handVersion !== ref.syncedHandVersion) {
        const targetVersion = ref.handVersion
        const listed = await ref.stub.handList({ scope })
        const previous = new Map(ref.attachedHands.map((entry) => [entry.connection, entry]))
        const currentByHand = new Map(listed.hands.map((entry) => [entry.hand, entry]))
        ref.attachedHands = listed.hands
        ref.handVersion = Math.max(ref.handVersion, listed.version)
        ref.syncedHandVersion = Math.max(targetVersion, listed.version)
        // Attach replacements before detaching superseded connections so named hands
        // never disappear from the runtime executor table mid-reconnect. Keep a
        // disconnected hand's slot registered while no replacement exists yet so
        // tool calls enter the DO's waitForHand reconnect window instead of failing
        // immediately in WASM with "hand ... is not connected; nothing was dispatched".
        for (const entry of listed.hands) {
          if (!previous.has(entry.connection)) {
            await runtime.attach(entry.hand, entry.connection).catch(() => undefined)
          }
        }
        for (const [connection, old] of previous) {
          const replacement = currentByHand.get(old.hand)
          if (replacement && replacement.connection !== connection) {
            await runtime.detach(connection).catch(() => undefined)
          }
        }
      }
    })()
    ref.handSync = run
    try {
      await run
    } finally {
      if (ref.handSync === run) ref.handSync = undefined
    }
  }

  // A queued steer leaves pending_steers only once the turn that holds it has finished,
  // since neither a steer into a running turn nor a follow-up turn is durable before then.
  function takeSteer(ref: RunnerRef<E>, requestId: string, id: number): void {
    ref.takenSteers.add(id)
    ref.steerAcks.set(requestId, [...(ref.steerAcks.get(requestId) ?? []), id])
  }

  async function ackSteers(ref: RunnerRef<E>, ids: readonly number[]): Promise<void> {
    if (ids.length > 0)
      await ref.stub.ackSteers({ epoch: ref.epoch, ids: [...ids] }).catch(() => undefined)
  }

  async function ackFinished(ref: RunnerRef<E>, requestId: string): Promise<void> {
    const ids = ref.steerAcks.get(requestId)
    if (!ids) return
    ref.steerAcks.delete(requestId)
    await ackSteers(ref, ids)
  }

  // A steer the POST /turns handler already wrote to pending_steers goes straight into the
  // running turn, taken and acked like a sideband steer: it leaves pending_steers only once
  // the turn that took it finishes. One the turn does not take waits for the drive loop.
  function steerRunning(
    runtime: AgentRuntime.AgentRuntime,
    ref: RunnerRef<E>,
    entry: ActiveDrive,
    steer: Lease.PendingSteer,
  ): Promise<void> {
    if (ref.takenSteers.has(steer.id) || ref.pendingSteers.some((queued) => queued.id === steer.id))
      return Promise.resolve()
    ref.takenSteers.add(steer.id)
    const steering = runtime
      .steer(steer.request_id, steer.prompt)
      .catch(() => false)
      .then((applied) => {
        if (applied) return takeSteer(ref, entry.requestId, steer.id)
        ref.takenSteers.delete(steer.id)
        ref.pendingSteers.push(steer)
      })
    ref.steering.add(steering)
    return steering.finally(() => ref.steering.delete(steering))
  }

  // The drive loop waits for direct steers in flight before it acks or moves past a turn,
  // so a steer is recorded against the turn that took it before that turn's ack.
  async function settleSteering(ref: RunnerRef<E>): Promise<void> {
    while (ref.steering.size > 0) await Promise.all(ref.steering)
  }

  // pending_steers keeps a steer until the turn that took it finishes, so after a crash it can
  // hold a steer the turn's log already has: that one was delivered and runs no turn of its own.
  function logged(runtime: AgentRuntime.AgentRuntime, steer: Lease.PendingSteer): Promise<boolean> {
    return runtime.steered(steer.request_id, steer.prompt).catch(() => false)
  }

  async function drainSteers(
    runtime: AgentRuntime.AgentRuntime,
    ref: RunnerRef<E>,
    scope: string,
    activeId: string,
  ): Promise<Lease.PendingSteer[]> {
    const unhandled: Lease.PendingSteer[] = []
    if (ref.pendingSteers.length === 0) return unhandled
    const batch = ref.pendingSteers.splice(0)
    const done: number[] = []
    for (const steer of batch) {
      if (await logged(runtime, steer)) {
        takeSteer(ref, activeId, steer.id)
        continue
      }
      const existing = await runtime.turn(scope, steer.request_id).catch(() => null)
      if (existing) {
        if (unfinishedStatuses.has(existing.report.status))
          takeSteer(ref, steer.request_id, steer.id)
        else done.push(steer.id)
        continue
      }
      const applied = await runtime.steer(steer.request_id, steer.prompt).catch(() => false)
      if (applied) takeSteer(ref, activeId, steer.id)
      else unhandled.push(steer)
    }
    await ackSteers(ref, done)
    return unhandled
  }

  async function driveToCompletion(driveOptions: {
    activeKey: string
    descriptor: App.SessionDescriptor
    ref: RunnerRef<E>
    remoteSql: RemoteSql.Host
    requestId: string
    runtime: AgentRuntime.AgentRuntime
    scope: string
    sessionId: string
    slice?: { maxDurationMs: number; yielded: boolean } | undefined
  }): Promise<Contracts.TurnReport> {
    const { activeKey, descriptor, ref, remoteSql, requestId, runtime, scope, sessionId, slice } =
      driveOptions
    const startedAt = Date.now()
    const driveEntry: ActiveDrive = {
      abort: ref.abort,
      cancelApplied: new Set<string>(),
      cancelled: ref.cancelled,
      cancelRequested: new Set<string>(),
      done: Promise.resolve(),
      epoch: ref.epoch,
      evictApplied: false,
      evicting: false,
      hasHeartbeat: Boolean(ref.stub.heartbeat),
      lastHeartbeatAt: startedAt,
      lastProgressAt: startedAt,
      release: () => {},
      requestId,
      runtime,
      steer: (steer) => steerRunning(runtime, ref, driveEntry, steer),
    }

    let resolveDone!: () => void
    driveEntry.done = new Promise<void>((resolve) => {
      resolveDone = resolve
    })
    driving.set(activeKey, driveEntry)
    syncActive(activeKey)

    const heartbeatMs = Math.max(25, Math.floor(effectiveRecoveryDelayMs / 3))
    // A cancel for the running turn reaches this drive through the heartbeat, so the runtime's own
    // cancel, which ends a model call still streaming, runs in the request context that drives it.
    const cancelling = new Set<string>()
    const cancelNow = async (id: string) => {
      if (cancelling.has(id)) return
      cancelling.add(id)
      ref.cancelled.add(id)
      try {
        await runtime.cancel(scope, id, {}).catch(() => undefined)
      } finally {
        driveEntry.cancelApplied.add(id)
      }
    }
    let evictingStarted = false
    const evictNow = () => {
      if (!ref.abort.signal.aborted) ref.abort.abort(new Error('session evicted'))
      if (evictingStarted) return
      evictingStarted = true
      ref.releaseHands()
      void settledWithin(runtime.dispose().catch(() => undefined))
        .finally(() => {
          const isolateId = runtimeIsolateIds.get(runtime)
          if (isolateId !== undefined) {
            runtimeIsolateIds.delete(runtime)
            IsolateMemory.unregister(isolateId)
          }
          driveEntry.evictApplied = true
        })
    }
    const cancelPoll = setInterval(() => {
      if (driveEntry.evicting) {
        evictNow()
        return
      }
      const id = driveEntry.requestId
      if (driveEntry.cancelRequested.has(id) && !cancelling.has(id)) void cancelNow(id)
    }, 5)
    if (typeof (cancelPoll as unknown as { unref?: () => void }).unref === 'function') {
      ;(cancelPoll as unknown as { unref: () => void }).unref()
    }
    const sendHeartbeat = (id: string) => {
      if (!ref.stub.heartbeat) return
      void ref.stub
        .heartbeat({ epoch: ref.epoch, request_id: id })
        .then(async (res) => {
          if (res.kind === 'stale') {
            ref.abort.abort(new Error('runner lease moved'))
            return
          }
          const now = Date.now()
          driveEntry.lastHeartbeatAt = now
          driveEntry.lastProgressAt = now
          if (typeof res.hand_version === 'number' && res.hand_version > ref.handVersion) {
            ref.handVersion = Math.max(ref.handVersion, res.hand_version)
            void ref.syncHands?.()
          }
          const currentId = driveEntry.requestId
          if (!res.cancelled?.includes(currentId) || cancelling.has(currentId)) return
          await cancelNow(currentId)
        })
        .catch((error) => {
          if (/session deleted/i.test(String(error))) {
            driveEntry.evicting = true
            evictNow()
          }
        })
    }
    const heartbeat = ref.stub.heartbeat
      ? setInterval(() => {
          sendHeartbeat(driveEntry.requestId)
        }, heartbeatMs)
      : undefined
    if (heartbeat && typeof (heartbeat as unknown as { unref?: () => void }).unref === 'function') {
      ;(heartbeat as unknown as { unref: () => void }).unref()
    }
    let released = false
    const releaseDrive = () => {
      if (released) return
      released = true
      clearInterval(cancelPoll)
      if (heartbeat !== undefined) clearInterval(heartbeat)
      if (driving.get(activeKey) === driveEntry) driving.delete(activeKey)
      syncActive(activeKey)
      ref.current = undefined
      resolveDone()
    }
    driveEntry.release = releaseDrive

    let appliedThinking = descriptor.thinking
    const sliceStartedAt = Date.now()
    let sliceSteps = 0
    try {
      for (;;) {
        driveEntry.lastProgressAt = Date.now()
        if (driveEntry.evicting || ref.abort.signal.aborted) throw new Error('session evicted')
        if (slice && sliceSteps > 0 && Date.now() - sliceStartedAt >= slice.maxDurationMs) {
          slice.yielded = true
          break
        }
        const pending = await runtime.pending(scope)
        const next = pending[0]
        if (!next) {
          if (await runtime.settle()) break
          await new Promise((resolve) => setTimeout(resolve, 10))
          continue
        }
        const activeId = next.report.request_id
        driveEntry.requestId = activeId
        ref.current = activeId
        if (ref.cancelled.has(activeId)) {
          await runtime.cancel(scope, activeId, {}).catch(() => undefined)
          await persistTurnReport({
            env: ref.env,
            epoch: ref.epoch,
            ref,
            requestId: activeId,
            runtime,
            scope,
            sessionId,
          })
          await ref.stub
            .clearCancelled({ epoch: ref.epoch, request_id: activeId })
            .catch(() => undefined)
          ref.cancelled.delete(activeId)
          continue
        }

        if (activeId !== requestId) {
          remoteSql.commitNext({ clear_pending_turn: activeId })
        }
        const wanted = (next.metadata as { thinking?: unknown } | null)?.thinking
        if (
          typeof wanted === 'string' &&
          thinkingLevels.includes(wanted as Contracts.Thinking) &&
          wanted !== appliedThinking
        ) {
          await runtime.setThinking(wanted as Contracts.Thinking)
          appliedThinking = wanted as Contracts.Thinking
          ref.descriptor.thinking = appliedThinking
        }
        await syncHands(runtime, ref, scope)
        const driven = await runtime.drive(activeId)
        sliceSteps++
        await syncHands(runtime, ref, scope)
        await settleSteering(ref)
        const unhandledSteers = await drainSteers(runtime, ref, scope, activeId)
        if (unhandledSteers.length > 0) ref.pendingSteers.unshift(...unhandledSteers)
        if (driven.finished) await ackFinished(ref, activeId)
        if (driven.finished) {
          await persistTurnReport({
            env: ref.env,
            epoch: ref.epoch,
            ref,
            requestId: activeId,
            runtime,
            scope,
            sessionId,
          })
        }
        if (driven.finished && ref.cancelled.has(activeId)) {
          ref.cancelled.delete(activeId)
          await ref.stub
            .clearCancelled({ epoch: ref.epoch, request_id: activeId })
            .catch(() => undefined)
        }

        if (driven.retry) throw new Error('turn requires reopen')
        if (driven.finished) {
          if (ref.pendingSteers.length > 0) {
            const followups = ref.pendingSteers.splice(0)
            for (const steer of followups) {
              await runtime.submit(scope, {
                metadata: descriptor,
                prompt: steer.prompt,
                request_id: steer.request_id,
              })
              takeSteer(ref, steer.request_id, steer.id)
            }
            continue
          }
          const settled = await runtime.settle()
          if (settled && (await runtime.pending(scope)).length === 0) break
          if (!settled && (await runtime.pending(scope)).length === 0) {
            await new Promise((resolve) => setTimeout(resolve, 10))
            continue
          }
        }
        if (driven.waiting) await new Promise((resolve) => setTimeout(resolve, 10))
      }

      await settleSteering(ref)
      if (ref.pendingSteers.length > 0) {
        const leftover = ref.pendingSteers.splice(0)
        const acked: number[] = []
        for (const steer of leftover) {
          const submitted = await runtime.submit(scope, {
            metadata: descriptor,
            prompt: steer.prompt,
            request_id: steer.request_id,
          })
          ref.takenSteers.add(steer.id)
          acked.push(steer.id)
          if (submitted.submitted === 'accepted') {
            for (;;) {
              const driven = await runtime.drive(steer.request_id)
              if (driven.retry) throw new Error('turn requires reopen')
              if (driven.finished) {
                await persistTurnReport({
                  env: ref.env,
                  epoch: ref.epoch,
                  ref,
                  requestId: steer.request_id,
                  runtime,
                  scope,
                  sessionId,
                })
                break
              }
              if (driven.waiting) await new Promise((resolve) => setTimeout(resolve, 10))
            }
          }
        }
        if (acked.length > 0)
          await ref.stub.ackSteers({ epoch: ref.epoch, ids: acked }).catch(() => undefined)
      }

      if (driveEntry.evicting) throw new Error('session evicted')
      if (slice?.yielded) return undefined as unknown as Contracts.TurnReport
      await runtime.snapshot({ gates: snapshotGates }).catch(() => undefined)
      await releaseChildAlarm(ref)
      const found = await runtime.turn(scope, requestId)
      if (!found) throw new Error(`turn ${requestId} finished without a report`)
      void remoteSql
      return found.report
    } finally {
      releaseDrive()
      if (driveEntry.evicting) {
        await retireRuntime(ref, runtime)
      }
      if (warm.size > defaultMaxWarmSessions || app.workspace !== false) {
        void evictOldest(
          runtimeMemoryBudgetBytes,
          app.workspace === false ? defaultMaxWarmSessions : 1,
        )
      }
    }
  }

  async function runQueued(queuedOptions: {
    activeKey: string
    queued: readonly Lease.PendingTurn[]
    ref: RunnerRef<E>
    remoteSql: RemoteSql.Host
    runtime: AgentRuntime.AgentRuntime
    scope: string
    sessionId: string
    slice?: { maxDurationMs: number; yielded: boolean } | undefined
  }): Promise<void> {
    const { ref, remoteSql, runtime, scope } = queuedOptions
    for (const queued of queuedOptions.queued) {
      if (queuedOptions.slice?.yielded) break
      const existing = await runtime.turn(scope, queued.request_id).catch(() => null)
      if (existing && !unfinishedStatuses.has(existing.report.status)) {
        remoteSql.commitNext({ clear_pending_turn: queued.request_id })
        continue
      }

      const parsed = (() => {
        try {
          return JSON.parse(queued.input) as Record<string, unknown>
        } catch {
          return {}
        }
      })()
      if (typeof parsed.prompt !== 'string' || !parsed.prompt) continue
      shapeTurn(ref.descriptor, parsed)
      if (
        typeof parsed.thinking === 'string' &&
        thinkingLevels.includes(parsed.thinking as Contracts.Thinking)
      ) {
        await runtime.setThinking(parsed.thinking as Contracts.Thinking)
        ref.descriptor.thinking = parsed.thinking as Contracts.Thinking
      }
      const images =
        app.workspace === false ||
        !Array.isArray(parsed.images) ||
        parsed.images.length === 0 ||
        !parsed.images.every((path): path is string => typeof path === 'string') ||
        (ref.descriptor.provider === 'codex' && workersAiModel(ref.descriptor.model))
          ? []
          : await Files.promptImages(SqlFileSystem.create(remoteSql, { scope }), parsed.images, {
              root: app.workspace?.cwd ?? '/workspace',
            })
      await runtime.submit(scope, {
        ...(parsed.hand === undefined ? {} : { hand: parsed.hand as string }),
        ...(images.length ? { images } : {}),
        ...(Number.isSafeInteger(parsed.instruction_revision)
          ? { instruction_revision: parsed.instruction_revision as number }
          : {}),
        metadata: ref.descriptor,
        prompt: parsed.prompt,
        request_id: queued.request_id,
      })
      remoteSql.commitNext({ clear_pending_turn: queued.request_id })
      await driveToCompletion({
        activeKey: queuedOptions.activeKey,
        descriptor: ref.descriptor,
        ref,
        remoteSql,
        requestId: queued.request_id,
        runtime,
        scope,
        sessionId: queuedOptions.sessionId,
        slice: queuedOptions.slice,
      })
      if (queuedOptions.slice?.yielded) break
    }
  }

  async function applyThinking(
    runtime: AgentRuntime.AgentRuntime,
    thinking: Contracts.Thinking,
  ): Promise<Response | undefined> {
    try {
      await runtime.setThinking(thinking)
      return undefined
    } catch (error) {
      if (error instanceof RemoteSql.StaleLeaseError || !runtime.reusable) throw error
      return json({ error: error instanceof Error ? error.message : String(error) }, 400)
    }
  }

  function validateImmutableBindings(
    metadata: Record<string, string>,
    initialized: boolean,
    input: Record<string, unknown>,
    descriptor: App.SessionDescriptor,
  ): Response | undefined {
    const storedExecutor = metadata.executor
    const boundExecutor = storedExecutor ?? (initialized ? '' : undefined)
    if (
      boundExecutor !== undefined &&
      input.executor !== undefined &&
      input.executor !== boundExecutor
    )
      return json({ error: 'session executor is immutable; create a new session' }, 409)
    const executor = (input.executor as string | undefined) ?? boundExecutor ?? ''
    descriptor.executor_id = executor || undefined
    descriptor.hand =
      input.hand !== undefined
        ? (input.hand as string | undefined)
        : typeof input.prompt === 'string'
          ? undefined
          : metadata.hand || undefined

    const boundProvider =
      (metadata.model_provider as Contracts.ModelProvider | undefined) ??
      (initialized ? 'claude' : undefined)
    const provider =
      (input.provider as Contracts.ModelProvider | undefined) ?? boundProvider ?? 'claude'
    if (
      boundProvider !== undefined &&
      input.provider !== undefined &&
      input.provider !== boundProvider
    )
      return json({ error: 'session provider is immutable; create a new session' }, 409)
    descriptor.provider = provider

    const boundModel = metadata.model ?? (initialized ? null : undefined)
    if (boundModel !== undefined && input.model !== undefined && input.model !== boundModel)
      return json({ error: 'session model is immutable; create a new session' }, 409)
    descriptor.model =
      (input.model as string | undefined) ?? (boundModel === null ? undefined : boundModel)

    const boundPayer = metadata.payer as Contracts.Payer | undefined
    if (boundPayer !== undefined && input.payer !== undefined && input.payer !== boundPayer)
      return json({ error: 'session payer is immutable; create a new session' }, 409)
    descriptor.payer = (input.payer as Contracts.Payer | undefined) ?? boundPayer

    const boundCodexOrch = (metadata.codex_orchestration ??
      (initialized ? 'code_mode' : undefined)) as Contracts.CodexOrchestration | undefined
    if (
      boundCodexOrch !== undefined &&
      input.codex_orchestration !== undefined &&
      input.codex_orchestration !== boundCodexOrch
    )
      return json({ error: 'session codex_orchestration is immutable; create a new session' }, 409)
    descriptor.codex_orchestration =
      (input.codex_orchestration as Contracts.CodexOrchestration | undefined) ?? boundCodexOrch

    const boundClaudeOrch = (metadata.claude_orchestration ??
      (initialized ? 'code_mode' : undefined)) as Contracts.ClaudeOrchestration | undefined
    if (
      boundClaudeOrch !== undefined &&
      input.claude_orchestration !== undefined &&
      input.claude_orchestration !== boundClaudeOrch
    )
      return json({ error: 'session claude_orchestration is immutable; create a new session' }, 409)
    descriptor.claude_orchestration =
      (input.claude_orchestration as Contracts.ClaudeOrchestration | undefined) ?? boundClaudeOrch

    const storedSubagents = metadata.subagents
    const sessionSubagents = storedSubagents === undefined ? undefined : storedSubagents === 'true'
    const boundSubagents = sessionSubagents ?? (initialized ? app.subagents !== false : undefined)
    if (
      boundSubagents !== undefined &&
      input.subagents !== undefined &&
      input.subagents !== boundSubagents
    )
      return json({ error: 'session subagents is immutable; create a new session' }, 409)
    descriptor.subagents = (input.subagents as boolean | undefined) ?? sessionSubagents

    return undefined
  }

  function metadataBindEntries(
    scope: string,
    descriptor: App.SessionDescriptor,
  ): Record<string, string> {
    const identity = JSON.stringify({
      account_id: descriptor.account_id,
      session_name: descriptor.session_name,
    })
    const entries: Record<string, string> = {
      authority: identity,
      [`claude_orchestration:${scope}`]: descriptor.claude_orchestration ?? 'code_mode',
      [`codex_orchestration:${scope}`]: descriptor.codex_orchestration ?? 'code_mode',
      [`executor:${scope}`]: descriptor.executor_id ?? '',
      [`model_provider:${scope}`]: descriptor.provider ?? 'claude',
    }
    if (descriptor.model !== undefined) entries[`model:${scope}`] = descriptor.model
    if (descriptor.payer !== undefined) entries[`payer:${scope}`] = descriptor.payer
    entries[`hand:${scope}`] = descriptor.hand ?? ''
    if (descriptor.max_output_tokens !== undefined)
      entries[`max_output_tokens:${scope}`] = String(descriptor.max_output_tokens)
    if (descriptor.subagents !== undefined)
      entries[`subagents:${scope}`] = String(descriptor.subagents)
    if (descriptor.thinking !== undefined) entries[`thinking:${scope}`] = descriptor.thinking
    const turnShape = extractTurnShape(descriptor)
    if (turnShape !== undefined) entries[`turn_shape:${scope}`] = JSON.stringify(turnShape)
    return entries
  }

  async function attachedWith(
    stub: AgentSessionStub,
    scope: string,
    hand: string,
    attached: Lease.AttachedHand[],
    initialVersion: number,
    waitMs: number,
    lease?: { epoch: number; heartbeatMs: number },
  ): Promise<{ hands: Lease.AttachedHand[]; version: number }> {
    const deadline = Date.now() + waitMs
    let lastHeartbeat = Date.now()
    let hands = attached
    let version = initialVersion
    while (!hands.some((entry) => entry.hand === hand) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50))
      if (lease && Date.now() - lastHeartbeat >= lease.heartbeatMs) {
        lastHeartbeat = Date.now()
        await stub.heartbeat?.({ epoch: lease.epoch }).catch(() => undefined)
      }
      const listed = await stub.handList({ scope })
      hands = listed.hands
      version = Math.max(version, listed.version)
    }
    return { hands, version }
  }

  function attachEventDelivery(
    ref: RunnerRef<E>,
    runtime: AgentRuntime.AgentRuntime,
    stub: AgentSessionStub,
    scope: string,
    extra?: {
      onLive?: (events: Contracts.LoggedEvent[]) => void
      onPublished?: (events: Contracts.LoggedEvent[], bytes: number[]) => void
      reads?: 'all'
    },
  ): { flush: () => Promise<void> } {
    let deliverChain = Promise.resolve()
    let sideChain = Promise.resolve()
    let missed: number | undefined
    let seen = 0

    const declare = () => runtime.reads(extra?.reads ?? (ref.watched ? 'all' : runnerReads))
    declare()

    const enqueuePublished = (
      load: () =>
        | { events: Contracts.LoggedEvent[]; bytes: number[] }
        | Promise<{ events: Contracts.LoggedEvent[]; bytes: number[] }>,
    ) => {
      if (ref.abort.signal.aborted) return
      deliverChain = deliverChain
        .then(async () => {
          if (ref.abort.signal.aborted) return
          const { events, bytes } = await load()
          if (events.length === 0 || ref.abort.signal.aborted) return
          const res = await stub.deliverEvents({
            epoch: ref.epoch,
            published: events,
            published_bytes: bytes,
            scope,
          })
          if (res.kind === 'delivered') {
            ref.watched = res.watched
            declare()
          }
        })
        .catch(() => undefined)
    }

    const catchUp = (
      from: number,
      through: number,
      loose: Contracts.LoggedEvent[],
      looseBytes: number[],
    ) =>
      enqueuePublished(async () => {
        const events: Contracts.LoggedEvent[] = []
        const bytes: number[] = []
        let cursor = from - 1
        for (;;) {
          const page = await runtime.page(scope, cursor, eventPageSize)
          for (const event of page.events) {
            if (event.seq > through) break
            events.push(event)
            bytes.push(JSON.stringify(event.event).length)
          }
          if (!page.has_more || page.next_cursor <= cursor || page.next_cursor >= through) break
          cursor = page.next_cursor
        }
        events.push(...loose)
        bytes.push(...looseBytes)
        return { events, bytes }
      })

    ref.published = (events, bytes) => {
      captureRunConfig(ref, events)
      const codexCalls = captureCodexCalls(ref, events)
      if (codexCalls !== undefined && stub.saveMetadata) {
        sideChain = sideChain
          .then(() =>
            stub.saveMetadata!({
              entries: { ['codex_calls:' + scope]: codexCalls },
              epoch: ref.epoch,
            }),
          )
          .then(() => undefined)
          .catch(() => undefined)
      }
      const subagentEvents = extractSubagentEvents(events)
      if (subagentEvents.length > 0 && stub.appendSubagentEvents) {
        ref.hasSubagentEvents = true
        sideChain = sideChain
          .then(() =>
            stub.appendSubagentEvents!({
              epoch: ref.epoch,
              events: subagentEvents,
              scope,
            }),
          )
          .then(() => undefined)
          .catch(() => undefined)
      }
      extra?.onPublished?.(events, bytes)
      let first = 0
      for (const event of events) {
        if (event.seq <= 0) continue
        if (first === 0) first = event.seq
        if (event.seq > seen) seen = event.seq
        if (missed === undefined && (!ref.watched || Published.unread(event))) missed = event.seq
      }
      declare()
      if (!ref.watched) return
      if (missed === undefined) {
        enqueuePublished(() => ({ events, bytes }))
        return
      }
      const from = first === 0 ? missed : Math.min(missed, first)
      missed = undefined
      const loose: Contracts.LoggedEvent[] = []
      const looseBytes: number[] = []
      for (let index = 0; index < events.length; index++) {
        const event = events[index]!
        if (event.seq > 0 || Published.unread(event)) continue
        loose.push(event)
        looseBytes.push(bytes[index] ?? 0)
      }
      catchUp(from, seen, loose, looseBytes)
    }

    ref.live = (events) => {
      captureRunConfig(ref, events)
      extra?.onLive?.(events)
      if (ref.watched && !ref.abort.signal.aborted) {
        void stub
          .deliverEvents({ epoch: ref.epoch, live: events, scope })
          .then((res) => {
            if (res.kind === 'delivered') ref.watched = res.watched
          })
          .catch(() => undefined)
      }
    }

    return {
      flush: async () => {
        if (ref.watched && missed !== undefined) catchUp(missed, seen, [], [])
        missed = undefined
        await Promise.all([deliverChain, sideChain])
      },
    }
  }

  async function acquireSession(acquireOptions: {
    active?: boolean | undefined
    admitWaitMs?: number | undefined
    child?: Lease.BeginRequest['child']
    deferQueued?: boolean | undefined
    descriptor: App.SessionDescriptor
    env: E
    forceBegin?: boolean | undefined
    ifIdle?: boolean | undefined
    input: Record<string, unknown>
    key: string
    requestId?: string | undefined
    reservation?: IsolateMemory.Reservation | undefined
    scope: string
    skipHandWait?: boolean | undefined
    stub: AgentSessionStub
  }): Promise<{
    busy?: boolean
    deferredQueued?: readonly Lease.PendingTurn[]
    error?: Response
    session?: WarmSession<E>
  }> {
    const lockKey = acquireOptions.key
    const previous = acquiring.get(lockKey) ?? Promise.resolve()
    let release!: () => void
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const next = previous.catch(() => undefined).then(() => gate)
    acquiring.set(lockKey, next)
    await previous.catch(() => undefined)
    try {
      return await acquireSessionLocked(acquireOptions)
    } finally {
      release()
      if (acquiring.get(lockKey) === next) acquiring.delete(lockKey)
    }
  }

  async function acquireSessionLocked(acquireOptions: {
    active?: boolean | undefined
    admitWaitMs?: number | undefined
    child?: Lease.BeginRequest['child']
    deferQueued?: boolean | undefined
    descriptor: App.SessionDescriptor
    env: E
    forceBegin?: boolean | undefined
    ifIdle?: boolean | undefined
    input: Record<string, unknown>
    key: string
    requestId?: string | undefined
    reservation?: IsolateMemory.Reservation | undefined
    scope: string
    skipHandWait?: boolean | undefined
    stub: AgentSessionStub
  }): Promise<{
    busy?: boolean
    deferredQueued?: readonly Lease.PendingTurn[]
    error?: Response
    session?: WarmSession<E>
  }> {
    const { descriptor, env, input, key, scope, stub } = acquireOptions
    while (driving.has(key)) {
      const active = driving.get(key)
      if (!active) break
      if (isDriveStale(active)) {
        await reclaimZombieDrive(key, active)
        continue
      }
      if (active.hasHeartbeat) {
        const remaining =
          driveStaleMs - (Date.now() - Math.max(active.lastHeartbeatAt, active.lastProgressAt))
        await settledWithin(active.done.catch(() => undefined), Math.max(50, remaining))
      } else {
        await active.done.catch(() => undefined)
      }
    }
    const retireBytes = runtimeMemoryBudgetBytes
    const existing = warm.get(key)

    if (
      existing &&
      !acquireOptions.forceBegin &&
      input.hand === undefined &&
      !keepsCrossRequestIo(existing) &&
      existing.runtime.reusable &&
      existing.runtime.memoryBytes <= retireBytes
    ) {
      const boundError = validateImmutableBindings(existing.metadata, true, input, descriptor)
      if (boundError) return { error: boundError }
      if (
        descriptor.hand !== undefined &&
        !existing.attachedHands.some((entry) => entry.hand === descriptor.hand)
      ) {
        // Do not reuse a handless warm session when a named hand is required.
      } else {
        const held = stub
          .leaseHeld({ epoch: existing.epoch, scope })
          .catch(() => ({ attached_hands: [], held: false }))
        shapeTurn(descriptor, input)
        if (
          descriptor.max_output_tokens === undefined &&
          existing.metadata.max_output_tokens !== undefined
        ) {
          const boundMax = Number(existing.metadata.max_output_tokens)
          if (Number.isFinite(boundMax)) descriptor.max_output_tokens = boundMax
        }
        const warmBoundThinking =
          typeof existing.metadata.thinking === 'string' &&
          thinkingLevels.includes(existing.metadata.thinking as Contracts.Thinking)
            ? (existing.metadata.thinking as Contracts.Thinking)
            : undefined
        descriptor.thinking =
          (input.thinking as Contracts.Thinking | undefined) ?? warmBoundThinking
        descriptor.web_search = input.web_search as boolean | undefined
        descriptor.project_instructions =
          (input.project_instructions as string | undefined) || undefined
        await resolveSubscription(
          descriptor,
          descriptor.provider ?? 'claude',
          descriptor.model,
          descriptor.payer,
          env,
        )
        if (
          !subscribes &&
          Contracts.wireProvider(descriptor.provider ?? 'claude', descriptor.model) === 'codex'
        )
          descriptor.subscription = descriptor.codex_subscription ?? true
        const subscribed = descriptor.subscription
        descriptor.subscription = served(
          descriptor.provider ?? 'claude',
          descriptor.model,
          descriptor.subscription,
          descriptor.payer,
        )
        if (descriptor.payer === 'plan' && !descriptor.subscription)
          return {
            error: json(
              {
                error: subscribed
                  ? `${descriptor.model ?? 'this model'} is not on your ${PlanModels.name(planProvider(descriptor.provider ?? 'claude', descriptor.model))} plan`
                  : `sign in to your ${PlanModels.name(planProvider(descriptor.provider ?? 'claude', descriptor.model))} plan first, or choose another payer`,
              },
              403,
            ),
          }
        const lease = await held
        const nextConfigKey = configDigest(
          descriptor,
          descriptor.provider ?? 'claude',
          descriptor.model ?? defaultModel(env, descriptor.provider ?? 'claude'),
          lease.attached_hands,
        )
        if (existing.configKey === nextConfigKey && lease.held) {
          existing.ref.abort = new AbortController()
          existing.ref.env = env
          existing.ref.stub = stub
          if (descriptor.thinking !== undefined) {
            const thinkingError = await applyThinking(existing.runtime, descriptor.thinking)
            if (thinkingError) return { error: thinkingError }
          }
          existing.ref.descriptor = descriptor
          existing.lastUsedAt = Date.now()
          if (acquireOptions.active) beginUse(key, existing)
          return { session: existing }
        }
      }
    }

    const started = subscribing(descriptor, input, env)
    // If no reusable warm session exists, check isolate admission BEFORE taking a DO lease
    // or instantiating WASM so saturated isolates refuse cleanly without OOM-killing active work.
    let reservation = acquireOptions.reservation
    let ownsReservation = false
    let adoptedReservation = false
    if (!existing || !existing.runtime.reusable || acquireOptions.forceBegin) {
      if (existing && acquireOptions.forceBegin && !isKeyActive(key)) {
        await evict(key, existing)
      }
      if (!reservation) {
        reservation = await IsolateMemory.admit({
          budgetBytes: isolateBudget,
          child: acquireOptions.child !== undefined,
          hasWorkspace: app.workspace !== false,
          maxActive: maxConcurrentActive,
          waitMs: acquireOptions.admitWaitMs ?? 50,
        })
        ownsReservation = true
      }
    }

    try {
      const begun = await stub.begin({
        ...(acquireOptions.active ? { active: true } : {}),
        ...(acquireOptions.child ? { child: acquireOptions.child } : {}),
        ...(acquireOptions.ifIdle ? { if_idle: true } : {}),
        ...(acquireOptions.requestId ? { request_id: acquireOptions.requestId } : {}),
        ...(existing ? { reuse_epoch: existing.epoch } : {}),
        scope,
      })
      if (begun.kind === 'busy') return { busy: true, error: json({ error: 'session is busy' }, 409) }
      const pending = begun.pending_turns ?? []
      const hasExplicitInput = Object.keys(input).length > 0
      let effectiveInput: Record<string, unknown> = input
      if (!hasExplicitInput && pending.length > 0) {
        try {
          const parsed = JSON.parse(pending[0]!.input) as unknown
          if (parsed && typeof parsed === 'object') effectiveInput = parsed as Record<string, unknown>
        } catch {}
      } else if (
        !hasExplicitInput &&
        typeof begun.metadata.turn_shape === 'string' &&
        begun.metadata.turn_shape.length > 0
      ) {
        try {
          const parsed = JSON.parse(begun.metadata.turn_shape) as unknown
          if (parsed && typeof parsed === 'object') effectiveInput = parsed as Record<string, unknown>
        } catch {}
      }

    const initialized = Object.keys(begun.metadata).length > 0
    const identity = JSON.stringify({
      account_id: descriptor.account_id,
      session_name: descriptor.session_name,
    })
    if (begun.metadata.authority && begun.metadata.authority !== identity)
      throw new Error('session authority mismatch')

    const boundError = validateImmutableBindings(begun.metadata, initialized, input, descriptor)
    if (boundError) return { error: boundError }

    shapeTurn(descriptor, effectiveInput)
    if (
      descriptor.max_output_tokens === undefined &&
      begun.metadata.max_output_tokens !== undefined
    ) {
      const boundMax = Number(begun.metadata.max_output_tokens)
      if (Number.isFinite(boundMax)) descriptor.max_output_tokens = boundMax
    }
    const coldBoundThinking =
      typeof begun.metadata.thinking === 'string' &&
      thinkingLevels.includes(begun.metadata.thinking as Contracts.Thinking)
        ? (begun.metadata.thinking as Contracts.Thinking)
        : undefined
    const effectiveThinking =
      typeof effectiveInput.thinking === 'string' &&
      thinkingLevels.includes(effectiveInput.thinking as Contracts.Thinking)
        ? (effectiveInput.thinking as Contracts.Thinking)
        : undefined
    descriptor.thinking = effectiveThinking ?? coldBoundThinking
    descriptor.web_search = effectiveInput.web_search as boolean | undefined
    descriptor.project_instructions =
      (effectiveInput.project_instructions as string | undefined) || undefined

    await resolveSubscription(
      descriptor,
      descriptor.provider ?? 'claude',
      descriptor.model,
      descriptor.payer,
      env,
      started,
    )
    if (
      !subscribes &&
      Contracts.wireProvider(descriptor.provider ?? 'claude', descriptor.model) === 'codex'
    )
      descriptor.subscription = descriptor.codex_subscription ?? true
    const subscribed = descriptor.subscription
    descriptor.subscription = served(
      descriptor.provider ?? 'claude',
      descriptor.model,
      descriptor.subscription,
      descriptor.payer,
    )
    if (descriptor.payer === 'plan' && !descriptor.subscription)
      return {
        error: json(
          {
            error: subscribed
              ? `${descriptor.model ?? 'this model'} is not on your ${PlanModels.name(planProvider(descriptor.provider ?? 'claude', descriptor.model))} plan`
              : `sign in to your ${PlanModels.name(planProvider(descriptor.provider ?? 'claude', descriptor.model))} plan first, or choose another payer`,
          },
          403,
        ),
      }

    const selected = typeof input.hand === 'string' ? input.hand : descriptor.hand
    const initialHandVersion = begun.sideband?.hand_version ?? 0
    const attached =
      selected === undefined || acquireOptions.skipHandWait
        ? { hands: begun.attached_hands ?? [], version: initialHandVersion }
        : await attachedWith(
            stub,
            scope,
            selected,
            begun.attached_hands ?? [],
            initialHandVersion,
            app.remoteTimeoutMs ?? remoteTimeoutMs,
            {
              epoch: begun.epoch,
              heartbeatMs: Math.max(25, Math.floor(recoveryDelayMs / 2)),
            },
          )
    const attachedHands = attached.hands
    const sessionDate = begun.session_date ?? new Date().toISOString().slice(0, 10)

    if (
      existing &&
      !keepsCrossRequestIo(existing) &&
      existing.epoch === begun.epoch &&
      existing.runtime.reusable &&
      existing.runtime.memoryBytes <= retireBytes &&
      existing.configKey ===
        configDigest(
          descriptor,
          descriptor.provider ?? 'claude',
          descriptor.model ?? defaultModel(env, descriptor.provider ?? 'claude'),
          attachedHands,
        )
    ) {
      existing.attachedHands = attachedHands
      existing.ref.abort = new AbortController()
      existing.ref.attachedHands = attachedHands
      existing.ref.handVersion = Math.max(existing.ref.handVersion, attached.version)
      existing.ref.syncedHandVersion = attached.version
      existing.ref.env = env
      existing.ref.stub = stub
      if (begun.child_notices) existing.ref.childNotices.push(...begun.child_notices)
      if (begun.sideband) applySideband(existing.ref, begun.sideband)
      let deferredQueued: readonly Lease.PendingTurn[] | undefined
      if (begun.pending_turns?.length) {
        if (acquireOptions.deferQueued) {
          deferredQueued = begun.pending_turns
        } else {
          await runQueued({
            activeKey: key,
            queued: begun.pending_turns,
            ref: existing.ref,
            remoteSql: existing.remoteSql,
            runtime: existing.runtime,
            scope,
            sessionId: existing.sessionId,
          })
        }
      }
      if (descriptor.thinking !== undefined) {
        const thinkingError = await applyThinking(existing.runtime, descriptor.thinking)
        if (thinkingError) return { error: thinkingError }
      }
      existing.ref.descriptor = descriptor
      if (begun.has_subagent_events) existing.ref.hasSubagentEvents = true
      if (begun.metadata.codex_calls && !existing.metadata.codex_calls)
        existing.metadata.codex_calls = begun.metadata.codex_calls
      existing.lastUsedAt = Date.now()
      if (acquireOptions.active) beginUse(key, existing)
      return { ...(deferredQueued ? { deferredQueued } : {}), session: existing }
    }

    await evict(key)
    await evictOldest(retireBytes)

    if (!reservation) {
      reservation = await IsolateMemory.admit({
        budgetBytes: isolateBudget,
        child: acquireOptions.child !== undefined,
        hasWorkspace: app.workspace !== false,
        maxActive: maxConcurrentActive,
        waitMs: acquireOptions.admitWaitMs ?? 50,
      })
      ownsReservation = true
    }

    const serializedShape = (() => {
      const shape = extractTurnShape(descriptor)
      return shape === undefined ? '' : JSON.stringify(shape)
    })()
    const nextMeta: Record<string, string> = {
      ...begun.metadata,
      authority: identity,
      claude_orchestration: descriptor.claude_orchestration ?? 'code_mode',
      codex_orchestration: descriptor.codex_orchestration ?? 'code_mode',
      executor: descriptor.executor_id ?? '',
      model_provider: descriptor.provider ?? 'claude',
      ...(descriptor.max_output_tokens === undefined
        ? {}
        : { max_output_tokens: String(descriptor.max_output_tokens) }),
      ...(descriptor.model === undefined ? {} : { model: descriptor.model }),
      ...(descriptor.payer === undefined ? {} : { payer: descriptor.payer }),
      ...(descriptor.subagents === undefined ? {} : { subagents: String(descriptor.subagents) }),
      ...(descriptor.thinking === undefined ? {} : { thinking: descriptor.thinking }),
      ...(serializedShape ? { turn_shape: serializedShape } : {}),
    }

    const ref: RunnerRef<E> = {
      abort: new AbortController(),
      attachedHands,
      cancelled: new Set(begun.sideband?.cancelled ?? []),
      child:
        begun.child === undefined ? undefined : (JSON.parse(begun.child) as SessionOptions.Child),
      childAlarm: false,
      childNotices: [...(begun.child_notices ?? [])],
      childSpecs: new Map(),
      descriptor,
      env,
      epoch: begun.epoch,
      handCancels: new Set(),
      handPending: new Set(),
      handVersion: attached.version,
      syncedHandVersion: attached.version,
      hasSubagentEvents: begun.has_subagent_events ?? false,
      live: () => {},
      metadata: nextMeta,
      pendingSteers: [...(begun.sideband?.pending_steers ?? [])],
      published: () => {},
      releaseHands: () => {},
      scope,
      steerAcks: new Map(),
      steering: new Set(),
      stub,
      takenSteers: new Set(),
      watched: begun.sideband?.watched ?? false,
    }

    const remoteSql = RemoteSql.create(() => ref.stub, {
      epoch: begun.epoch,
      onSideband: (sideband) => applySideband(ref, sideband),
      readAhead: begun.read_ahead,
      valueLimit: begun.value_limit,
    })
    ref.remoteSql = remoteSql

    if (!initialized) {
      remoteSql.commitNext({
        bind: metadataBindEntries(scope, descriptor),
        session_id: begun.session_id,
      })
    } else {
      const updated: Record<string, string> = {}
      if ((descriptor.hand ?? '') !== (begun.metadata.hand ?? ''))
        updated[`hand:${scope}`] = descriptor.hand ?? ''
      if (descriptor.thinking !== undefined && descriptor.thinking !== begun.metadata.thinking)
        updated[`thinking:${scope}`] = descriptor.thinking
      if (
        descriptor.max_output_tokens !== undefined &&
        String(descriptor.max_output_tokens) !== begun.metadata.max_output_tokens
      )
        updated[`max_output_tokens:${scope}`] = String(descriptor.max_output_tokens)
      if (
        (hasExplicitInput || pending.length > 0) &&
        serializedShape !== (begun.metadata.turn_shape ?? '')
      )
        updated[`turn_shape:${scope}`] = serializedShape
      if (Object.keys(updated).length > 0) remoteSql.commitNext({ bind: updated })
    }

    const open = () =>
      openRuntime({
        attachedHands,
        descriptor,
        env,
        epoch: begun.epoch,
        ref,
        scope,
        sessionDate,
        sessionId: begun.session_id,
        sql: remoteSql,
        stub,
      })
    const runtime = await open()
    let sessionRef: WarmSession<E> | undefined
    const isolateId = IsolateMemory.register(
      {
        active: acquireOptions.active === true,
        child: acquireOptions.child !== undefined,
        evict: async () => {
          if (sessionRef && warm.get(key) === sessionRef) {
            await evict(key, sessionRef)
          } else {
            await retireRuntime(ref, runtime)
          }
          runtimeIsolateIds.delete(runtime)
          IsolateMemory.unregister(isolateId)
        },
        hasWorkspace: app.workspace !== false,
        lastUsedAt: () => sessionRef?.lastUsedAt ?? 0,
        memoryBytes: () => runtime.memoryBytes,
      },
      reservation,
    )
    adoptedReservation = true
    runtimeIsolateIds.set(runtime, isolateId)

    const drainDelivery = attachEventDelivery(ref, runtime, stub, scope)
    const queued = begun.pending_turns ?? []
    let deferredQueued: readonly Lease.PendingTurn[] | undefined
    if (queued.length > 0) {
      if (acquireOptions.deferQueued) {
        deferredQueued = queued
      } else {
        await runQueued({
          activeKey: key,
          queued,
          ref,
          remoteSql,
          runtime,
          scope,
          sessionId: begun.session_id,
        }).catch(async (error: unknown) => {
          await runtime.dispose().catch(() => undefined)
          runtimeIsolateIds.delete(runtime)
          IsolateMemory.unregister(isolateId)
          throw error
        })
        await drainDelivery.flush()
      }
    }

    if (input.thinking !== undefined) {
      descriptor.thinking = input.thinking as Contracts.Thinking
      let thinkingError: Response | undefined
      try {
        thinkingError = await applyThinking(runtime, descriptor.thinking)
      } catch (error) {
        await runtime.dispose().catch(() => undefined)
        runtimeIsolateIds.delete(runtime)
        IsolateMemory.unregister(isolateId)
        throw error
      }
      if (thinkingError) {
        await runtime.dispose().catch(() => undefined)
        runtimeIsolateIds.delete(runtime)
        IsolateMemory.unregister(isolateId)
        return { error: thinkingError }
      }
    }

    const session: WarmSession<E> = {
      attachedHands,
      configKey: configDigest(
        descriptor,
        descriptor.provider ?? 'claude',
        descriptor.model ?? defaultModel(env, descriptor.provider ?? 'claude'),
        attachedHands,
      ),
      epoch: begun.epoch,
      handVersion: ref.handVersion,
      isolateId,
      lastUsedAt: Date.now(),
      metadata: nextMeta,
      recorded: begun.recorded ?? false,
      ref,
      remoteSql,
      runtime,
      sessionDate,
      sessionId: begun.session_id,
      watched: ref.watched,
    }
    sessionRef = session
    const prior = warm.get(key)
    if (prior && prior !== session) await evict(key)
    warm.set(key, session)
    if (acquireOptions.active) beginUse(key, session)
    else syncActive(key, session)
    return { ...(deferredQueued ? { deferredQueued } : {}), session }
    } finally {
      if (ownsReservation && !adoptedReservation) reservation?.release()
    }
  }

  // A turn submitted while this isolate drives the session joins the running runtime's queue and
  // is answered at once (202), instead of waiting in acquireSession for the drive to end. The
  // running drive takes it from runtime.pending after its current turn; if that drive ends first,
  // the turn is driven when it does, and the session object's pending_turns row and recovery alarm
  // cover an isolate that dies before either.
  async function queueBehindDrive(queueOptions: {
    body: string
    ctx: ExecutionContext
    descriptor: App.SessionDescriptor
    env: E
    input: Record<string, unknown>
    key: string
    prompt: string
    requestId: string
    scope: string
    stub: AgentSessionStub
  }): Promise<Response | undefined> {
    const { body, ctx, descriptor, env, input, key, prompt, requestId, scope, stub } = queueOptions
    const active = driving.get(key)
    const session = warm.get(key)
    if (!active || !session || active.runtime !== session.runtime || !session.runtime.reusable)
      return undefined
    if (input.thinking !== undefined) descriptor.thinking = input.thinking as Contracts.Thinking
    const prep = await withWarmRead(key, session.runtime, async () => {
      const rejected = await session.runtime.admit(
        requestId,
        session.metadata.model_provider ?? null,
        descriptor.provider ?? 'claude',
      )
      if (rejected === 'reserved_request_id')
        return { response: json({ error: 'request_id prefix is reserved' }, 400) }
      if (rejected === 'provider_changed')
        return {
          response: json({ error: 'session provider is immutable; create a new session' }, 409),
        }
      if (
        descriptor.thinking !== undefined &&
        typeof session.runtime.checkThinking === 'function'
      ) {
        try {
          await session.runtime.checkThinking(descriptor.thinking)
        } catch (error) {
          if (error instanceof RemoteSql.StaleLeaseError || !session.runtime.reusable) throw error
          return {
            response: json({ error: error instanceof Error ? error.message : String(error) }, 400),
          }
        }
      }
      const images =
        app.workspace === false ||
        !Array.isArray(input.images) ||
        input.images.length === 0 ||
        (descriptor.provider === 'codex' && workersAiModel(descriptor.model))
          ? []
          : await Files.promptImages(
              SqlFileSystem.create(session.remoteSql, { scope }),
              input.images,
              { root: app.workspace?.cwd ?? '/workspace' },
            )
      const submitted = await session.runtime.submit(scope, {
        ...(input.hand === undefined ? {} : { hand: input.hand as string }),
        ...(images.length ? { images } : {}),
        ...(Number.isSafeInteger(input.instruction_revision)
          ? { instruction_revision: input.instruction_revision as number }
          : {}),
        metadata: descriptor,
        prompt,
        request_id: requestId,
      })
      if (submitted.submitted === 'too_large')
        return {
          response: json({ bytes: submitted.bytes, error: tooLarge, limit: submitted.limit }, 413),
        }
      if (submitted.submitted === 'conflict')
        return {
          response: json(
            { error: 'request_id already belongs to different input or authority' },
            409,
          ),
        }
      return { submitted }
    })
    if (prep.response) return prep.response
    const report = prep.submitted!.turn.report
    if (!unfinishedStatuses.has(report.status)) return json(report, 200)
    if (prep.submitted!.submitted === 'accepted') {
      const queued = await stub.enqueueTurn({
        alarm_ms: recoveryDelayMs,
        bind: metadataBindEntries(scope, descriptor),
        epoch: session.epoch,
        input: body,
        request_id: requestId,
        scope,
      })
      if (queued.kind === 'stale') return undefined
    }
    ctx.waitUntil(
      active.done
        .then(async () => {
          if (driving.has(key) || warm.get(key) !== session || !session.runtime.reusable) return
          const turn = await session.runtime.turn(scope, requestId).catch(() => null)
          if (!turn || !unfinishedStatuses.has(turn.report.status)) return
          session.ref.abort = new AbortController()
          session.ref.env = env
          session.ref.stub = stub
          session.ref.waitUntil = (promise) => ctx.waitUntil(promise)
          if (descriptor.thinking !== undefined) {
            await session.runtime.setThinking(descriptor.thinking)
            session.ref.descriptor.thinking = descriptor.thinking
          }
          session.remoteSql.commitNext({ clear_pending_turn: requestId })
          await driveToCompletion({
            activeKey: key,
            descriptor,
            ref: session.ref,
            remoteSql: session.remoteSql,
            requestId,
            runtime: session.runtime,
            scope,
            sessionId: session.sessionId,
          })
          await stub.setAlarm({ delay_ms: null, epoch: session.epoch }).catch(() => undefined)
          session.lastUsedAt = Date.now()
        })
        .catch(async () => {
          await evict(key, session)
        }),
    )
    return json(report, 202)
  }

  async function handleTurn(
    request: Request,
    env: E,
    ctx: ExecutionContext | undefined,
    params: SessionParams,
  ): Promise<Response> {
    if (request.method !== 'POST') return json({ error: 'method not allowed' }, 405)
    const { account, descriptor, name, scope, stub } = params
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)

    const body = await bodyText(request, valueLimit)
    if (body === undefined) return json({ error: tooLarge }, 413)
    let input: Record<string, unknown>
    try {
      const parsed = JSON.parse(body) as unknown
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed))
        return json({ error: 'invalid JSON' }, 400)
      input = parsed as Record<string, unknown>
    } catch {
      return json({ error: 'invalid JSON' }, 400)
    }

    const requestId = typeof input.request_id === 'string' ? input.request_id.trim() : ''
    const prompt = typeof input.prompt === 'string' ? input.prompt.trim() : ''
    if (!requestId || !prompt)
      return json({ error: 'request_id and prompt must be nonempty strings' }, 400)

    const invalid = invalidTurn(input, { offered, subagents: app.subagents })
    if (invalid) return invalid

    const key = warmKey(account, name, scope)
    if (input.steer) {
      // "steered" promises the model sees the steer, so it is in pending_steers before the
      // answer even when this isolate's running turn takes it at once: a turn holds a steer
      // only in memory until it writes its log.
      const queued = await stub.enqueueSteer({ prompt, request_id: requestId, scope })
      if (!queued.accepted)
        return json({ error: 'no running turn takes steering; submit the message as a turn' }, 409)
      const active = driving.get(key)
      if (active && queued.id !== undefined)
        await active.steer({
          created_at: Date.now(),
          id: queued.id,
          prompt,
          request_id: requestId,
          scope,
        })
      return json({ request_id: requestId, status: 'steered' })
    }

    const streaming = request.headers.get('accept')?.includes('text/event-stream') ?? false
    const retireBytes = runtimeMemoryBudgetBytes
    const keepaliveMs = eventStreamKeepaliveMs

    const runWithRetry = async (
      onPublished: (events: Contracts.LoggedEvent[], bytes: number[]) => void,
      onLive: (events: Contracts.LoggedEvent[]) => void,
    ): Promise<{
      code?: string
      error?: Response
      report?: Contracts.TurnReport
      status?: number
    }> => {
      for (let attempt = 0; attempt < 3; attempt++) {
        const acquired = await acquireSession({
          active: true,
          descriptor,
          env,
          forceBegin: attempt > 0,
          input,
          key,
          requestId,
          scope,
          stub,
        })
        if (acquired.error) return { error: acquired.error }
        const session = acquired.session!
        session.ref.waitUntil = ctx ? (promise) => ctx.waitUntil(promise) : undefined
        const ref = session.ref
        let streamed = false
        const delivery = attachEventDelivery(ref, session.runtime, stub, scope, {
          ...(streaming ? { reads: 'all' as const } : {}),
          onLive: (events) => {
            streamed = true
            onLive(events)
          },
          onPublished: (events, bytes) => {
            streamed = true
            onPublished(events, bytes)
          },
        })

        try {
          if (warm.get(key) !== session || !session.runtime.reusable) {
            if (attempt < 2) continue
            return { error: json({ error: 'runner lease moved; retry request' }, 409) }
          }
          const preDrive = await withWarmRead(key, session.runtime, async () => {
            const rejected = await session.runtime.admit(
              requestId,
              session.metadata.model_provider ?? null,
              descriptor.provider ?? 'claude',
            )
            if (rejected === 'reserved_request_id')
              return { early: { error: json({ error: 'request_id prefix is reserved' }, 400) } }
            if (rejected === 'provider_changed')
              return {
                early: {
                  error: json(
                    { error: 'session provider is immutable; create a new session' },
                    409,
                  ),
                },
              }

            const images =
              app.workspace === false ||
              !Array.isArray(input.images) ||
              input.images.length === 0 ||
              (descriptor.provider === 'codex' && workersAiModel(descriptor.model))
                ? []
                : await Files.promptImages(
                    SqlFileSystem.create(session.remoteSql, { scope }),
                    input.images,
                    { root: app.workspace?.cwd ?? '/workspace' },
                  )

            const submitted = await session.runtime.submit(scope, {
              ...(input.hand === undefined ? {} : { hand: input.hand as string }),
              ...(images.length ? { images } : {}),
              ...(Number.isSafeInteger(input.instruction_revision)
                ? { instruction_revision: input.instruction_revision as number }
                : {}),
              metadata: descriptor,
              prompt,
              request_id: requestId,
            })

            if (submitted.submitted === 'too_large')
              return {
                early: {
                  error: json(
                    {
                      bytes: submitted.bytes,
                      error: tooLarge,
                      limit: submitted.limit,
                    },
                    413,
                  ),
                },
              }
            if (submitted.submitted === 'conflict')
              return {
                early: {
                  error: json(
                    { error: 'request_id already belongs to different input or authority' },
                    409,
                  ),
                },
              }

            if (submitted.submitted === 'accepted' && !session.recorded && app.recordSession) {
              session.recorded = true
              void Promise.resolve(app.recordSession(account, name, env))
                .then(() => stub.markRecorded({ epoch: session.epoch }))
                .catch(() => undefined)
            }

            if (!unfinishedStatuses.has(submitted.turn.report.status)) {
              return { early: { report: submitted.turn.report, status: 200 } }
            }
            return { early: undefined }
          })
          if (preDrive.early) {
            if (keepsCrossRequestIo(session)) await evict(key, session)
            return preDrive.early
          }
          if (warm.get(key) !== session || !session.runtime.reusable) {
            if (attempt < 2) continue
            return { error: json({ error: 'runner lease moved; retry request' }, 409) }
          }

          const report = await driveToCompletion({
            activeKey: key,
            descriptor,
            ref,
            remoteSql: session.remoteSql,
            requestId,
            runtime: session.runtime,
            scope,
            sessionId: session.sessionId,
          })

          await delivery.flush()
          session.watched = ref.watched
          session.lastUsedAt = Date.now()
          if (
            session.runtime.memoryBytes > retireBytes ||
            keepsCrossRequestIo(session) ||
            IsolateMemory.totalBytes() > isolateSoftBudget
          )
            await evict(key, session)
          return { report, status: 200 }
        } catch (error) {
          await evict(key, session)
          const moved =
            error instanceof RemoteSql.StaleLeaseError ||
            (error instanceof Error && error.message === 'turn requires reopen')
          if (moved && streamed)
            return {
              code: 'lease_moved',
              error: json(
                {
                  code: 'lease_moved',
                  error:
                    'another runner took the session while this turn ran; submit it again with the same request_id to resume it',
                  request_id: requestId,
                },
                409,
              ),
            }
          if (moved && attempt < 2) continue
          throw error
        } finally {
          endUse(key, session)
        }
      }
      throw new Error('worker turn retries exhausted')
    }

    if (!streaming) {
      if (ctx) {
        if (input.thinking !== undefined) descriptor.thinking = input.thinking as Contracts.Thinking
        const behind = await queueBehindDrive({
          body,
          ctx,
          descriptor,
          env,
          input,
          key,
          prompt,
          requestId,
          scope,
          stub,
        })
        if (behind) return behind
        for (let attempt = 0; attempt < 2; attempt++) {
          let acquired: Awaited<ReturnType<typeof acquireSession>>
          try {
            acquired = await acquireSession({
              active: true,
              deferQueued: true,
              descriptor,
              env,
              forceBegin: attempt > 0,
              input,
              key,
              requestId,
              scope,
              stub,
            })
          } catch (error) {
            if (!(error instanceof IsolateMemory.CapacityError)) throw error
            // Isolate is at capacity for a new WASM runtime. Enqueue the async 202 turn directly
            // into DO SQLite pending_turns with ZERO WASM instantiation so callers (e.g. workspace
            // runs) never hit 503 retry exhaustion and the DO alarm dispatches POST /recover.
            const readMeta = await stub.readOpen({ request_id: requestId, scope })
            if (readMeta.turn_report !== undefined) {
              try {
                return json(JSON.parse(readMeta.turn_report), 200)
              } catch {}
            }
            const begun = await stub.begin({ if_idle: true, scope })
            if (begun.kind === 'busy') throw error
            const boundError = validateImmutableBindings(
              begun.metadata,
              Object.keys(begun.metadata).length > 0,
              input,
              descriptor,
            )
            if (boundError) return boundError
            shapeTurn(descriptor, input)
            if (
              typeof input.thinking === 'string' &&
              thinkingLevels.includes(input.thinking as Contracts.Thinking)
            ) {
              descriptor.thinking = input.thinking as Contracts.Thinking
            }
            descriptor.web_search = input.web_search as boolean | undefined
            descriptor.project_instructions =
              (input.project_instructions as string | undefined) || undefined
            const queued = await stub.enqueueTurn({
              alarm_ms: Math.min(recoveryDelayMs, 1_000 + Math.floor(Math.random() * 1_500)),
              bind: metadataBindEntries(scope, descriptor),
              epoch: begun.epoch,
              input: body,
              request_id: requestId,
              scope,
            })
            if (queued.kind === 'stale') {
              if (attempt === 0) continue
              throw error
            }
            if (!begun.recorded && app.recordSession) {
              void Promise.resolve(app.recordSession(account, name, env))
                .then(() => stub.markRecorded({ epoch: begun.epoch }))
                .catch(() => undefined)
            }
            return json({ request_id: requestId, status: 'queued' }, 202)
          }
          if (acquired.error) return acquired.error
          const session = acquired.session!
          const deferredQueued = (acquired.deferredQueued ?? []).filter(
            (queuedTurn) => queuedTurn.request_id !== requestId,
          )
          session.ref.waitUntil = ctx ? (promise) => ctx.waitUntil(promise) : undefined
          const ref = session.ref
          const delivery = attachEventDelivery(ref, session.runtime, stub, scope)
          let handedToBackground = false
          try {
            if (warm.get(key) !== session || !session.runtime.reusable) {
              if (attempt === 0) continue
              return json({ error: 'runner lease moved; retry request' }, 409)
            }
            const prep = await withWarmRead(key, session.runtime, async () => {
              const rejected = await session.runtime.admit(
                requestId,
                session.metadata.model_provider ?? null,
                descriptor.provider ?? 'claude',
              )
              if (rejected === 'reserved_request_id')
                return { response: json({ error: 'request_id prefix is reserved' }, 400) }
              if (rejected === 'provider_changed')
                return {
                  response: json(
                    { error: 'session provider is immutable; create a new session' },
                    409,
                  ),
                }

              const images =
                app.workspace === false ||
                !Array.isArray(input.images) ||
                input.images.length === 0 ||
                (descriptor.provider === 'codex' && workersAiModel(descriptor.model))
                  ? []
                  : await Files.promptImages(
                      SqlFileSystem.create(session.remoteSql, { scope }),
                      input.images,
                      { root: app.workspace?.cwd ?? '/workspace' },
                    )

              const submitted = await session.runtime.submit(scope, {
                ...(input.hand === undefined ? {} : { hand: input.hand as string }),
                ...(images.length ? { images } : {}),
                ...(Number.isSafeInteger(input.instruction_revision)
                  ? { instruction_revision: input.instruction_revision as number }
                  : {}),
                metadata: descriptor,
                prompt,
                request_id: requestId,
              })
              if (submitted.submitted === 'too_large')
                return {
                  response: json(
                    { bytes: submitted.bytes, error: tooLarge, limit: submitted.limit },
                    413,
                  ),
                }
              if (submitted.submitted === 'conflict')
                return {
                  response: json(
                    { error: 'request_id already belongs to different input or authority' },
                    409,
                  ),
                }
              if (submitted.submitted === 'accepted' && !session.recorded && app.recordSession) {
                session.recorded = true
                void Promise.resolve(app.recordSession(account, name, env))
                  .then(() => stub.markRecorded({ epoch: session.epoch }))
                  .catch(() => undefined)
              }
              return { submitted }
            })
            if (prep.response) {
              if (keepsCrossRequestIo(session)) await evict(key, session)
              return prep.response
            }
            const submitted = prep.submitted!
            const unfinished = unfinishedStatuses.has(submitted.turn.report.status)
            if (unfinished) {
              const queued = await stub.enqueueTurn({
                alarm_ms: recoveryDelayMs,
                bind: metadataBindEntries(scope, descriptor),
                epoch: session.epoch,
                input: body,
                request_id: requestId,
                scope,
              })
              if (queued.kind === 'stale') {
                await evict(key, session)
                if (attempt === 0) continue
                return json({ error: 'runner lease moved; retry request' }, 409)
              }
              if (warm.get(key) !== session || !session.runtime.reusable) {
                if (attempt === 0) continue
                return json({ error: 'runner lease moved; retry request' }, 409)
              }
              const delegateLongTurnToRecover =
                Boolean(env.SELF) &&
                app.backgroundSliceMs === undefined &&
                deferredQueued.length === 0 &&
                (descriptor.thinking === 'high' ||
                  descriptor.thinking === 'max' ||
                  descriptor.thinking === 'xhigh')
              if (delegateLongTurnToRecover) {
                // High/max reasoning single-step model calls routinely exceed Cloudflare's 30s
                // post-response ctx.waitUntil cap. Hand off immediately to DO alarm -> streaming
                // SELF /recover (25m slice) so waitUntil never kills the drive or drops finally.
                await stub.armRecoveryAlarm({ delay_ms: 0, handoff: true }).catch(() => undefined)
                await evict(key, session)
              } else {
                session.remoteSql.commitNext({ clear_pending_turn: requestId })
                const slice = { maxDurationMs: app.backgroundSliceMs ?? 20_000, yielded: false }
                const hardCapMs =
                  app.backgroundSliceMs !== undefined
                    ? Math.max(app.backgroundSliceMs + 50, app.backgroundSliceMs * 4)
                    : 24_000
                const background = (async () => {
                  let ended = false
                  let hardCapped = false
                  const finishUse = () => {
                    if (ended) return
                    ended = true
                    endUse(key, session)
                  }
                  let triggerHardCap: (() => void) | undefined
                  const hardCap = setTimeout(() => {
                    hardCapped = true
                    slice.yielded = true
                    const reason = new Error('background waitUntil slice cap')
                    if (!ref.abort.signal.aborted) ref.abort.abort(reason)
                    ref.releaseHands()
                    triggerHardCap?.()
                  }, hardCapMs)
                  try {
                    const driveWork = (async () => {
                      if (deferredQueued.length > 0) {
                        await runQueued({
                          activeKey: key,
                          queued: deferredQueued,
                          ref,
                          remoteSql: session.remoteSql,
                          runtime: session.runtime,
                          scope,
                          sessionId: session.sessionId,
                          slice,
                        })
                      }
                      if (!slice.yielded && !hardCapped) {
                        await driveToCompletion({
                          activeKey: key,
                          descriptor,
                          ref,
                          remoteSql: session.remoteSql,
                          requestId,
                          runtime: session.runtime,
                          scope,
                          sessionId: session.sessionId,
                          slice,
                        })
                      }
                    })()
                    const capBound = new Promise<void>((resolve) => {
                      const arm = () => void settledWithin(driveWork, 1_500).then(resolve)
                      if (hardCapped) arm()
                      else triggerHardCap = arm
                    })
                    await Promise.race([driveWork, capBound])
                    if (!hardCapped) {
                      await delivery.flush()
                      session.watched = ref.watched
                    }
                    if (slice.yielded || hardCapped) {
                      await stub
                        .armRecoveryAlarm({ delay_ms: hardCapped ? 0 : 100, handoff: true })
                        .catch(() => undefined)
                      finishUse()
                      await evict(key, session)
                      return
                    }
                    await stub
                      .setAlarm({ delay_ms: null, epoch: session.epoch })
                      .catch(() => undefined)
                    session.lastUsedAt = Date.now()
                    finishUse()
                    if (
                      session.runtime.memoryBytes > retireBytes ||
                      keepsCrossRequestIo(session) ||
                      IsolateMemory.totalBytes() > isolateSoftBudget
                    )
                      await evict(key, session)
                  } catch {
                    if (hardCapped) {
                      await stub
                        .armRecoveryAlarm({ delay_ms: 0, handoff: true })
                        .catch(() => undefined)
                    }
                    finishUse()
                    await evict(key, session)
                  } finally {
                    clearTimeout(hardCap)
                    finishUse()
                  }
                })()
                handedToBackground = true
                ctx.waitUntil(background)
              }
            } else if (deferredQueued.length > 0) {
              const slice = { maxDurationMs: app.backgroundSliceMs ?? 20_000, yielded: false }
              const hardCapMs =
                app.backgroundSliceMs !== undefined
                  ? Math.max(app.backgroundSliceMs + 50, app.backgroundSliceMs * 4)
                  : 24_000
              const background = (async () => {
                let ended = false
                let hardCapped = false
                const finishUse = () => {
                  if (ended) return
                  ended = true
                  endUse(key, session)
                }
                let triggerHardCap: (() => void) | undefined
                const hardCap = setTimeout(() => {
                  hardCapped = true
                  slice.yielded = true
                  const reason = new Error('background waitUntil slice cap')
                  if (!ref.abort.signal.aborted) ref.abort.abort(reason)
                  ref.releaseHands()
                  triggerHardCap?.()
                }, hardCapMs)
                try {
                  const driveWork = runQueued({
                    activeKey: key,
                    queued: deferredQueued,
                    ref,
                    remoteSql: session.remoteSql,
                    runtime: session.runtime,
                    scope,
                    sessionId: session.sessionId,
                    slice,
                  })
                  const capBound = new Promise<void>((resolve) => {
                    const arm = () => void settledWithin(driveWork, 1_500).then(resolve)
                    if (hardCapped) arm()
                    else triggerHardCap = arm
                  })
                  await Promise.race([driveWork, capBound])
                  if (!hardCapped) {
                    await delivery.flush()
                    session.watched = ref.watched
                  }
                  if (slice.yielded || hardCapped) {
                    await stub
                      .armRecoveryAlarm({ delay_ms: hardCapped ? 0 : 100, handoff: true })
                      .catch(() => undefined)
                    finishUse()
                    await evict(key, session)
                    return
                  }
                  await stub
                    .setAlarm({ delay_ms: null, epoch: session.epoch })
                    .catch(() => undefined)
                  session.lastUsedAt = Date.now()
                  finishUse()
                  if (
                    session.runtime.memoryBytes > retireBytes ||
                    keepsCrossRequestIo(session) ||
                    IsolateMemory.totalBytes() > isolateSoftBudget
                  )
                    await evict(key, session)
                } catch {
                  if (hardCapped) {
                    await stub
                      .armRecoveryAlarm({ delay_ms: 0, handoff: true })
                      .catch(() => undefined)
                  }
                  finishUse()
                  await evict(key, session)
                } finally {
                  clearTimeout(hardCap)
                  finishUse()
                }
              })()
              handedToBackground = true
              ctx.waitUntil(background)
            } else {
              if (
                keepsCrossRequestIo(session) ||
                session.runtime.memoryBytes > retireBytes ||
                IsolateMemory.totalBytes() > isolateSoftBudget
              ) {
                await evict(key, session)
              }
            }
            return json(submitted.turn.report, unfinished ? 202 : 200)
          } catch (error) {
            await evict(key, session)
            const moved =
              error instanceof RemoteSql.StaleLeaseError ||
              (error instanceof Error && error.message === 'turn requires reopen')
            if (moved) {
              if (attempt === 0) continue
              return json({ error: 'runner lease moved; retry request' }, 409)
            }
            throw error
          } finally {
            if (!handedToBackground) endUse(key, session)
          }
        }
        return json({ error: 'runner lease moved; retry request' }, 409)
      }

      const outcome = await runWithRetry(
        () => {},
        () => {},
      )
      if (outcome.error) return outcome.error
      return json(outcome.report, outcome.status ?? 200)
    }

    const stream = new TransformStream<Uint8Array, Uint8Array>()
    const writer = stream.writable.getWriter()
    let closed = false
    const write = (chunk: string) => {
      if (closed) return Promise.resolve()
      return writer.write(encoder.encode(chunk)).catch(() => {
        closed = true
      })
    }
    const timer = setInterval(() => {
      void write(': keepalive\n\n')
    }, keepaliveMs)

    const running = runWithRetry(
      (events) => {
        const streamedAt = Date.now()
        for (const event of events) {
          const payload = JSON.stringify({ ...event, streamed_at: streamedAt })
          void write(`id: ${event.seq}\ndata: ${payload}\n\n`)
        }
      },
      (events) => {
        for (const event of events) void write(`event: live\ndata: ${JSON.stringify(event)}\n\n`)
      },
    )
      .then(async (outcome) => {
        clearInterval(timer)
        if (outcome.error) {
          const text = await outcome.error.text()
          await write(
            `event: error\ndata: ${JSON.stringify({ body: text, ...(outcome.code ? { code: outcome.code } : {}), status: outcome.error.status })}\n\n`,
          )
        }
        closed = true
        await writer.close().catch(() => undefined)
      })
      .catch(async (error: unknown) => {
        clearInterval(timer)
        const message = error instanceof Error ? error.message : String(error)
        await write(`event: error\ndata: ${JSON.stringify({ body: message, status: 500 })}\n\n`)
        closed = true
        await writer.close().catch(() => undefined)
      })

    ctx?.waitUntil(running)
    return new Response(stream.readable, {
      headers: {
        'cache-control': 'no-store',
        'content-type': 'text/event-stream',
      },
    })
  }

  async function openReadOnlyRuntime(
    read: ReadMeta,
    env: E,
    params: SessionParams,
  ): Promise<AgentRuntime.AgentRuntime> {
    // Transient read-only opens (GET /turns/:id legacy fallback, GET /events, GET /subagents)
    // use the dedicated readOnly semaphore so active drives NEVER 503-livelock turn reading/draining.
    const reservation = await IsolateMemory.admit({
      budgetBytes: isolateBudget,
      child: false,
      hasWorkspace: false,
      readOnly: true,
      waitMs: 3_000,
    })
    const { descriptor, scope, stub } = params
    const meta = read
    const provider =
      (meta.metadata.model_provider as Contracts.ModelProvider | undefined) ?? 'claude'
    const readDescriptor: App.SessionDescriptor = {
      ...descriptor,
      claude_orchestration:
        (meta.metadata.claude_orchestration as Contracts.ClaudeOrchestration | undefined) ??
        'code_mode',
      codex_orchestration:
        (meta.metadata.codex_orchestration as Contracts.CodexOrchestration | undefined) ??
        'code_mode',
      executor_id: meta.metadata.executor || undefined,
      model: meta.metadata.model,
      payer: meta.metadata.payer as Contracts.Payer | undefined,
      provider,
      subagents:
        meta.metadata.subagents === undefined ? undefined : meta.metadata.subagents === 'true',
    }
    const readSql = RemoteSql.readOnly(stub, {
      readAhead: meta === read ? read.read_ahead : undefined,
      valueLimit: meta.value_limit,
    })
    const ref: RunnerRef<E> = {
      abort: new AbortController(),
      attachedHands: meta.attached_hands,
      cancelled: new Set(),
      child: undefined,
      childAlarm: false,
      childNotices: [],
      childSpecs: new Map(),
      descriptor: readDescriptor,
      env,
      epoch: 0,
      handCancels: new Set(),
      handPending: new Set(),
      handVersion: 0,
      syncedHandVersion: 0,
      live: () => {},
      metadata: { ...meta.metadata },
      pendingSteers: [],
      published: () => {},
      releaseHands: () => {},
      scope,
      steerAcks: new Map(),
      steering: new Set(),
      stub,
      takenSteers: new Set(),
      watched: false,
    }
    let runtime: AgentRuntime.AgentRuntime
    try {
      runtime = await openRuntime({
        attachedHands: [],
        descriptor: readDescriptor,
        env,
        epoch: 0,
        readOnly: true,
        ref,
        scope,
        sessionDate: meta.session_date ?? new Date().toISOString().slice(0, 10),
        sessionId: meta.session_id ?? '',
        sql: readSql,
        stub,
      })
    } catch (error) {
      reservation.release()
      throw error
    }
    const isolateId = IsolateMemory.register(
      {
        active: true,
        child: false,
        evict: async () => {},
        hasWorkspace: false,
        lastUsedAt: () => Date.now(),
        memoryBytes: () => runtime.memoryBytes,
        readOnly: true,
      },
      reservation,
    )
    const originalDispose = runtime.dispose.bind(runtime)
    runtime.dispose = async () => {
      try {
        await originalDispose()
      } finally {
        IsolateMemory.unregister(isolateId)
      }
    }
    return runtime
  }

  async function admitRecover(
    params: SessionParams,
  ): Promise<
    | { admitted: false }
    | { admitted: true; reservation?: IsolateMemory.Reservation | undefined }
  > {
    const key = warmKey(params.account, params.name, params.scope)
    const active = driving.get(key)
    if (active && isDriveStale(active)) {
      await reclaimZombieDrive(key, active)
    }
    if (driving.has(key) || resuming.has(key)) return { admitted: true }
    const existing = warm.get(key)
    if (existing && !isKeyActive(key)) {
      await evict(key, existing)
    }
    try {
      const reservation = await IsolateMemory.admit({
        budgetBytes: isolateBudget,
        child: false,
        hasWorkspace: app.workspace !== false,
        maxActive: maxConcurrentActive,
        waitMs: app.workspace !== false ? 150 : 0,
      })
      return { admitted: true, reservation }
    } catch (error) {
      if (error instanceof IsolateMemory.CapacityError) return { admitted: false }
      throw error
    }
  }

  async function resumeSession(
    env: E,
    params: SessionParams,
    seedInput: Record<string, unknown> = {},
    resumeOptions: {
      ifIdle?: boolean | undefined
      maxDurationMs?: number | undefined
      reservation?: IsolateMemory.Reservation | undefined
      signal?: AbortSignal | undefined
    } = {},
  ): Promise<'busy' | 'done'> {
    const { account, descriptor, name, scope, stub } = params
    const key = warmKey(account, name, scope)
    if (resumeOptions.signal?.aborted) return 'busy'
    // A reset or cancelled drive ends once the child turns it waits on settle, which a child
    // notice does right after it arms this alarm.
    const stale = driving.get(key)
    if (stale) {
      if (isDriveStale(stale)) {
        await reclaimZombieDrive(key, stale)
      } else if (stale.abort.signal.aborted) {
        await Promise.race([stale.done, new Promise((resolve) => setTimeout(resolve, 1000))])
        if (driving.get(key) === stale) await reclaimZombieDrive(key, stale)
      }
    }
    if (driving.has(key) || resuming.has(key)) return 'busy'
    resuming.add(key)
    let acquiredSession: WarmSession<E> | undefined
    try {
      const acquired = await acquireSession({
        active: true,
        admitWaitMs: 0,
        deferQueued: true,
        descriptor,
        env,
        forceBegin: !resumeOptions.ifIdle,
        ifIdle: resumeOptions.ifIdle,
        input: seedInput,
        key,
        reservation: resumeOptions.reservation,
        scope,
        stub,
      })
      if (resumeOptions.signal?.aborted) {
        if (acquired.session) await evict(key, acquired.session)
        return 'busy'
      }
      if (acquired.busy) return 'busy'
      if (acquired.error || !acquired.session) {
        const status = acquired.error?.status ?? 500
        return status >= 400 && status < 500 && status !== 408 && status !== 429 ? 'done' : 'busy'
      }
      const session = acquired.session
      acquiredSession = session
      const deferredQueued = acquired.deferredQueued ?? []
      const delivery = attachEventDelivery(session.ref, session.runtime, stub, scope)
      let pending: Awaited<ReturnType<typeof session.runtime.pending>>
      try {
        pending = await session.runtime.pending(scope)
      } catch {
        await evict(key, session)
        return 'busy'
      }
      const held: number[] = []
      for (const steer of session.ref.pendingSteers.splice(0)) {
        if (await logged(session.runtime, steer)) {
          session.ref.takenSteers.add(steer.id)
          held.push(steer.id)
        } else session.ref.pendingSteers.push(steer)
      }
      await ackSteers(session.ref, held)
      if (
        deferredQueued.length === 0 &&
        pending.length === 0 &&
        session.ref.pendingSteers.length === 0
      ) {
        await delivery.flush()
        await stub.setAlarm({ delay_ms: null, epoch: session.epoch }).catch(() => undefined)
        if (keepsCrossRequestIo(session)) await evict(key, session)
        return 'done'
      }
      const slice =
        resumeOptions.maxDurationMs !== undefined
          ? { maxDurationMs: resumeOptions.maxDurationMs, yielded: false }
          : undefined
      let failed = false
      let aborted = false
      let triggerAbortWait: (() => void) | undefined
      const onAbort = () => {
        if (aborted) return
        aborted = true
        const reason = new Error('recovery slice aborted')
        if (!session.ref.abort.signal.aborted) session.ref.abort.abort(reason)
        session.ref.releaseHands()
        const active = driving.get(key)
        if (active && active.runtime === session.runtime) {
          if (!active.abort.signal.aborted) active.abort.abort(reason)
        }
        triggerAbortWait?.()
      }
      const signal = resumeOptions.signal
      if (signal) {
        if (signal.aborted) onAbort()
        else signal.addEventListener('abort', onAbort, { once: true })
      }
      try {
        const work = (async () => {
          if (aborted) return
          const drive = (requestId: string) =>
            driveToCompletion({
              activeKey: key,
              descriptor: session.ref.descriptor,
              ref: session.ref,
              remoteSql: session.remoteSql,
              requestId,
              runtime: session.runtime,
              scope,
              sessionId: session.sessionId,
              slice,
            })
          if (pending.length > 0) await drive(pending[0]!.report.request_id)
          // A crash can cut off the running turn before its log took it, leaving it only in the
          // session object's queue: it runs, and takes the steers sent to it, before any steer
          // left over runs as a turn of its own.
          if (!aborted && !slice?.yielded && deferredQueued.length > 0) {
            await runQueued({
              activeKey: key,
              queued: deferredQueued,
              ref: session.ref,
              remoteSql: session.remoteSql,
              runtime: session.runtime,
              scope,
              sessionId: session.sessionId,
              slice,
            })
          }
          const steer = session.ref.pendingSteers[0]
          if (!aborted && !slice?.yielded && steer) await drive(steer.request_id)
        })()
          .then(async () => {
            if (!aborted) {
              await delivery.flush()
              session.watched = session.ref.watched
            }
          })
          .catch(async () => {
            failed = true
            await evict(key)
          })
        if (signal) {
          const abortBound = new Promise<void>((resolve) => {
            const arm = () => void settledWithin(work).then(resolve)
            if (aborted) arm()
            else triggerAbortWait = arm
          })
          await Promise.race([work, abortBound])
        } else {
          await work
        }
      } finally {
        signal?.removeEventListener('abort', onAbort)
      }
      if (aborted) {
        await stub.armRecoveryAlarm({ delay_ms: 250, handoff: true }).catch(() => undefined)
        await evict(key, session)
        return 'busy'
      }
      if (slice?.yielded) {
        await stub.armRecoveryAlarm({ delay_ms: 250, handoff: true }).catch(() => undefined)
        await evict(key, session)
        return 'done'
      }
      if (!failed) {
        await stub.setAlarm({ delay_ms: null, epoch: session.epoch }).catch(() => undefined)
      }
      const retireBytes = runtimeMemoryBudgetBytes
      if (session.runtime.memoryBytes > retireBytes || keepsCrossRequestIo(session))
        await evict(key, session)
      return failed ? 'busy' : 'done'
    } finally {
      resuming.delete(key)
      if (acquiredSession) endUse(key, acquiredSession)
    }
  }

  async function reported(
    runtime: AgentRuntime.AgentRuntime,
    scope: string,
    sessionId: string | undefined,
    pageSize: number,
    turn: Contracts.TurnView,
    env: E,
    codexCalls?: string | undefined,
  ): Promise<Contracts.TurnReport> {
    const report = turn.report
    if (report.status !== 'completed') return report
    const metadata = (turn.metadata ?? {}) as { model?: unknown; provider?: unknown }
    const provider = (
      typeof metadata.provider === 'string' ? metadata.provider : 'claude'
    ) as Contracts.ModelProvider
    const submittedModel =
      typeof metadata.model === 'string' ? metadata.model : defaultModel(env, provider)
    const usage = {
      input_tokens: 0,
      cached_input_tokens: 0,
      cache_write_input_tokens: 0,
      output_tokens: 0,
      reasoning_output_tokens: 0,
      total_tokens: 0,
    }
    let message: string | undefined
    let model: unknown
    let after = 0
    const seenCodex = new Map<string, number>()
    for (;;) {
      const page = await runtime.page(scope, after, pageSize, { request_id: report.request_id })
      const events = codexCalls ? enrichCodexCalls(page.events, codexCalls, seenCodex) : page.events
      for (const logged of events) {
        const inner = (logged.event as { event?: { payload?: unknown; type?: unknown } }).event
        const payload = (inner?.payload ?? {}) as Record<string, unknown>
        if (inner?.type === 'assistant.message' && typeof payload.text === 'string')
          message = payload.text
        else if (inner?.type === 'model.call.completed') {
          model = payload.model
          const called = (payload.usage ?? {}) as {
            input_tokens?: number
            input_tokens_details?: { cache_write_tokens?: number; cached_tokens?: number }
            output_tokens?: number
            output_tokens_details?: { reasoning_tokens?: number }
            total_tokens?: number
          }
          usage.input_tokens += called.input_tokens ?? 0
          usage.cached_input_tokens += called.input_tokens_details?.cached_tokens ?? 0
          usage.cache_write_input_tokens += called.input_tokens_details?.cache_write_tokens ?? 0
          usage.output_tokens += called.output_tokens ?? 0
          usage.reasoning_output_tokens += called.output_tokens_details?.reasoning_tokens ?? 0
          usage.total_tokens += called.total_tokens ?? 0
        }
      }
      if (!page.has_more || page.next_cursor <= after) break
      after = page.next_cursor
    }
    if (message === undefined) return report
    return {
      ok: {
        session_id: sessionId,
        // A Codex turn's logged model calls carry no model (its gate log keeps only the response's
        // id and output), so the model the turn was submitted with stands in.
        model: model ?? submittedModel,
        message,
        usage,
      },
      request_id: report.request_id,
      status: report.status,
    }
  }

  async function handleReadTurn(
    requestId: string,
    env: E,
    ctx: ExecutionContext | undefined,
    params: SessionParams,
  ): Promise<Response> {
    const { account, name, scope, stub } = params
    const key = warmKey(account, name, scope)
    const pageSize = eventPageSize
    let active = driving.get(key)
    if (active) {
      if (active.requestId === requestId && isDriveFreshForRead(active)) {
        return json({
          request_id: requestId,
          status: active.cancelRequested.has(requestId) ? 'cancelled' : 'running',
        })
      }
      if (active.requestId !== requestId && isDriveStale(active)) {
        await reclaimZombieDrive(key, active)
        active = undefined
      }
    }
    const held = active ? undefined : warm.get(key)
    if (held && held.runtime.reusable) {
      held.ref.env = env
      held.ref.stub = stub
      const found = await withWarmRead(key, held.runtime, async () => {
        const turn = await held.runtime.turn(scope, requestId).catch(() => null)
        return (
          turn &&
          reported(
            held.runtime,
            scope,
            held.sessionId,
            pageSize,
            turn,
            env,
            held.metadata.codex_calls,
          )
        )
      })
      if (found && !unfinishedStatuses.has(found.status)) return json(found)
    }
    const meta = await stub.readOpen({ request_id: requestId, scope })
    if (meta.turn_report !== undefined) {
      if (active && driving.get(key) === active && active.requestId === requestId) {
        await reclaimZombieDrive(key, active)
      }
      try {
        return json(JSON.parse(meta.turn_report))
      } catch {}
    }
    if (active && driving.get(key) === active && !meta.active_running && !meta.lease_fresh) {
      await reclaimZombieDrive(key, active)
      active = undefined
    }
    if (meta.active_running) {
      return json({
        request_id: requestId,
        status: meta.active_cancelled ? 'cancelled' : 'running',
      })
    }
    const queuedTurn = meta.pending_turns.find((entry) => entry.request_id === requestId)
    if (queuedTurn) {
      if (!meta.lease_fresh && !driving.has(key) && !resuming.has(key)) {
        if (ctx && env.SELF) {
          // Delegate recovery to DO alarm() -> streaming SELF /recover so long turns never get
          // trapped inside Cloudflare Workers' 30s post-response ctx.waitUntil cap.
          await stub.armRecoveryAlarm({ delay_ms: 0 }).catch(() => undefined)
        } else {
          let parsedSeed: Record<string, unknown> = {}
          try {
            parsedSeed = JSON.parse(queuedTurn.input) as Record<string, unknown>
          } catch {}
          if (ctx)
            ctx.waitUntil(
              resumeSession(env, params, parsedSeed, { ifIdle: true, maxDurationMs: 20_000 }),
            )
          else await resumeSession(env, params, parsedSeed, { ifIdle: true })
        }
      }
      const updated = warm.get(key)
      if (updated?.runtime.reusable) {
        const refreshed = await updated.runtime.turn(scope, requestId).catch(() => null)
        if (refreshed) return json(refreshed.report)
      }
      return json({ request_id: requestId, status: 'queued' })
    }
    if (!meta.has_gates) return json({ error: 'request not found' }, 404)
    const runtime = await openReadOnlyRuntime(meta, env, params)
    let found: Awaited<ReturnType<typeof runtime.turn>>
    try {
      found = await runtime.turn(scope, requestId)
      if (found)
        found = {
          ...found,
          report: await reported(
            runtime,
            scope,
            meta.session_id,
            pageSize,
            found,
            env,
            meta.metadata.codex_calls,
          ),
        }
    } finally {
      await runtime.dispose().catch(() => undefined)
    }
    if (!found) return json({ error: 'request not found' }, 404)
    if (!unfinishedStatuses.has(found.report.status) && stub.saveTurnReport) {
      const serialized = JSON.stringify(found.report)
      if (encoder.encode(serialized).byteLength <= valueLimit) {
        await stub
          .saveTurnReport({
            report: serialized,
            request_id: requestId,
            scope,
          })
          .catch(() => undefined)
      }
    }
    if (unfinishedStatuses.has(found.report.status) && !meta.lease_fresh && !driving.has(key)) {
      if (ctx && env.SELF) {
        await stub.armRecoveryAlarm({ delay_ms: 0 }).catch(() => undefined)
      } else if (ctx) {
        ctx.waitUntil(resumeSession(env, params, {}, { ifIdle: true, maxDurationMs: 20_000 }))
      } else {
        await resumeSession(env, params, {}, { ifIdle: true })
      }
      const updated = warm.get(key)
      if (updated?.runtime.reusable) {
        const refreshed = await withWarmRead(key, updated.runtime, () =>
          updated.runtime.turn(scope, requestId).catch(() => null),
        )
        if (refreshed) return json(refreshed.report)
      }
    }
    return json(found.report)
  }

  async function handleEvents(request: Request, env: E, params: SessionParams): Promise<Response> {
    if (request.method !== 'GET') return json({ error: 'method not allowed' }, 405)
    const url = new URL(request.url)
    const after = Math.max(
      Number(url.searchParams.get('after') ?? '0'),
      Number(request.headers.get('last-event-id') ?? '0'),
    )
    const maxPage = eventPageSize
    const limit = Number(url.searchParams.get('limit') ?? String(maxPage))
    const rawMaxBytes = url.searchParams.get('max_bytes')
    const requestedMaxBytes =
      rawMaxBytes === null ? eventPageDefaultBytes : Number(rawMaxBytes)
    if (
      !Number.isSafeInteger(after) ||
      after < 0 ||
      !Number.isSafeInteger(limit) ||
      limit < 1 ||
      limit > maxPage ||
      !Number.isSafeInteger(requestedMaxBytes) ||
      requestedMaxBytes < 1
    )
      return json({ error: 'invalid event cursor' }, 400)
    const maxBytes = Math.min(requestedMaxBytes, eventPageMaxBytes)

    const live = url.searchParams.get('live') === '1'
    const wantsStream = request.headers.get('accept')?.includes('text/event-stream') ?? false
    if (wantsStream && live) return params.stub.fetch(request)

    const { account, name, scope, stub } = params
    const key = warmKey(account, name, scope)
    const held = warm.get(key)
    let page: Contracts.LogPage
    let runConfig: string | undefined
    let codexCalls: string | undefined
    let priorModelCalls: Map<string, number> | undefined
    let hasSubagentEvents = false
    if (after >= subagentSeqBase) {
      const sub = stub.readSubagentEvents
        ? await stub.readSubagentEvents({ after_id: after - subagentSeqBase, limit, scope })
        : { events: [], has_more: false }
      const rebased = sub.events.map((event) => ({ ...event, seq: subagentSeqBase + event.seq }))
      page = {
        events: rebased,
        has_more: sub.has_more,
        next_cursor: rebased.length > 0 ? rebased[rebased.length - 1]!.seq : after,
      }
    } else {
      if (!driving.has(key) && held && held.runtime.reusable) {
        held.ref.env = env
        held.ref.stub = stub
        runConfig = held.metadata.run_config
        codexCalls = held.metadata.codex_calls
        hasSubagentEvents = held.ref.hasSubagentEvents ?? false
        page = await withWarmRead(key, held.runtime, async () => {
          const next = await held.runtime.page(scope, after, limit, { max_bytes: maxBytes })
          if (after > 0 && codexCalls && hasZeroUsageModelCall(next.events)) {
            priorModelCalls = await countPriorModelCalls(
              held.runtime,
              scope,
              after,
              maxPage,
              eventPageDefaultBytes,
            )
          }
          return next
        })
      } else {
        const meta = await stub.readOpen({ scope })
        runConfig = meta.metadata.run_config
        codexCalls = meta.metadata.codex_calls
        hasSubagentEvents = meta.has_subagent_events ?? false
        if (!meta.has_gates) {
          page = { events: [], has_more: false, next_cursor: after }
        } else {
          const runtime = await openReadOnlyRuntime(meta, env, params)
          try {
            page = await runtime.page(scope, after, limit, { max_bytes: maxBytes })
            if (after > 0 && codexCalls && hasZeroUsageModelCall(page.events)) {
              priorModelCalls = await countPriorModelCalls(
                runtime,
                scope,
                after,
                maxPage,
                eventPageDefaultBytes,
              )
            }
          } finally {
            await runtime.dispose().catch(() => undefined)
          }
        }
      }
      if (codexCalls && page.events.length > 0) {
        page = { ...page, events: enrichCodexCalls(page.events, codexCalls, priorModelCalls) }
      }
      if (runConfig && page.events.length > 0) {
        page = { ...page, events: enrichRunStarted(page.events, runConfig) }
      }
      if (!page.has_more && hasSubagentEvents && stub.readSubagentEvents) {
        const remaining = limit - page.events.length
        if (remaining > 0) {
          const sub = await stub.readSubagentEvents({ after_id: 0, limit: remaining, scope })
          const rebased = sub.events.map((event) => ({
            ...event,
            seq: subagentSeqBase + event.seq,
          }))
          if (rebased.length > 0) {
            page = {
              events: [...page.events, ...rebased],
              has_more: sub.has_more,
              next_cursor: rebased[rebased.length - 1]!.seq,
            }
          }
        } else {
          page = { ...page, has_more: true }
        }
      }
    }

    if (!wantsStream) return json(page)
    const chunks = page.events.map(
      (event: Contracts.LoggedEvent) =>
        `id: ${event.seq}\ndata: ${JSON.stringify({ ...event, streamed_at: Date.now() })}\n\n`,
    )
    return new Response(chunks.join(''), {
      headers: {
        'cache-control': 'no-store',
        'content-type': 'text/event-stream',
      },
    })
  }

  async function handleCancel(requestId: string, env: E, params: SessionParams): Promise<Response> {
    const { account, descriptor, name, scope, stub } = params
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
    const key = warmKey(account, name, scope)
    const active = driving.get(key)
    const result = await stub.cancelTurn({ request_id: requestId, scope })
    if (active && active.requestId === requestId) {
      active.cancelRequested.add(requestId)
      for (
        let wait = 0;
        wait < 40 &&
        driving.get(key) === active &&
        !active.cancelApplied.has(requestId) &&
        !active.evictApplied;
        wait++
      ) {
        await new Promise((resolve) => setTimeout(resolve, 5))
      }
      return json({ request_id: requestId, status: 'cancelling' }, 202)
    }
    if (result.running) return json({ request_id: requestId, status: 'cancelling' }, 202)

    const held = driving.has(key) ? undefined : warm.get(key)
    if (held && held.runtime.reusable) {
      held.ref.env = env
      held.ref.stub = stub
      const cancelled = await held.runtime.cancel(scope, requestId, {}).catch(() => null)
      if (cancelled?.turn) {
        if (!unfinishedStatuses.has(cancelled.turn.report.status)) {
          await persistTurnReport({
            env,
            epoch: held.epoch,
            ref: held.ref,
            requestId,
            runtime: held.runtime,
            scope,
            sessionId: held.sessionId,
            turnView: cancelled.turn,
          })
        }
        return json(cancelled.turn.report, cancelled.dequeued ? 200 : 202)
      }
    }
    void env
    return json(
      { request_id: requestId, status: result.cancelled ? 'cancelled' : 'cancelling' },
      result.cancelled ? 200 : 202,
    )
  }

  async function handleWarm(request: Request, env: E, params: SessionParams): Promise<Response> {
    if (request.method !== 'POST') return json({ error: 'method not allowed' }, 405)
    const { account, descriptor, name, scope, stub } = params
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
    const input = ((await request.json().catch(() => null)) ?? {}) as Record<string, unknown>
    const invalid = invalidTurn(input, { offered, subagents: app.subagents })
    if (invalid) return invalid

    const key = warmKey(account, name, scope)
    if (driving.has(key)) return new Response(null, { status: 204 })
    let acquired: Awaited<ReturnType<typeof acquireSession>>
    try {
      acquired = await acquireSession({
        admitWaitMs: 0,
        descriptor,
        env,
        forceBegin: false,
        ifIdle: true,
        input,
        key,
        scope,
        skipHandWait: true,
        stub,
      })
    } catch (error) {
      if (error instanceof IsolateMemory.CapacityError) return new Response(null, { status: 204 })
      throw error
    }
    if (acquired.busy) return new Response(null, { status: 204 })
    if (acquired.error) return acquired.error
    const session = acquired.session!
    try {
      const provider = session.ref.descriptor.provider ?? 'claude'
      const model = session.ref.descriptor.model ?? defaultModel(env, provider)
      const wireProvider = Contracts.wireProvider(provider, model)
      if (wireProvider === 'codex' && workersAiModel(model))
        return new Response(null, { status: 204 })

      const warmed = await egress(env).fetch(
        new Request('https://egress.internal/warm', {
          headers: {
            'x-nanocode-model': headerJson({
              authority: {
                account_id: descriptor.account_id,
                session_id: session.sessionId,
                session_name: descriptor.session_name,
              },
              model,
              ...(session.ref.descriptor.payer ? { payer: session.ref.descriptor.payer } : {}),
              provider: wireProvider,
              subscription: session.ref.descriptor.subscription,
            }),
          },
          method: 'POST',
        }),
      )
      await warmed.body?.cancel()
      return new Response(null, { status: warmed.ok ? 204 : warmed.status })
    } finally {
      const requiredHand = typeof input.hand === 'string' ? input.hand : session.ref.descriptor.hand
      const missingRequiredHand =
        requiredHand !== undefined &&
        !session.attachedHands.some((entry) => entry.hand === requiredHand)
      if (keepsCrossRequestIo(session) || missingRequiredHand) await evict(key, session)
    }
  }

  async function handleFiles(
    request: Request,
    env: E,
    params: SessionParams,
    rest: string,
  ): Promise<Response> {
    if (app.workspace === false) return json({ error: 'this deployment has no workspace' }, 404)
    const { descriptor, scope, stub } = params
    const root = app.workspace?.cwd ?? '/workspace'
    const url = new URL(request.url)
    if (request.method === 'GET') {
      const meta = await stub.readMeta({ scope })
      const fs = SqlFileSystem.create(RemoteSql.readOnly(stub, { valueLimit: meta.value_limit }), {
        scope,
      })
      return url.searchParams.has('list')
        ? await Files.listing(fs, rest, { root })
        : await Files.response(fs, rest, { root })
    }
    if (request.method !== 'POST' || rest) return json({ error: 'method not allowed' }, 405)
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
    if (Number(request.headers.get('content-length') ?? 0) > Files.maxUploadBytes) {
      await request.body?.cancel().catch(() => undefined)
      return json({ error: 'attachments are at most ' + Files.maxUploadBytes + ' bytes' }, 413)
    }
    const key = warmKey(params.account, params.name, scope)
    const held = warm.get(key)
    const begun = await stub.begin({ ...(held ? { reuse_epoch: held.epoch } : {}), scope })
    if (begun.kind === 'busy') return json({ error: 'session is busy' }, 409)
    const remoteSql = RemoteSql.create(stub, { epoch: begun.epoch, valueLimit: begun.value_limit })
    const fs = SqlFileSystem.create(remoteSql, { scope })
    const bytes = new Uint8Array(await request.arrayBuffer())
    const uploaded = await Files.upload(fs, url.searchParams.get('name') ?? '', bytes, {
      dir: root + '/uploads',
      replace: url.searchParams.get('replace') === '1',
    })
    void env
    return uploaded instanceof Response ? uploaded : json(uploaded)
  }

  async function handleSideQuestion(
    request: Request,
    env: E,
    params: SessionParams,
  ): Promise<Response> {
    if (request.method !== 'POST') return json({ error: 'method not allowed' }, 405)
    const { account, descriptor, name, scope, stub } = params
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
    const body = await bodyText(request, valueLimit)
    if (body === undefined) return json({ error: tooLarge }, 413)
    const input = (() => {
      try {
        return JSON.parse(body) as unknown
      } catch {
        return null
      }
    })()
    if (input === null || typeof input !== 'object' || Array.isArray(input))
      return json({ error: 'the body must be a JSON object' }, 400)
    const unknown = Object.keys(input).filter((field) => field !== 'question')
    if (unknown.length) return json({ error: `unknown field ${unknown[0]}` }, 400)
    const question = (input as { question?: unknown }).question
    if (typeof question !== 'string' || !question.trim())
      return json({ error: 'question must be a nonempty string' }, 400)

    const key = warmKey(account, name, scope)
    const held = warm.get(key)
    if (held && held.runtime.reusable) {
      held.ref.env = env
      held.ref.stub = stub
      try {
        return json(
          await withWarmRead(key, held.runtime, () => held.runtime.sideQuestion({ question })),
        )
      } catch (error) {
        return json({ error: error instanceof Error ? error.message : String(error) }, 409)
      }
    }
    const meta = await stub.readMeta({ scope })
    if (!meta.has_gates)
      return json({ error: 'the session has no conversation to ask about yet' }, 409)
    const runtime = await openReadOnlyRuntime(meta, env, params)
    try {
      return json(await runtime.sideQuestion({ question }))
    } catch (error) {
      return json({ error: error instanceof Error ? error.message : String(error) }, 409)
    } finally {
      await runtime.dispose().catch(() => undefined)
    }
  }

  async function handleSubagents(
    request: Request,
    env: E,
    ctx: ExecutionContext | undefined,
    params: SessionParams,
    item: string | undefined,
    action: string | undefined,
  ): Promise<Response> {
    const { account, descriptor, name, scope, stub } = params
    const url = new URL(request.url)
    const id = item === undefined ? undefined : Number(item)
    if (id !== undefined && (!Number.isSafeInteger(id) || id <= 0))
      return json({ error: 'subagent ids are positive integers' }, 400)
    const key = warmKey(account, name, scope)

    if (request.method === 'GET' && action === undefined) {
      const held = warm.get(key)
      if (held) {
        held.ref.env = env
        held.ref.stub = stub
      }
      const limitParam = url.searchParams.get('limit')
      const afterParam = url.searchParams.get('after')
      if (id === undefined && (limitParam !== null || afterParam !== null)) {
        const pageLimit = limitParam === null ? 100 : Number(limitParam)
        const afterId = afterParam === null ? undefined : Number(afterParam)
        if (!Number.isSafeInteger(pageLimit) || pageLimit <= 0)
          return json({ error: 'limit must be a positive integer' }, 400)
        if (afterId !== undefined && (!Number.isSafeInteger(afterId) || afterId < 0))
          return json({ error: 'after must be a nonnegative integer' }, 400)
        if (held && held.runtime.reusable)
          return json(
            await withWarmRead(key, held.runtime, () =>
              held.runtime.subagents.agentsPage({
                ...(afterId === undefined ? {} : { after: afterId }),
                limit: pageLimit,
              }),
            ),
          )
        const meta = await stub.readMeta({ scope })
        if (!meta.has_gates) return json({ agents: [], next_after_agent_id: null })
        const runtime = await openReadOnlyRuntime(meta, env, params)
        try {
          return json(
            await runtime.subagents.agentsPage({
              ...(afterId === undefined ? {} : { after: afterId }),
              limit: pageLimit,
            }),
          )
        } finally {
          await runtime.dispose().catch(() => undefined)
        }
      }

      if (held && held.runtime.reusable) {
        const agents = await withWarmRead(key, held.runtime, () => held.runtime.subagents.agents())
        if (id === undefined) return json({ agents })
        const found = agents.find((entry) => entry.agent_id === id)
        return found ? json(found) : json({ error: 'subagent not found' }, 404)
      }
      const cached = await stub.subagentDirectory({ scope })
      if (cached !== null) {
        const agents = JSON.parse(cached) as Contracts.AgentDirectoryEntry[]
        if (id === undefined) return json({ agents })
        const found = agents.find((entry) => entry.agent_id === id)
        return found ? json(found) : json({ error: 'subagent not found' }, 404)
      }
      const meta = await stub.readMeta({ scope })
      if (!meta.has_gates)
        return id === undefined ? json({ agents: [] }) : json({ error: 'subagent not found' }, 404)
      const runtime = await openReadOnlyRuntime(meta, env, params)
      try {
        const agents = await runtime.subagents.agents()
        if (id === undefined) return json({ agents })
        const found = agents.find((entry) => entry.agent_id === id)
        return found ? json(found) : json({ error: 'subagent not found' }, 404)
      } finally {
        await runtime.dispose().catch(() => undefined)
      }
    }

    if (request.method === 'GET' && action === 'events' && id !== undefined) {
      const after = Number(url.searchParams.get('after') ?? '0')
      const maxPage = eventPageSize
      const limit = Number(url.searchParams.get('limit') ?? String(maxPage))
      const subtree = url.searchParams.get('subtree') === '1'
      const held = warm.get(key)
      const reusable = held?.runtime.reusable ? held : undefined
      if (reusable) {
        reusable.ref.env = env
        reusable.ref.stub = stub
      }
      const meta = reusable ? undefined : await stub.readMeta({ scope })
      const hasStoredSubagents = reusable
        ? (reusable.ref.hasSubagentEvents ?? false)
        : (meta?.has_subagent_events ?? false)
      if (hasStoredSubagents && stub.readSubagentEvents) {
        const members = new Set<number>([id])
        const matched: Contracts.LoggedEvent[] = []
        let afterId = after >= subagentSeqBase ? after - subagentSeqBase : after
        let cursor = after
        let hasMore = false
        for (let scanned = 0; scanned < subagentScanPages; scanned++) {
          const page = await stub.readSubagentEvents({ after_id: afterId, limit: maxPage, scope })
          for (const rawEvent of page.events) {
            const event = { ...rawEvent, seq: subagentSeqBase + rawEvent.seq }
            afterId = rawEvent.seq
            const updated = Subagents.update(event)
            if (updated && Subagents.belongs(updated, { members, subtree })) {
              matched.push(event)
              if (matched.length >= limit) {
                cursor = event.seq
                hasMore = true
                break
              }
            }
            cursor = event.seq
          }
          if (matched.length >= limit || !page.has_more) {
            hasMore = matched.length >= limit || page.has_more
            break
          }
        }
        return json({ events: matched, has_more: hasMore, next_cursor: cursor })
      }
      if (!reusable && !meta?.has_gates)
        return json({ events: [], has_more: false, next_cursor: after })
      const runtime = reusable ? reusable.runtime : await openReadOnlyRuntime(meta!, env, params)
      const dispose = runtime !== reusable?.runtime
      const scan = async (): Promise<Response> => {
        try {
          const members = new Set<number>([id])
          const matched: Contracts.LoggedEvent[] = []
          let cursor = after
          let hasMore = false
          for (let scanned = 0; scanned < subagentScanPages; scanned++) {
            const page = await runtime.page(scope, cursor, maxPage)
            for (const event of page.events) {
              const updated = Subagents.update(event)
              if (updated && Subagents.belongs(updated, { members, subtree })) {
                matched.push(event)
                if (matched.length >= limit) {
                  cursor = event.seq
                  hasMore = true
                  break
                }
              }
              cursor = event.seq
            }
            if (matched.length >= limit || !page.has_more) {
              hasMore = matched.length >= limit || page.has_more
              break
            }
          }
          const runConfig = reusable ? reusable.metadata.run_config : meta?.metadata.run_config
          const enriched = runConfig ? enrichRunStarted(matched, runConfig) : matched
          return json({ events: enriched, has_more: hasMore, next_cursor: cursor })
        } finally {
          if (dispose) await runtime.dispose().catch(() => undefined)
        }
      }
      return dispose ? scan() : withWarmRead(key, runtime, scan)
    }

    if (request.method !== 'POST' || id === undefined || action === undefined)
      return json({ error: 'method not allowed' }, 405)
    if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
    const body =
      action === 'messages' || action === 'side_question' || action === 'budget'
        ? await bodyText(request, valueLimit)
        : '{}'
    if (body === undefined) return json({ error: tooLarge }, 413)
    const input = (() => {
      try {
        return JSON.parse(body) as Record<string, unknown>
      } catch {
        return null
      }
    })()
    if (input === null || typeof input !== 'object' || Array.isArray(input))
      return json({ error: 'the body must be a JSON object' }, 400)

    const acquired = await acquireSession({
      descriptor,
      env,
      input: {},
      key,
      scope,
      stub,
    })
    if (acquired.error) return acquired.error
    const session = acquired.session!
    let evictInBackground = false
    try {
      if (action === 'messages') {
        const receipt = await session.runtime.subagents.sendUserMessage(id, {
          message: input.message as string,
          priority: input.priority as Contracts.MessagePriority | undefined,
        })
        const background = session.runtime
          .settle()
          .then(async () => {
            const agents = await session.runtime.subagents.agents().catch(() => [])
            if (agents.length > 0)
              await stub
                .saveSubagentDirectory({
                  body: JSON.stringify(agents),
                  epoch: session.epoch,
                  scope,
                })
                .catch(() => undefined)
          })
          .catch(() => undefined)
          .finally(async () => {
            if (keepsCrossRequestIo(session)) await evict(key, session)
          })
        evictInBackground = true
        if (ctx) ctx.waitUntil(background)
        else await background
        return json(receipt, 202)
      }
      if (action === 'side_question')
        return json(
          await session.runtime.subagents.sideQuestion(id, {
            question: input.question as string,
          }),
        )
      if (action === 'budget')
        return json({
          agent: await session.runtime.subagents.setBudget(id, input.budget_usd as number | null),
        })
      const agents =
        action === 'interrupt'
          ? await session.runtime.subagents.interrupt(id)
          : await session.runtime.subagents.close(id)
      return json({ agents })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      return json(
        { error: message },
        /unknown agent_id|no subagents|not a root session/.test(message) ? 404 : 409,
      )
    } finally {
      if (!evictInBackground && keepsCrossRequestIo(session)) await evict(key, session)
    }
  }

  return {
    admitRecover,
    evict: evictAccountSession,
    handleCancel,
    handleEvents,
    handleFiles,
    handleReadTurn,
    handleSideQuestion,
    handleSubagents,
    handleTurn,
    handleWarm,
    plans,
    resumeSession,
    warmCount: () => warm.size,
  }
}

export declare namespace create {
  type Options<E extends App.Env> = {
    app: App.create.Options<E>
    session(env: E, target: { account: string; name: string }): Promise<AgentSessionStub>
    valueLimit: number
  }

  type ReturnType<E extends App.Env> = {
    admitRecover?(
      params: SessionParams,
    ): Promise<
      | { admitted: false }
      | { admitted: true; reservation?: IsolateMemory.Reservation | undefined }
    >
    evict(account: string, name: string, options?: { deferActive?: boolean }): Promise<void>
    handleCancel(requestId: string, env: E, params: SessionParams): Promise<Response>
    handleEvents(request: Request, env: E, params: SessionParams): Promise<Response>
    handleFiles(request: Request, env: E, params: SessionParams, rest: string): Promise<Response>
    handleReadTurn(
      requestId: string,
      env: E,
      ctx: ExecutionContext | undefined,
      params: SessionParams,
    ): Promise<Response>
    handleSideQuestion(request: Request, env: E, params: SessionParams): Promise<Response>
    handleSubagents(
      request: Request,
      env: E,
      ctx: ExecutionContext | undefined,
      params: SessionParams,
      item: string | undefined,
      action: string | undefined,
    ): Promise<Response>
    handleTurn(
      request: Request,
      env: E,
      ctx: ExecutionContext | undefined,
      params: SessionParams,
    ): Promise<Response>
    handleWarm(request: Request, env: E, params: SessionParams): Promise<Response>
    plans: Plans.create.ReturnType<E & Plans.Env> | undefined
    resumeSession(
      env: E,
      params: SessionParams,
      seedInput?: Record<string, unknown>,
      resumeOptions?: {
        ifIdle?: boolean | undefined
        maxDurationMs?: number | undefined
        reservation?: IsolateMemory.Reservation | undefined
        signal?: AbortSignal | undefined
      },
    ): Promise<'busy' | 'done'>
    warmCount(): number
  }
}
