import { AsyncLocalStorage } from 'node:async_hooks'
import * as nodeCrypto from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'

export type ActorKind = 'worker' | 'do'

export const actorContext = new AsyncLocalStorage<ActorKind>()

export function runInDoActor<T>(fn: () => T): T {
  return actorContext.run('do', fn)
}

export function runInWorkerActor<T>(fn: () => T): T {
  return actorContext.run('worker', fn)
}

export function wrapDoActor<T extends object>(instance: T): T {
  return new Proxy(instance, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver)
      if (typeof value !== 'function') return value
      return function (this: unknown, ...args: unknown[]) {
        return actorContext.run('do', () =>
          (value as (...a: unknown[]) => unknown).apply(target, args),
        )
      }
    },
  })
}
import type * as Contracts from '../../src/Contracts.ts'

export class Rng {
  private state: number

  constructor(seed: number) {
    this.state = seed | 0 || 1
  }

  next(): number {
    let t = (this.state += 0x6d2b79f5)
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }

  int(min: number, max: number): number {
    return min + Math.floor(this.next() * (max - min + 1))
  }

  bool(probability = 0.5): boolean {
    return this.next() < probability
  }

  pick<T>(items: readonly T[]): T {
    return items[this.int(0, items.length - 1)]!
  }

  shuffle<T>(items: T[]): T[] {
    for (let i = items.length - 1; i > 0; i--) {
      const j = this.int(0, i)
      const tmp = items[i]!
      items[i] = items[j]!
      items[j] = tmp
    }
    return items
  }

  bytes(length: number): Uint8Array {
    const out = new Uint8Array(length)
    for (let i = 0; i < length; i++) out[i] = this.int(0, 255)
    return out
  }

  id(prefix: string): string {
    return prefix + '-' + Math.floor(this.next() * 1e9).toString(36)
  }

  fork(salt: number): Rng {
    return new Rng((this.state ^ Math.imul(salt + 1, 0x9e3779b1)) >>> 0 || 1)
  }
}

export async function yieldTicks(ticks = 2): Promise<void> {
  for (let i = 0; i < ticks; i++) await Promise.resolve()
}

export class VirtualClock {
  private current: number
  private originalNow: (() => number) | undefined

  constructor(startMs = 1_764_800_000_000) {
    this.current = startMs
  }

  now(): number {
    return this.current
  }

  advance(ms: number): number {
    this.current += ms
    return this.current
  }

  install(): void {
    if (this.originalNow) return
    this.originalNow = Date.now
    Date.now = () => this.current
  }

  restore(): void {
    if (!this.originalNow) return
    Date.now = this.originalNow
    this.originalNow = undefined
  }
}

export class DeterministicEnv {
  readonly clock: VirtualClock
  readonly rng: Rng
  private installed = false
  private origMathRandom: (() => number) | undefined
  private origGetRandomValues: Crypto['getRandomValues'] | undefined
  private origRandomUUID: Crypto['randomUUID'] | undefined
  private origSubtleDigest: SubtleCrypto['digest'] | undefined

  constructor(seed: number, startMs = 1_764_800_000_000) {
    this.clock = new VirtualClock(startMs + (seed & 0xffff) * 1000)
    this.rng = new Rng((seed ^ 0x5f3759df) >>> 0 || 1)
  }

  install(): void {
    if (this.installed) return
    this.installed = true
    this.clock.install()
    this.origMathRandom = Math.random
    Math.random = () => this.rng.next()

    const cryptoObj = globalThis.crypto
    if (cryptoObj) {
      this.origGetRandomValues = cryptoObj.getRandomValues.bind(cryptoObj)
      this.origRandomUUID = cryptoObj.randomUUID.bind(cryptoObj)
      if (cryptoObj.subtle) {
        this.origSubtleDigest = cryptoObj.subtle.digest.bind(cryptoObj.subtle)
        const fallbackDigest = this.origSubtleDigest
        Object.defineProperty(cryptoObj.subtle, 'digest', {
          configurable: true,
          writable: true,
          value: (algorithm: AlgorithmIdentifier, data: BufferSource): Promise<ArrayBuffer> => {
            const algoName = (
              typeof algorithm === 'string' ? algorithm : algorithm.name
            ).toLowerCase()
            const map: Record<string, string> = {
              'sha-1': 'sha1',
              'sha-256': 'sha256',
              'sha-384': 'sha384',
              'sha-512': 'sha512',
            }
            const nodeAlgo = map[algoName]
            if (!nodeAlgo) return fallbackDigest(algorithm, data)
            const view = ArrayBuffer.isView(data)
              ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
              : new Uint8Array(data)
            const buf = nodeCrypto.createHash(nodeAlgo).update(view).digest()
            const out = new Uint8Array(buf.byteLength)
            out.set(buf)
            return Promise.resolve(out.buffer)
          },
        })
      }
      const rng = this.rng
      Object.defineProperty(cryptoObj, 'getRandomValues', {
        configurable: true,
        writable: true,
        value: <T extends ArrayBufferView | null>(array: T): T => {
          if (array === null) return array
          const bytes = new Uint8Array(array.buffer, array.byteOffset, array.byteLength)
          for (let i = 0; i < bytes.length; i++) bytes[i] = rng.int(0, 255)
          return array
        },
      })
      Object.defineProperty(cryptoObj, 'randomUUID', {
        configurable: true,
        writable: true,
        value: (): `${string}-${string}-${string}-${string}-${string}` => {
          const b = rng.bytes(16)
          b[6] = (b[6]! & 0x0f) | 0x40
          b[8] = (b[8]! & 0x3f) | 0x80
          const hex = Array.from(b, (v) => v.toString(16).padStart(2, '0')).join('')
          return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`
        },
      })
    }
  }

  restore(): void {
    if (!this.installed) return
    this.installed = false
    this.clock.restore()
    if (this.origMathRandom) {
      Math.random = this.origMathRandom
      this.origMathRandom = undefined
    }
    const cryptoObj = globalThis.crypto
    if (cryptoObj && this.origGetRandomValues && this.origRandomUUID) {
      Object.defineProperty(cryptoObj, 'getRandomValues', {
        configurable: true,
        writable: true,
        value: this.origGetRandomValues,
      })
      Object.defineProperty(cryptoObj, 'randomUUID', {
        configurable: true,
        writable: true,
        value: this.origRandomUUID,
      })
      this.origGetRandomValues = undefined
      this.origRandomUUID = undefined
      if (cryptoObj.subtle && this.origSubtleDigest) {
        Object.defineProperty(cryptoObj.subtle, 'digest', {
          configurable: true,
          writable: true,
          value: this.origSubtleDigest,
        })
        this.origSubtleDigest = undefined
      }
    }
  }
}

export type SqlCursor<T = Record<string, unknown>> = {
  readonly columnNames: string[]
  readonly rowsRead: number
  readonly rowsWritten: number
  one(): T
  raw<R extends unknown[] = unknown[]>(): IterableIterator<R>
  toArray(): T[]
  [Symbol.iterator](): IterableIterator<T>
}

export class SimSqlStorage {
  readonly db: DatabaseSync
  rowsRead = 0
  rowsWritten = 0
  private failNextError: Error | undefined
  private failPredicate: ((query: string) => Error | undefined) | undefined

  constructor() {
    this.db = new DatabaseSync(':memory:')
  }

  injectFailure(error: Error): void {
    this.failNextError = error
  }

  setFaultHook(fn: ((query: string) => Error | undefined) | undefined): void {
    this.failPredicate = fn
  }

  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlCursor<T> {
    if (this.failNextError) {
      const err = this.failNextError
      this.failNextError = undefined
      throw err
    }
    if (this.failPredicate) {
      const err = this.failPredicate(query)
      if (err) throw err
    }

    const normalized = bindings.map((value) => {
      if (value instanceof ArrayBuffer) return new Uint8Array(value)
      if (value === undefined) return null
      return value
    })

    const trimmed = query.trim()
    const stmt = this.db.prepare(trimmed)
    const isReader =
      /^(SELECT|PRAGMA|WITH|EXPLAIN)\b/i.test(trimmed) || /\bRETURNING\b/i.test(trimmed)

    let objects: T[] = []
    let rawRows: unknown[][] = []
    let columnNames: string[] = []
    let readCount = 0
    let writeCount = 0

    if (isReader) {
      const cols = stmt.columns()
      columnNames = cols.map((c) => c.name)
      stmt.setReturnArrays(true)
      const rows = stmt.all(...(normalized as never[])) as unknown[][]
      rawRows = rows.map((row) =>
        row.map((val) =>
          val instanceof Uint8Array
            ? val.buffer.slice(val.byteOffset, val.byteOffset + val.byteLength)
            : val,
        ),
      )
      objects = rawRows.map((row) => {
        const clean: Record<string, unknown> = {}
        for (let i = 0; i < columnNames.length; i++) clean[columnNames[i]!] = row[i]
        return clean as T
      })
      readCount = rawRows.length
      this.rowsRead += readCount
    } else {
      const result = stmt.run(...(normalized as never[]))
      writeCount = Number(result.changes ?? 0)
      this.rowsWritten += writeCount
    }

    return {
      columnNames,
      rowsRead: readCount,
      rowsWritten: writeCount,
      one(): T {
        if (objects.length !== 1) throw new Error('expected exactly one row, got ' + objects.length)
        return objects[0]!
      },
      raw<R extends unknown[] = unknown[]>(): IterableIterator<R> {
        return (rawRows as R[])[Symbol.iterator]()
      },
      toArray(): T[] {
        return [...objects]
      },
      [Symbol.iterator](): IterableIterator<T> {
        return objects[Symbol.iterator]()
      },
    }
  }
}

export class SimWebSocket {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSING = 2
  static readonly CLOSED = 3

  readyState = SimWebSocket.OPEN
  peer: SimWebSocket | undefined
  sent: (string | ArrayBuffer)[] = []
  closeCode: number | undefined
  closeReason: string | undefined
  sendFailure: Error | undefined
  private attachment: unknown = null
  private listeners = new Map<string, Set<(event: unknown) => void>>()

  accept(): void {}

  addEventListener(type: string, listener: (event: unknown) => void): void {
    let set = this.listeners.get(type)
    if (!set) {
      set = new Set()
      this.listeners.set(type, set)
    }
    set.add(listener)
  }

  removeEventListener(type: string, listener: (event: unknown) => void): void {
    this.listeners.get(type)?.delete(listener)
  }

  emit(type: string, event: unknown): void {
    const list = this.listeners.get(type)
    if (!list) return
    for (const listener of Array.from(list)) listener(event)
  }

  send(data: string | ArrayBuffer): void {
    if (this.sendFailure) throw this.sendFailure
    if (this.readyState !== SimWebSocket.OPEN) throw new Error('WebSocket is not open')
    this.sent.push(data)
    const peer = this.peer
    if (peer && peer.readyState === SimWebSocket.OPEN) {
      peer.emit('message', { data })
    }
  }

  close(code = 1000, reason = ''): void {
    if (this.readyState === SimWebSocket.CLOSED) return
    this.readyState = SimWebSocket.CLOSED
    this.closeCode = code
    this.closeReason = reason
    this.emit('close', { code, reason })
    const peer = this.peer
    if (peer && peer.readyState !== SimWebSocket.CLOSED) {
      peer.readyState = SimWebSocket.CLOSED
      peer.closeCode = code
      peer.closeReason = reason
      peer.emit('close', { code, reason })
    }
  }

  drop(reason = 'network drop'): void {
    if (this.readyState === SimWebSocket.CLOSED) return
    this.readyState = SimWebSocket.CLOSED
    this.closeCode = 1006
    this.closeReason = reason
    this.emit('error', new Error(reason))
    this.emit('close', { code: 1006, reason })
    const peer = this.peer
    if (peer && peer.readyState !== SimWebSocket.CLOSED) {
      peer.readyState = SimWebSocket.CLOSED
      peer.closeCode = 1006
      peer.closeReason = reason
      peer.emit('error', new Error(reason))
      peer.emit('close', { code: 1006, reason })
    }
  }

  serializeAttachment(value: unknown): void {
    this.attachment = value === undefined ? null : JSON.parse(JSON.stringify(value))
  }

  deserializeAttachment(): unknown {
    return this.attachment === null ? null : JSON.parse(JSON.stringify(this.attachment))
  }
}

export function createSimWebSocketPair(): [SimWebSocket, SimWebSocket] {
  const client = new SimWebSocket()
  const server = new SimWebSocket()
  client.peer = server
  server.peer = client
  return [client, server]
}

export class SimDurableObjectState {
  readonly id: { name?: string; toString(): string }
  readonly sqlStorage: SimSqlStorage
  readonly kv = new Map<string, unknown>()
  alarmAt: number | null = null
  waitUntilPromises: Promise<unknown>[] = []
  cancelWaitUntil = false
  private savepointSeq = 0
  private acceptedSockets = new Map<SimWebSocket, string[]>()
  readonly storage: {
    sql: SimSqlStorage
    transactionSync<T>(fn: () => T): T
    get<T = unknown>(key: string): Promise<T | undefined>
    put(key: string, value: unknown): Promise<void>
    delete(key: string | string[]): Promise<boolean | number>
    deleteAll(): Promise<void>
    getAlarm(): Promise<number | null>
    setAlarm(at: number | Date): Promise<void>
    deleteAlarm(): Promise<void>
  }

  constructor(name: string) {
    this.id = { name, toString: () => 'do:' + name }
    const sqlStorage = new SimSqlStorage()
    const kv = this.kv
    this.sqlStorage = sqlStorage
    this.storage = {
      sql: sqlStorage,
      transactionSync: <T>(fn: () => T): T => {
        const sp = 'sp_' + ++this.savepointSeq
        sqlStorage.db.exec('SAVEPOINT ' + sp)
        try {
          const result = fn()
          sqlStorage.db.exec('RELEASE SAVEPOINT ' + sp)
          return result
        } catch (error) {
          try {
            sqlStorage.db.exec('ROLLBACK TO SAVEPOINT ' + sp)
            sqlStorage.db.exec('RELEASE SAVEPOINT ' + sp)
          } catch {}
          throw error
        }
      },
      async get<T = unknown>(key: string): Promise<T | undefined> {
        return kv.get(key) as T | undefined
      },
      async put(key: string, value: unknown): Promise<void> {
        kv.set(key, value)
      },
      async delete(key: string | string[]): Promise<boolean | number> {
        if (Array.isArray(key)) {
          let n = 0
          for (const k of key) if (kv.delete(k)) n++
          return n
        }
        return kv.delete(key)
      },
      deleteAll: async (): Promise<void> => {
        kv.clear()
        this.alarmAt = null
        const tables = sqlStorage.db
          .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
          )
          .all() as { name: string }[]
        for (const t of tables) sqlStorage.db.exec('DROP TABLE IF EXISTS "' + t.name + '"')
      },
      getAlarm: async (): Promise<number | null> => {
        return this.alarmAt
      },
      setAlarm: async (at: number | Date): Promise<void> => {
        this.alarmAt = at instanceof Date ? at.getTime() : at
      },
      deleteAlarm: async (): Promise<void> => {
        this.alarmAt = null
      },
    }
  }

  setWebSocketAutoResponse(_pair: unknown): void {}

  blockConcurrencyWhile<T>(fn: () => Promise<T>): Promise<T> {
    return fn()
  }

  acceptWebSocket(socket: SimWebSocket, tags: string[] = []): void {
    this.acceptedSockets.set(socket, [...tags])
  }

  getWebSockets(tag?: string): SimWebSocket[] {
    const out: SimWebSocket[] = []
    for (const [ws, tags] of this.acceptedSockets) {
      if (ws.readyState === SimWebSocket.CLOSED) continue
      if (tag === undefined || tags.includes(tag)) out.push(ws)
    }
    return out
  }

  getTags(socket: SimWebSocket): string[] {
    return this.acceptedSockets.get(socket) ?? []
  }

  waitUntil(promise: Promise<unknown>): void {
    if (this.cancelWaitUntil) {
      void promise.catch(() => undefined)
      return
    }
    this.waitUntilPromises.push(promise.catch(() => undefined))
  }

  async flushWaitUntil(): Promise<void> {
    while (this.waitUntilPromises.length > 0) {
      const batch = this.waitUntilPromises.splice(0)
      await Promise.allSettled(batch)
    }
  }

  close(): void {
    this.sqlStorage.db.close()
  }
}

export type SimExecutionContext = {
  promises: Promise<unknown>[]
  cancelled: boolean
  waitUntil(promise: Promise<unknown>): void
  passThroughOnException(): void
  flush(): Promise<void>
}

export function createExecutionContext(cancelled = false): SimExecutionContext {
  const ctx: SimExecutionContext = {
    promises: [],
    cancelled,
    waitUntil(promise: Promise<unknown>): void {
      if (ctx.cancelled) {
        void promise.catch(() => undefined)
        return
      }
      ctx.promises.push(promise.catch(() => undefined))
    },
    passThroughOnException(): void {},
    async flush(): Promise<void> {
      while (ctx.promises.length > 0) {
        const batch = ctx.promises.splice(0)
        await Promise.allSettled(batch)
      }
    },
  }
  return ctx
}

export type SimRuntimeInstance = {
  id: number
  disposed: boolean
  disposeCount: number
  activeDrives: number
  activeReads: number
  memoryBytes: number
  reusable: boolean
  readOnly: boolean
  sessionId: string
  scope: string
  attachedHands: Map<string, string>
  configHandsCount: number
  lastConfig?: Record<string, unknown> | undefined
}

export type SimRuntimeFaults = {
  baseMemoryBytes: number
  memoryGrowthPerTurn: number
  failNextOpen: boolean
  failNextDriveRetry: boolean
  flipReusableFalseAfterDrive: boolean
  driveYieldMs: number
  onDriveStep?:
    | ((info: {
        id: number
        requestId: string
        scope: string
        step: number
        signal: AbortSignal | undefined
        options: Contracts.RuntimeOptions
      }) => Promise<void>)
    | undefined
  onBeforeTurnComplete?:
    | ((info: { id: number; requestId: string; scope: string }) => Promise<void>)
    | undefined
  onDispose?: ((info: { id: number; sessionId: string }) => Promise<void>) | undefined
  onPage?:
    | ((info: {
        after: number
        id: number
        limit: number
        options: string | Contracts.LogPageOptions | undefined
        scope: string
      }) => void)
    | undefined
}

export class SimRuntimeRegistry {
  nextId = 1
  instances = new Map<number, SimRuntimeInstance>()
  totalCreated = 0
  readOnlyOpens = 0
  doubleDisposes = 0
  useAfterDisposes = 0
  concurrentDrives = 0
  disposedWhileInUse = 0
  doWasmInstantiations = 0
  doModelFetches = 0
  faults: SimRuntimeFaults = {
    baseMemoryBytes: 8 * 1024 * 1024,
    memoryGrowthPerTurn: 0,
    failNextOpen: false,
    failNextDriveRetry: false,
    flipReusableFalseAfterDrive: false,
    driveYieldMs: 0,
  }

  reset(): void {
    this.nextId = 1
    this.instances.clear()
    this.totalCreated = 0
    this.readOnlyOpens = 0
    this.doubleDisposes = 0
    this.useAfterDisposes = 0
    this.concurrentDrives = 0
    this.disposedWhileInUse = 0
    this.doWasmInstantiations = 0
    this.doModelFetches = 0
    this.faults = {
      baseMemoryBytes: 8 * 1024 * 1024,
      memoryGrowthPerTurn: 0,
      failNextOpen: false,
      failNextDriveRetry: false,
      flipReusableFalseAfterDrive: false,
      driveYieldMs: 0,
    }
  }

  get liveCount(): number {
    let n = 0
    for (const inst of this.instances.values()) if (!inst.disposed) n++
    return n
  }
}

export const runtimeRegistry = new SimRuntimeRegistry()

export type SimContainerHandler = (request: Request, name: string) => Promise<Response>

export class SimContainerRegistry {
  handlers = new Map<string, SimContainerHandler>()

  reset(): void {
    this.handlers.clear()
  }
}

export const containerRegistry = new SimContainerRegistry()
