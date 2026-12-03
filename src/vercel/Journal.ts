import * as crypto from 'node:crypto'
import * as zlib from 'node:zlib'
import { type DriveContext, Fatal, Restart, type SessionState } from 'durable-harness'
import type * as Contracts from '../Contracts.ts'
import * as LocalSql from './internal/LocalSql.ts'

export const sqlStep = 'nanocode.sql'

export const heldStep = 'nanocode.sql.held'

export const holdStep = 'nanocode.hold'

export type Transaction = {
  kind: Contracts.SqlKind
  access?: Contracts.SqlAccess | undefined
  operation: string
  statements: Contracts.Statement[]
}

type Batch = ({ transactions: Transaction[] } | { packed: Uint8Array } | { base91: string }) & {
  base?: Base
}

export type Base = { gates: { retained_turns: number } }

type Packed = { transactions: Transaction[]; sizes: number[] }

const brotliQuality = 3

const base91 = Array.from({ length: 94 }, (_, n) => String.fromCharCode(33 + n))
  .filter((char) => char !== '"' && char !== '<' && char !== '\\')
  .join('')

const base91Values = new Int16Array(128).fill(-1)
for (let n = 0; n < base91.length; n++) base91Values[base91.charCodeAt(n)] = n

type Committed = { writer: string } | string

type Entry = {
  transaction?: Transaction
  settle?: true
  bytes: number
  resolve(): void
  reject(error: unknown): void
}

const batchBytes = 24 * 1024 * 1024

export type Opened = {
  replayed: { batches: number; transactions: number }
  replica: Replica
}

export type Replica = {
  batches: number
  digests: string[]
  retained?: Retained | undefined
  runId: string
  sql: LocalSql.LocalSql
}

export type Retained = {
  readonly bytes: number
  dispose(): void
}

export type Replicas = {
  keep(replica: Replica): void
  take(runId: string): Replica | undefined
}

export type Stats = {
  replayed_batches: number
  replayed_transactions: number
  batches: number
  transactions: number
  reads: number
  batch_wait_ms: number
}

export type Hold = {
  arm(): Promise<void>
  begin(): Promise<void>
  end(): Promise<void>
}

export type Journal = Contracts.SqlHost & {
  readonly batches: number
  close(options?: { retain?: Retained | undefined }): void
  cover(): Promise<void>
  durable(): Promise<void>
  hold(): Hold
  readonly idle: boolean
  place(ids: readonly string[]): void
  rebase(options: { base: Base; drop: readonly string[] }): Promise<void>
  readonly retained: Retained | undefined
  settle(): Promise<void>
  readonly stats: Stats
}

export class BaseMismatchError extends Error {
  override name = 'Journal.BaseMismatchError'
}

export function batchKey(n: number): string {
  return `sql:${n}`
}

function weight(transaction: Transaction | undefined): number {
  let bytes = 0
  for (const statement of transaction?.statements ?? [])
    for (const value of statement)
      bytes +=
        value instanceof ArrayBuffer
          ? value.byteLength
          : ArrayBuffer.isView(value)
            ? value.byteLength
            : typeof value === 'string'
              ? value.length
              : 8
  return bytes
}

function pack(transactions: Transaction[]): Uint8Array {
  const blobs: Uint8Array[] = []
  const encoded = transactions.map((transaction) => ({
    ...transaction,
    statements: transaction.statements.map((statement) =>
      statement.map((value) => {
        if (value instanceof ArrayBuffer) return { $b: blobs.push(new Uint8Array(value)) - 1 }
        if (typeof value === 'number' && (!Number.isFinite(value) || Object.is(value, -0)))
          return { $n: String(value) }
        return value
      }),
    ),
  }))
  const header = Buffer.from(
    JSON.stringify({ transactions: encoded, sizes: blobs.map((blob) => blob.length) }),
  )
  const length = Buffer.alloc(4)
  length.writeUInt32LE(header.length)
  const raw = Buffer.concat([length, header, ...blobs])
  return new Uint8Array(
    zlib.brotliCompressSync(raw, {
      params: {
        [zlib.constants.BROTLI_PARAM_QUALITY]: brotliQuality,
        [zlib.constants.BROTLI_PARAM_SIZE_HINT]: raw.length,
      },
    }),
  )
}

function unpack(packed: Uint8Array): Transaction[] {
  const raw = zlib.brotliDecompressSync(packed)
  const length = raw.readUInt32LE(0)
  const header = JSON.parse(raw.subarray(4, 4 + length).toString('utf8')) as Packed
  const blobs: ArrayBuffer[] = []
  let offset = 4 + length
  for (const size of header.sizes) {
    blobs.push(
      raw.buffer.slice(raw.byteOffset + offset, raw.byteOffset + offset + size) as ArrayBuffer,
    )
    offset += size
  }
  return header.transactions.map((transaction) => ({
    ...transaction,
    statements: transaction.statements.map(
      (statement) =>
        statement.map((value) => {
          if (value && typeof value === 'object' && '$b' in value)
            return blobs[(value as { $b: number }).$b]!
          if (value && typeof value === 'object' && '$n' in value)
            return Number((value as { $n: string }).$n)
          return value
        }) as Contracts.Statement,
    ),
  }))
}

function encode91(data: Uint8Array): string {
  const out = Buffer.allocUnsafe(Math.ceil((data.length * 16) / 13) + 2)
  let bits = 0
  let count = 0
  let length = 0
  for (const byte of data) {
    bits |= byte << count
    count += 8
    if (count <= 13) continue
    let value = bits & 8191
    if (value > 88) {
      bits >>= 13
      count -= 13
    } else {
      value = bits & 16383
      bits >>= 14
      count -= 14
    }
    out[length++] = base91.charCodeAt(value % 91)
    out[length++] = base91.charCodeAt((value / 91) | 0)
  }
  if (count) {
    out[length++] = base91.charCodeAt(bits % 91)
    if (count > 7 || bits > 90) out[length++] = base91.charCodeAt((bits / 91) | 0)
  }
  return out.toString('latin1', 0, length)
}

function decode91(text: string): Uint8Array {
  const out = new Uint8Array(Math.ceil((text.length * 14) / 16))
  let bits = 0
  let count = 0
  let length = 0
  let value = -1
  for (let n = 0; n < text.length; n++) {
    const code = text.charCodeAt(n)
    const digit = code < 128 ? base91Values[code]! : -1
    if (digit < 0) throw new Fatal(`nanocode: a SQL batch holds a character outside base91 at ${n}`)
    if (value < 0) {
      value = digit
      continue
    }
    value += digit * 91
    bits |= value << count
    count += (value & 8191) > 88 ? 13 : 14
    do {
      out[length++] = bits & 255
      bits >>= 8
      count -= 8
    } while (count > 7)
    value = -1
  }
  if (value >= 0) out[length++] = (bits | (value << count)) & 255
  return out.subarray(0, length)
}

function packedOf(input: Batch): Uint8Array | undefined {
  if ('base91' in input) return decode91(input.base91)
  if ('packed' in input) return input.packed
  return undefined
}

function digest(packed: Uint8Array): string {
  return crypto.createHash('sha256').update(packed).digest('hex')
}

function release(replica: Replica): void {
  replica.sql.close()
  replica.retained?.dispose()
  replica.retained = undefined
}

function inputs(state: SessionState): Batch[] {
  const batches: Batch[] = []
  for (
    let record = state.effects.get(batchKey(0));
    record?.status === 'completed' || record?.name === heldStep;
    record = state.effects.get(batchKey(batches.length))
  )
    batches.push(record.input as Batch)
  return batches
}

export function count(state: SessionState): number {
  return inputs(state).length
}

export function base(state: SessionState): Base | undefined {
  return newest(inputs(state)).base
}

function newest(batches: Batch[]): { at: number; base?: Base | undefined } {
  for (let n = batches.length - 1; n >= 0; n--) {
    const found = batches[n]!.base
    if (found) return { at: n, base: found }
  }
  return { at: 0 }
}

export function committed(state: SessionState): Transaction[][] {
  return inputs(state).map((input) => {
    const packed = packedOf(input)
    return packed ? unpack(packed) : (input as { transactions: Transaction[] }).transactions
  })
}

export function open(state: SessionState, replicas?: Replicas): Opened {
  const batches = inputs(state)
  const start = newest(batches).at
  const kept = replicas?.take(state.runId)
  const reused = (() => {
    if (!kept) return undefined
    if (start > 0 && kept.batches <= start) {
      release(kept)
      return undefined
    }
    if (kept.batches > batches.length) {
      replicas?.keep(kept)
      return undefined
    }
    const last = kept.batches - 1
    const packed = last < 0 ? undefined : packedOf(batches[last]!)
    if (last < 0 || (packed !== undefined && digest(packed) === kept.digests[last])) return kept
    release(kept)
    return undefined
  })()
  if (reused?.retained && reused.batches < batches.length) {
    reused.retained.dispose()
    reused.retained = undefined
  }
  const replica = reused ?? {
    batches: start,
    digests: Array.from({ length: start }, () => ''),
    runId: state.runId,
    sql: LocalSql.create([]),
  }
  const from = replica.batches
  let transactions = 0

  try {
    for (let n = from; n < batches.length; n++) {
      const input = batches[n]!
      const packed = packedOf(input)
      const replayed = packed
        ? unpack(packed)
        : (input as { transactions: Transaction[] }).transactions
      replica.sql.replay(replayed, n)
      transactions += replayed.length
      if (replicas && packed && replica.digests.length === n) replica.digests.push(digest(packed))
      replica.batches = n + 1
    }
  } catch (error) {
    release(replica)
    throw error
  }

  return { replayed: { batches: batches.length - from, transactions }, replica }
}

export function read(state: SessionState, replicas?: Replicas): read.ReturnType {
  const { replica } = open(state, replicas)
  const version = replica.sql.version()

  return {
    close() {
      if (replicas && replica.sql.version() === version) replicas.keep(replica)
      else release(replica)
    },
    retained: replica.retained,
    sql: replica.sql,
  }
}

export declare namespace read {
  type ReturnType = {
    close(): void
    retained: Replica['retained']
    sql: LocalSql.LocalSql
  }
}

export function replicas(options: replicas.Options): Replicas {
  const kept = new Map<string, { bytes: number; replica: Replica }>()
  let total = 0

  const take = (runId: string) => {
    const found = kept.get(runId)
    if (!found) return undefined
    kept.delete(runId)
    total -= found.bytes
    return found.replica
  }

  const drop = (runId: string) => {
    const found = take(runId)
    if (found) release(found)
  }

  return {
    keep(replica) {
      const bytes = replica.sql.bytes() + (replica.retained?.bytes ?? 0)
      const longer = kept.get(replica.runId)
      if (
        replica.digests.length !== replica.batches ||
        bytes > options.bytes ||
        (longer && longer.replica.batches >= replica.batches)
      ) {
        release(replica)
        return
      }

      drop(replica.runId)
      kept.set(replica.runId, { bytes, replica })
      total += bytes
      for (const runId of kept.keys()) {
        if (total <= options.bytes) break
        drop(runId)
      }
    },
    take,
  }
}

export declare namespace replicas {
  type Options = {
    bytes: number
  }
}

export function create(ctx: DriveContext, options: create.Options = {}): Journal {
  let deferred = options.deferred === true
  const { replayed, replica } = open(ctx.state(), options.replicas)
  const sql = replica.sql
  const retained = replica.retained
  replica.retained = undefined
  const writer = crypto.randomBytes(16).toString('base64url')
  const stats: Stats = {
    replayed_batches: replayed.batches,
    replayed_transactions: replayed.transactions,
    batches: 0,
    transactions: 0,
    reads: 0,
    batch_wait_ms: 0,
  }

  let closed = false
  let failure: { error: unknown } | undefined
  let flushing = false
  const placements: { after: number; ids: readonly string[] }[] = []
  const queue: Entry[] = []
  let committedTransactions = 0
  let enqueuedTransactions = 0
  let armed: Holding | undefined
  let current: Holding | undefined

  type Holding = {
    effect?: Promise<unknown>
    opened?: Promise<void>
    released: Promise<void>
  }

  const holding = (holder: Holding, run: (opened: () => void) => Promise<unknown>) => {
    holder.opened = new Promise<void>((resolve, reject) => {
      holder.effect = run(resolve)
      holder.effect.then(() => resolve(), reject)
    })
    return holder.opened
  }

  const plain = (holder: Holding) =>
    holder.opened ??
    holding(holder, (opened) =>
      ctx.effect(
        `${holdStep}:${crypto.randomUUID()}`,
        { name: holdStep, replay: 'safe', input: {} },
        (io) => {
          opened()
          return new Promise<void>((done) => {
            void holder.released.then(done)
            io.signal.addEventListener('abort', () => done(), { once: true })
          })
        },
      ),
    )

  const enqueue = (transaction: Transaction | undefined, settle = false): Promise<void> => {
    if (failure) return Promise.reject(failure.error)
    if (!transaction && !settle && !flushing && queue.length === 0) return Promise.resolve()

    return new Promise((resolve, reject) => {
      const bytes = weight(transaction)
      if (transaction) enqueuedTransactions++
      queue.push({
        transaction,
        ...(settle ? { settle } : {}),
        bytes,
        resolve,
        reject,
      })
      void flush()
    })
  }

  const commit = async (
    transactions: Transaction[],
    placed: string[],
    base?: Base,
  ): Promise<void> => {
    const n = replica.batches
    const started = performance.now()
    const packed = pack(transactions)
    const input = { base91: encode91(packed), ...(base ? { base } : {}) } satisfies Batch
    const holder = armed && !armed.opened ? armed : undefined
    const output = holder
      ? await new Promise<unknown>((resolve, reject) => {
          void holding(holder, (opened) =>
            ctx.effect(
              batchKey(n),
              { name: heldStep, replay: 'safe', ...(placed.length ? { placed } : {}), input },
              (io): Promise<Committed> => {
                opened()
                resolve(writer)
                return new Promise((done) => {
                  void holder.released.then(() => done(writer))
                  io.signal.addEventListener('abort', () => done(writer), { once: true })
                })
              },
            ),
          ).catch(reject)
          void holder.effect!.then(resolve, reject)
        })
      : await ctx.effect(
          batchKey(n),
          { name: sqlStep, replay: 'safe', ...(placed.length ? { placed } : {}), input },
          async (): Promise<Committed> => writer,
        )
    stats.batch_wait_ms += performance.now() - started

    if (output !== writer) throw new Restart(`SQL batch ${n} was committed by another drive`)

    if (options.replicas && replica.digests.length === n) replica.digests.push(digest(packed))
    replica.batches = n + 1
    committedTransactions += transactions.length
    stats.batches++
  }

  const flush = async (): Promise<void> => {
    if (flushing) return
    flushing = true
    try {
      while (queue.length) {
        await new Promise((resolve) => setImmediate(resolve))
        if (closed) {
          const error = new Error('the SQL journal closed with writes that were not committed')
          for (const entry of queue.splice(0)) entry.reject(error)
          return
        }

        let taken = 0
        let bytes = 0
        while (taken < queue.length && (taken === 0 || bytes + queue[taken]!.bytes <= batchBytes))
          bytes += queue[taken++]!.bytes
        const taking = queue.splice(0, taken)
        const transactions = taking.flatMap((entry) =>
          entry.transaction ? [entry.transaction] : [],
        )
        const settles = taking.some((entry) => entry.settle)
        const reach = options.places
          ? transactions.reduce(
              (at, transaction, n) =>
                options.places!(transaction) ? committedTransactions + n : at,
              -1,
            )
          : committedTransactions + transactions.length
        const waiting =
          settles && queue.length === 0
            ? -1
            : placements.findIndex((placement) => placement.after > reach)
        const ready = waiting === -1 ? placements.length : waiting
        const settled = settles && queue.length === 0 && ready === placements.length
        const placed =
          transactions.length || settled
            ? placements.splice(0, ready).flatMap((placement) => placement.ids)
            : []
        const entries = settles && !settled ? taking.filter((entry) => !entry.settle) : taking
        if (settles && !settled) queue.unshift(...taking.filter((entry) => entry.settle))

        try {
          if (transactions.length || placed.length) await commit(transactions, placed)
        } catch (error) {
          failure = { error }
          for (const entry of [...entries, ...queue.splice(0)]) entry.reject(error)
          ctx.halt?.(error)
          return
        }

        for (const entry of entries) entry.resolve()
      }
    } finally {
      flushing = false
    }
  }

  return {
    get batches() {
      return replica.batches
    },
    close(closing = {}) {
      if (closed) return
      closed = true
      if (options.replicas && !deferred && !failure && !flushing && queue.length === 0) {
        replica.retained = closing.retain
        options.replicas.keep(replica)
        return
      }
      closing.retain?.dispose()
      sql.close()
    },
    cover() {
      const holder = current
      if (!holder) return Promise.resolve()
      if (holder.opened || armed !== holder) return plain(holder)
      setImmediate(() => {
        if (armed === holder && !holder.opened && !flushing && queue.length === 0)
          void plain(holder).catch(() => undefined)
      })
      return Promise.resolve()
    },
    durable: () => enqueue(undefined),
    hold() {
      let release = () => {}
      const holder: Holding = {
        released: new Promise<void>((resolve) => {
          release = resolve
        }),
      }

      return {
        arm() {
          current = holder
          if (!options.fold) return plain(holder)
          armed = holder
          return Promise.resolve()
        },
        begin() {
          current = holder
          return plain(holder)
        },
        async end() {
          if (armed === holder) armed = undefined
          if (current === holder) current = undefined
          release()
          await holder.effect?.catch((error: unknown) => ctx.halt?.(error))
        },
      }
    },
    get idle() {
      return !flushing && queue.length === 0 && placements.length === 0
    },
    place(ids) {
      placements.push({ after: enqueuedTransactions, ids })
    },
    async rebase(rebasing) {
      if (!deferred) throw new Error('the SQL journal rebases only a deferred replica')
      if (failure) throw failure.error
      sql.run(
        rebasing.drop.map((name) => [`DROP TABLE IF EXISTS "${name.replaceAll('"', '""')}"`]),
        'schema',
      )
      const transactions = sql.snapshot()
      const version = sql.version()
      const check = LocalSql.create([transactions])
      try {
        if (check.digest() !== sql.digest())
          throw new BaseMismatchError(
            'the SQL journal base batch does not read back as the replica',
          )
      } finally {
        check.close()
      }
      try {
        await commit(transactions, [], rebasing.base)
        if (sql.version() !== version)
          throw new Fatal('nanocode: the replica changed while its base batch was committed')
      } catch (error) {
        failure = { error }
        ctx.halt?.(error)
        throw error
      }
      deferred = false
    },
    retained,
    settle: () => enqueue(undefined, true),
    stats,
    transaction(kind, operation, statements, access = 'write') {
      if (failure) return Promise.reject(failure.error)
      if (closed) return Promise.reject(new Error('the SQL journal is closed'))

      let rows: Contracts.SqlValue[][][]
      let wrote: boolean
      try {
        const before = sql.version()
        rows = sql.run(statements, access)
        wrote = sql.version() !== before
      } catch (error) {
        if (access === 'read' && !flushing && queue.length === 0) throw error
        return Promise.reject(error)
      }

      if (wrote && access === 'read') {
        const error = new Fatal(
          `nanocode: the ${kind} ${operation} transaction is marked read but changed the database`,
        )
        failure = { error }
        ctx.halt?.(error)
        return Promise.reject(error)
      }

      if (wrote) stats.transactions++
      else stats.reads++
      if (deferred) return wrote ? Promise.resolve(rows) : rows
      if (!wrote && !flushing && queue.length === 0) return rows

      const durable = enqueue(
        wrote
          ? { kind, ...(access === 'write' ? {} : { access }), operation, statements }
          : undefined,
      )
      return durable.then(() => rows)
    },
  }
}

export declare namespace create {
  type Options = {
    deferred?: boolean | undefined
    fold?: boolean | undefined
    places?: ((transaction: Transaction) => boolean) | undefined
    replicas?: Replicas | undefined
  }
}
