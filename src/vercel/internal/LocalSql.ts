import * as crypto from 'node:crypto'
import * as sqlite from 'node:sqlite'
import { Fatal } from 'durable-harness'
import type * as Contracts from '../../Contracts.ts'
import type * as Journal from '../Journal.ts'

export type LocalSql = {
  bytes(): number
  close(): void
  digest(): string
  pruneRetiredGates(): Contracts.Statement[]
  replay(transactions: Journal.Transaction[], n: number): void
  replayBatches(batches: readonly { n: number; transactions: Journal.Transaction[] }[]): void
  run(statements: Contracts.Statement[], access?: Contracts.SqlAccess): Contracts.SqlValue[][][]
  snapshot(): Journal.Transaction[]
  version(): string
}

type Table = { columns: string[]; name: string; rowid: boolean; sql: string }

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`

const pruneGateSql =
  'DELETE FROM mws_gate WHERE id >= CAST(?1 AS INTEGER) AND id < CAST(?2 AS INTEGER)'

const pruneSpillSql =
  'DELETE FROM mws_spill WHERE gate >= CAST(?1 AS INTEGER) AND gate < CAST(?2 AS INTEGER)'

export function create(batches: Journal.Transaction[][]): LocalSql {
  const db = new sqlite.DatabaseSync(':memory:')
  const statements = new Map<string, sqlite.StatementSync>()

  const prepare = (query: string) => {
    let statement = statements.get(query)
    if (!statement) {
      statement = db.prepare(query)
      statement.setReturnArrays(true)
      statements.set(query, statement)
    }
    return statement
  }

  const execute = (list: Contracts.Statement[], access: Contracts.SqlAccess) =>
    list.map((statement) => {
      const [query, ...values] = statement
      const prepared = access === 'schema' ? db.prepare(query) : prepare(query)
      if (access === 'schema') prepared.setReturnArrays(true)
      return prepared.all(
        ...values.map((value) => (value instanceof ArrayBuffer ? new Uint8Array(value) : value)),
      ) as unknown as Contracts.SqlValue[][]
    })

  const run = (list: Contracts.Statement[], access: Contracts.SqlAccess = 'write') => {
    if (access === 'read') return execute(list, access)
    db.exec('BEGIN IMMEDIATE')
    try {
      const rows = execute(list, access)
      db.exec('COMMIT')
      return rows
    } catch (error) {
      db.exec('ROLLBACK')
      throw error
    }
  }

  const replay = (transactions: Journal.Transaction[], n: number) => {
    for (const transaction of transactions) {
      try {
        run(transaction.statements, transaction.access)
      } catch (error) {
        throw new Fatal(
          `nanocode: SQL batch ${n} of the session's log does not replay: ${error instanceof Error ? error.message : String(error)}`,
        )
      }
    }
  }

  const replayBatches = (items: readonly { n: number; transactions: Journal.Transaction[] }[]) => {
    let open = false
    let current = 0
    const commit = () => {
      if (!open) return
      db.exec('COMMIT')
      open = false
    }
    try {
      for (const batch of items) {
        current = batch.n
        for (const transaction of batch.transactions) {
          const access = transaction.access ?? 'write'
          if (access === 'schema') {
            commit()
            run(transaction.statements, 'schema')
            continue
          }
          if (access === 'read') {
            execute(transaction.statements, 'read')
            continue
          }
          if (!open) {
            db.exec('BEGIN IMMEDIATE')
            open = true
          }
          execute(transaction.statements, access)
        }
      }
      commit()
    } catch (error) {
      if (open) {
        try {
          db.exec('ROLLBACK')
        } catch {}
      }
      throw new Fatal(
        `nanocode: SQL batch ${current} of the session's log does not replay: ${error instanceof Error ? error.message : String(error)}`,
      )
    }
  }

  const hasTable = (name: string) =>
    db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").all(name).length > 0

  const pruneRetiredGates = (): Contracts.Statement[] => {
    if (!hasTable('mws_root') || !hasTable('mws_gate')) return []
    // nanocode carries the compaction root on each gate row (0bab9e884) and stops moving
    // mws_root.root at compaction (b696bd9bd): read the newest gate's root, falling back to
    // mws_root.root for gates written before the column.
    const carried =
      db.prepare("SELECT 1 FROM pragma_table_info('mws_gate') WHERE name = 'root'").all().length > 0
    const roots = db
      .prepare(
        carried
          ? 'SELECT slot, root FROM (SELECT CAST(m.slot AS TEXT) AS slot, CAST(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * 4294967296 AND t.id < (m.slot + 1) * 4294967296 ORDER BY t.id DESC LIMIT 1), m.root) AS TEXT) AS root FROM mws_root m) WHERE CAST(root AS INTEGER) > 1'
          : 'SELECT CAST(slot AS TEXT) AS slot, CAST(root AS TEXT) AS root FROM mws_root WHERE root > 1',
      )
      .all() as { root: string; slot: string }[]
    const spill = hasTable('mws_spill')
    const pruned: Contracts.Statement[] = []
    for (const row of roots) {
      const base = BigInt(row.slot) * 4294967296n
      const lo = base.toString()
      const hi = (base + BigInt(row.root)).toString()
      if (spill) pruned.push([pruneSpillSql, lo, hi])
      pruned.push([pruneGateSql, lo, hi])
    }
    if (pruned.length > 0) run(pruned)
    return pruned
  }

  const tables = (): Table[] =>
    (
      db
        .prepare(
          "SELECT m.name AS name, m.sql AS sql, l.wr AS wr FROM sqlite_master AS m JOIN pragma_table_list AS l ON l.schema = 'main' AND l.name = m.name WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite%' ORDER BY m.rowid",
        )
        .all() as { name: string; sql: string; wr: number }[]
    ).map((table) => ({
      columns: (
        db.prepare(`SELECT name FROM pragma_table_info(?)`).all(table.name) as { name: string }[]
      ).map((column) => column.name),
      name: table.name,
      rowid: table.wr === 0,
      sql: table.sql,
    }))

  const rows = (table: Table) => {
    const columns = [...(table.rowid ? ['rowid'] : []), ...table.columns]
    const statement = db.prepare(
      `SELECT ${columns.map(quote).join(', ')} FROM ${quote(table.name)}${table.rowid ? ' ORDER BY rowid' : ''}`,
    )
    statement.setReturnArrays(true)
    statement.setReadBigInts(true)
    const values = (statement.all() as unknown as sqlite.SQLOutputValue[][]).map((row) =>
      row.map((value) =>
        typeof value === 'bigint' &&
        value >= BigInt(Number.MIN_SAFE_INTEGER) &&
        value <= BigInt(Number.MAX_SAFE_INTEGER)
          ? Number(value)
          : value,
      ),
    )
    return { columns, values }
  }

  batches.forEach(replay)

  return {
    bytes() {
      const [pages, size] = prepare(
        'SELECT page_count, page_size FROM pragma_page_count, pragma_page_size',
      ).get() as unknown as [number, number]
      return pages * size
    },
    close: () => db.close(),
    digest() {
      const hash = crypto.createHash('sha256')
      for (const table of tables().sort((a, b) =>
        a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
      )) {
        hash.update(`${table.name}\u0000${table.sql}\u0000`)
        for (const row of rows(table).values)
          for (const value of row) {
            if (value instanceof Uint8Array) hash.update(`b${value.byteLength}:`).update(value)
            else
              hash.update(
                `${value === null ? 'n' : typeof value}${String(value).length}:${String(value)}`,
              )
          }
      }
      const indexes = db
        .prepare(
          "SELECT sql FROM sqlite_master WHERE type <> 'table' AND sql IS NOT NULL ORDER BY name",
        )
        .all() as { sql: string }[]
      for (const index of indexes) hash.update(`${index.sql}\u0000`)
      return hash.digest('hex')
    },
    pruneRetiredGates,
    replay,
    replayBatches,
    run,
    snapshot() {
      const listed = tables()
      const inserts: Contracts.Statement[] = []
      for (const table of listed) {
        const { columns, values } = rows(table)
        const into = `INSERT INTO ${quote(table.name)} (${columns.map(quote).join(', ')}) VALUES`
        for (const row of values) {
          const bound: Contracts.SqlValue[] = []
          const places = row.map((value) => {
            if (typeof value === 'bigint') return String(value)
            bound.push(
              value instanceof Uint8Array
                ? (value.buffer.slice(
                    value.byteOffset,
                    value.byteOffset + value.byteLength,
                  ) as ArrayBuffer)
                : value,
            )
            return '?'
          })
          inserts.push([`${into} (${places.join(', ')})`, ...bound])
        }
      }
      const sequences = db
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'")
        .all().length
        ? (db.prepare('SELECT name, seq FROM sqlite_sequence').all() as {
            name: string
            seq: number
          }[])
        : []
      for (const sequence of sequences)
        inserts.push([
          'INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)',
          sequence.name,
          sequence.seq,
        ])
      const indexes = db
        .prepare(
          "SELECT sql FROM sqlite_master WHERE type <> 'table' AND sql IS NOT NULL ORDER BY rowid",
        )
        .all() as { sql: string }[]
      return [
        {
          access: 'schema',
          kind: 'log',
          operation: 'base.schema',
          statements: listed.map((table) => [table.sql]),
        },
        { kind: 'log', operation: 'base.rows', statements: inserts },
        {
          access: 'schema',
          kind: 'log',
          operation: 'base.indexes',
          statements: indexes.map((index) => [index.sql]),
        },
      ]
    },
    version() {
      const [changes, schema] = prepare(
        'SELECT total_changes(), schema_version FROM pragma_schema_version',
      ).get() as unknown as [number, number]
      return `${changes}:${schema}`
    },
  }
}
