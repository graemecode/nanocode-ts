import * as Assert from 'node:assert/strict'
import { test } from 'node:test'
import * as LocalSql from '../src/vercel/internal/LocalSql.ts'

const span = 4294967296

const store = (columns: string) => {
  const sql = LocalSql.create([])
  sql.run(
    [
      [
        'CREATE TABLE mws_root (session INTEGER PRIMARY KEY, slot INTEGER NOT NULL, root INTEGER NOT NULL, id TEXT NOT NULL)',
      ],
      [`CREATE TABLE mws_gate (id INTEGER PRIMARY KEY, body BLOB NOT NULL, chunks BLOB${columns})`],
    ],
    'schema',
  )
  return sql
}

const ids = (sql: LocalSql.LocalSql) =>
  sql
    .run([['SELECT id - ? FROM mws_gate ORDER BY id', String(span)]], 'read')[0]!
    .map((row) => Number(row[0]))

test('pruning retired gates reads the root the newest gate carries', () => {
  const sql = store(', root INTEGER')
  const statements: [string, ...string[]][] = [["INSERT INTO mws_root VALUES (7, 1, 2, 's')"]]
  for (let seq = 1; seq <= 6; seq++)
    statements.push([
      "INSERT INTO mws_gate (id, body, root) VALUES (CAST(?1 AS INTEGER), x'00', CAST(?2 AS INTEGER))",
      String(span + seq),
      String(seq < 5 ? 2 : 5),
    ])
  sql.run(statements)
  sql.pruneRetiredGates()
  Assert.deepEqual(ids(sql), [5, 6])
  sql.close()
})

test('pruning retired gates falls back to mws_root.root without the gate root column', () => {
  const sql = store('')
  const statements: [string, ...string[]][] = [["INSERT INTO mws_root VALUES (7, 1, 4, 's')"]]
  for (let seq = 1; seq <= 6; seq++)
    statements.push([
      "INSERT INTO mws_gate (id, body) VALUES (CAST(?1 AS INTEGER), x'00')",
      String(span + seq),
    ])
  sql.run(statements)
  sql.pruneRetiredGates()
  Assert.deepEqual(ids(sql), [4, 5, 6])
  sql.close()
})
