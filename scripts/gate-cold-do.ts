import { spawnSync } from 'node:child_process'
import { mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { parseArgs } from 'node:util'

const { values } = parseArgs({
  options: {
    before: { type: 'string' },
    'before-name': { type: 'string', default: 'before' },
    after: { type: 'string' },
    'after-name': { type: 'string', default: 'after' },
    bench: { type: 'string' },
    output: { type: 'string' },
    reps: { type: 'string', default: '5' },
  },
})
if (!values.before || !values.after || !values.bench || !values.output)
  throw new Error(
    'usage: node scripts/gate-cold-do.ts --before DIST --after DIST --bench DURABILITY_BENCH/ts-driver --output DIR',
  )
const RATIO = 1.15
const MS = 0.3
const TIMEOUT_MS = 120000
const ts = values.bench
const out = values.output
const reps = Number(values.reps)
const builds = [
  { name: values['before-name'], dist: values.before },
  { name: values['after-name'], dist: values.after },
]
mkdirSync(out, { recursive: true })
const bundles = new Map<string, string>()
for (const { name, dist } of builds) {
  const dir = join(out, 'bundle-' + name)
  const b = spawnSync('node', [join(ts, 'do/bundle.mjs'), dist, dir, name], { encoding: 'utf8' })
  if (b.status !== 0) throw new Error('bundle ' + name + ': ' + b.stderr)
  bundles.set(name, dir)
}
type Row = { name: string; arm: string; turns: number; rep: number; outcome: string; p50?: number }
const rows: Row[] = []
for (let rep = 0; rep < reps; rep++)
  for (const arm of ['ts-do-mem', 'ts-do-gatelog'])
    for (const turns of [1, 100])
      for (const { name } of rep % 2 ? [...builds].reverse() : builds) {
        const work = join(out, 'work')
        rmSync(work, { recursive: true, force: true })
        const r = spawnSync(
          'node',
          [
            join(ts, 'do/run.mjs'),
            '--arm',
            arm,
            '--mode',
            'run',
            '--turns',
            String(turns),
            '--work',
            work,
          ],
          {
            cwd: ts,
            encoding: 'utf8',
            env: { ...process.env, TS_DO_BUNDLE: bundles.get(name) },
            timeout: TIMEOUT_MS,
            killSignal: 'SIGKILL',
          },
        )
        const row: Row = { name, arm, turns, rep, outcome: 'completed' }
        rows.push(row)
        if (r.error || r.signal) {
          spawnSync('pkill', ['-KILL', '-f', join(work, 'bundle')])
          row.outcome = 'hang'
        } else {
          let j
          try {
            j = JSON.parse(r.stdout.trim().split('\n').pop() ?? '')
          } catch {}
          if (r.status !== 0 || j === undefined) row.outcome = 'error'
          else if (j.hang_retried) row.outcome = 'hang_retried'
          else if (j.dnf) row.outcome = 'dnf'
          else row.p50 = j.turn_ms_p50
        }
        if (row.outcome !== 'completed')
          writeFileSync(
            join(out, [name, arm, turns, rep, row.outcome].join('-') + '.err'),
            String(r.stderr ?? ''),
          )
      }
writeFileSync(join(out, 'rows.json'), JSON.stringify(rows))
const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)]
const fails: string[] = []
console.log('arm | metric | ' + builds[0].name + ' | ' + builds[1].name + ' | ratio')
for (const arm of ['ts-do-mem', 'ts-do-gatelog'])
  for (const turns of [1, 100]) {
    const p50 = (name: string) =>
      median(
        rows
          .filter(
            (r) =>
              r.name === name && r.arm === arm && r.turns === turns && r.outcome === 'completed',
          )
          .map((r) => r.p50 as number),
      )
    const p = p50(builds[0].name)
    const n = p50(builds[1].name)
    const metric = turns === 1 ? 'cold first turn ms' : 'N=100 turn p50 ms'
    if (p === undefined || n === undefined) {
      fails.push(arm + ' ' + metric + ' has no completed row')
      continue
    }
    console.log(
      arm +
        ' | ' +
        metric +
        ' | ' +
        p.toFixed(2) +
        ' | ' +
        n.toFixed(2) +
        ' | ' +
        (n / p).toFixed(2) +
        'x',
    )
    if (n / p > RATIO && n - p > MS)
      fails.push(arm + ' ' + metric + ' ' + p.toFixed(2) + ' -> ' + n.toFixed(2))
  }
for (const { name } of builds) {
  const mine = rows.filter((r) => r.name === name)
  const passed = mine.filter((r) => r.outcome === 'completed').length
  const classes = new Map<string, number>()
  for (const r of mine)
    if (r.outcome !== 'completed') classes.set(r.outcome, (classes.get(r.outcome) ?? 0) + 1)
  const failed = [...classes].map(([k, v]) => k + ' ' + v).join(', ')
  console.log(name + ' passed ' + passed + '/' + mine.length + (failed ? ' (' + failed + ')' : ''))
  if (passed !== mine.length)
    fails.push(name + ' failed ' + (mine.length - passed) + '/' + mine.length + ' (' + failed + ')')
}
console.log(fails.length ? 'COLD_FAIL ' + fails.join('; ') : 'COLD_OK')
process.exitCode = fails.length ? 1 : 0
