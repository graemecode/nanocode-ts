import { spawn, execFileSync, type ChildProcess } from 'node:child_process'
import * as Fs from 'node:fs'
import * as Path from 'node:path'
import type { Readable } from 'node:stream'
import { fileURLToPath } from 'node:url'
import { rolldown } from 'rolldown'
import workerdModule from 'workerd'

const here = Path.dirname(fileURLToPath(import.meta.url))
const workerd: string =
  typeof workerdModule === 'string'
    ? workerdModule
    : (workerdModule as unknown as { default: string }).default
const token = 'bench-token'
const session = 'bench'
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

const flags = new Map<string, string>()
for (let i = 2; i < process.argv.length; i += 2)
  flags.set(process.argv[i]!.replace(/^--/, ''), process.argv[i + 1]!)
const N = Number(flags.get('n') ?? '10')
const root = Path.resolve(flags.get('root') ?? Path.join(here, '..', '..'))
const payload = flags.get('payload')
  ? Fs.readFileSync(flags.get('payload')!, 'utf8')
  : 'payload '.padEnd(1023, 'p') + '\n'
const storageKind = flags.get('storage') ?? 'disk'
const out = Path.resolve(
  flags.get('out') ?? Path.join(here, '..', '..', 'output', 'bench', 'durable', 'run'),
)
const resume = flags.get('resume') !== '0'
const kills = Number(flags.get('kills') ?? '0')
const delay = Number(flags.get('delay') ?? '0')
const reopenEvery = Number(flags.get('reopen-every') ?? '0')
const orchestration = flags.get('orchestration') ?? 'direct'

let storageDir = ''

type Worker = { base: string; proc: ChildProcess; log: () => string }

async function bundle(dir: string) {
  const made = await rolldown({
    external: [/^cloudflare:/, /^node:/, /\.wasm$/],
    input: Path.join(here, 'worker.ts'),
    logLevel: 'silent',
    platform: 'neutral',
    resolve: {
      alias: { 'nanocode-ts-bench-app': Path.join(root, 'src', 'cloudflare', 'index.ts') },
      conditionNames: ['workerd', 'worker', 'import', 'default'],
    },
  })
  const { output: chunks } = await made.generate({ format: 'esm' })
  await made.close()
  const modules: string[] = []
  const wasm = new Set<string>()
  for (const chunk of chunks) {
    if (chunk.type !== 'chunk') continue
    Fs.writeFileSync(Path.join(dir, chunk.fileName), chunk.code)
    const name = JSON.stringify(chunk.fileName)
    const entry = '(name = ' + name + ', esModule = embed ' + name + ')'
    if (chunk.isEntry) modules.unshift(entry)
    else modules.push(entry)
    for (const one of [...chunk.imports, ...chunk.dynamicImports])
      if (one.endsWith('.wasm')) wasm.add(one)
  }
  for (const specifier of wasm) {
    if (specifier.endsWith('/python.wasm') || specifier.endsWith('/psh.wasm')) continue
    Fs.copyFileSync(
      Path.join(root, 'dist', Path.basename(specifier)),
      Path.join(dir, Path.basename(specifier)),
    )
    modules.push(
      '(name = ' +
        JSON.stringify(specifier) +
        ', wasm = embed ' +
        JSON.stringify(Path.basename(specifier)) +
        ')',
    )
  }
  return modules
}

function config(dir: string, modules: readonly string[]) {
  const storage =
    storageKind === 'tmpfs' ? Fs.mkdtempSync('/dev/shm/do-bench-') : Path.join(dir, 'storage')
  Fs.mkdirSync(storage, { recursive: true })
  storageDir = storage
  const vars: Record<string, string> = {
    ACCESS_TOKEN: token,
    PAYLOAD: payload,
    ...(process.env.BENCH_KILL_LOG_URL ? { KILL_LOG_URL: process.env.BENCH_KILL_LOG_URL } : {}),
    ...(delay > 0 ? { MODEL_DELAY_FIXED_MS: String(delay) } : {}),
    ...(process.env.BENCH_MODEL_DELAY_MS
      ? { MODEL_DELAY_MS: process.env.BENCH_MODEL_DELAY_MS }
      : {}),
  }
  const file = Path.join(dir, 'config-' + storageKind + '.capnp')
  Fs.writeFileSync(
    file,
    [
      'using Workerd = import "/workerd/workerd.capnp";',
      'const config :Workerd.Config = (',
      '  services = [',
      '    (name = "main", worker = .worker),',
      '    (name = "storage", disk = (path = ' + JSON.stringify(storage) + ', writable = true)),',
      '    (name = "internet", network = (allow = ["local", "private", "public"])),',
      '  ],',
      '  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "main")],',
      ');',
      'const worker :Workerd.Worker = (',
      '  modules = [' + modules.join(', ') + '],',
      '  compatibilityDate = "2026-10-16",',
      '  bindings = [',
      '    (name = "SESSIONS", durableObjectNamespace = "AgentSession"),',
      ...Object.entries(vars).map(
        ([name, value]) =>
          '    (name = ' + JSON.stringify(name) + ', text = ' + JSON.stringify(value) + '),',
      ),
      '  ],',
      '  durableObjectNamespaces = [',
      '    (className = "AgentSession", uniqueKey = "nanocode-durable-bench", enableSql = true),',
      '  ],',
      '  durableObjectStorage = (localDisk = "storage"),',
      '  globalOutbound = "internet",',
      ');',
      '',
    ].join('\n'),
  )
  return file
}

async function launch(dir: string, file: string, wrap: string[] = []): Promise<Worker> {
  const command = wrap.length ? wrap[0]! : workerd
  const args = [
    ...wrap.slice(1),
    ...(wrap.length ? [workerd] : []),
    'serve',
    file,
    '--experimental',
    '--control-fd=3',
  ]
  const proc = spawn(command, args, { cwd: dir, stdio: ['ignore', 'pipe', 'pipe', 'pipe'] })
  let log = ''
  proc.stdout!.on('data', (chunk) => (log = (log + chunk).slice(-20_000)))
  proc.stderr!.on('data', (chunk) => (log = (log + chunk).slice(-20_000)))
  const base = await new Promise<string>((resolve, reject) => {
    let control = ''
    ;(proc.stdio[3] as Readable).on('data', (chunk) => {
      control += chunk
      for (const line of control.split('\n')) {
        if (!line.trim()) continue
        try {
          const event = JSON.parse(line) as { event?: string; port?: number; socket?: string }
          if (event.event === 'listen' && event.socket === 'http')
            resolve('http://127.0.0.1:' + event.port)
        } catch {}
      }
    })
    proc.on('error', reject)
    proc.on('exit', (code) => reject(new Error('workerd exited ' + code + '\n' + log)))
  })
  return { base, log: () => log, proc }
}

async function stop(worker: Worker, signal: NodeJS.Signals = 'SIGKILL') {
  if (worker.proc.exitCode !== null || worker.proc.signalCode !== null) return
  const exited = new Promise((resolve) => worker.proc.once('exit', resolve))
  worker.proc.kill(signal)
  await exited
}

function io(pid: number) {
  return Object.fromEntries(
    Fs.readFileSync('/proc/' + pid + '/io', 'utf8')
      .trim()
      .split('\n')
      .map((line) => line.split(': '))
      .map(([k, v]) => [k, Number(v)]),
  ) as Record<string, number>
}

function cpu(pid: number) {
  const fields = Fs.readFileSync('/proc/' + pid + '/stat', 'utf8')
    .split(') ')[1]!
    .split(' ')
  return ((Number(fields[11]) + Number(fields[12])) * 1000) / 100
}

function status(pid: number, field: string) {
  const found = new RegExp('^' + field + ':\\s+(\\d+) kB', 'm').exec(
    Fs.readFileSync('/proc/' + pid + '/status', 'utf8'),
  )
  return found ? Number(found[1]) / 1024 : 0
}

const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json' }
const userText = (k: number) => ('turn ' + k + ' ').padEnd(200, 'u')

async function turn(worker: Worker, k: number) {
  const started = performance.now()
  const response = await fetch(worker.base + '/sessions/' + session + '/turns', {
    body: JSON.stringify({
      claude_orchestration: orchestration,
      model: 'claude-haiku-5-5',
      prompt: userText(k),
      provider: 'claude',
      request_id: 't' + k,
    }),
    headers: { ...headers, accept: 'text/event-stream' },
    method: 'POST',
  })
  if (!response.ok)
    throw new Error(
      'turn ' +
        k +
        ' answered ' +
        response.status +
        ' ' +
        (await response.text()) +
        '\n' +
        worker.log(),
    )
  const reader = response.body!.getReader()
  let bytes = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    bytes += value.byteLength
  }
  return { ms: performance.now() - started, bytes }
}

async function stats(worker: Worker, detail = false) {
  const response = await fetch(worker.base + '/sessions/' + session + '/metrics', {
    headers: { ...headers, 'x-bench-stats': detail ? 'detail' : '1' },
  })
  if (!response.ok)
    throw new Error(
      'stats answered ' + response.status + ' ' + (await response.text()) + '\n' + worker.log(),
    )
  return (await response.json()) as { database_bytes: number; stats: Record<string, any> }
}

async function readback(worker: Worker) {
  const counts: Record<string, number> = {}
  const missing: number[] = []
  for (let k = 1; k <= N; k++) {
    const { status } = await report(worker, k)
    counts[String(status)] = (counts[String(status)] ?? 0) + 1
    if (status !== 'completed' && missing.length < 10) missing.push(k)
  }
  return missing.length ? { ...counts, first_missing: missing } : counts
}

async function repost(worker: Worker, k: number) {
  const before = (await stats(worker)).stats.model.requests
  const response = await fetch(worker.base + '/sessions/' + session + '/turns', {
    body: JSON.stringify({
      claude_orchestration: orchestration,
      model: 'claude-haiku-5-5',
      prompt: userText(k),
      provider: 'claude',
      request_id: 't' + k,
    }),
    headers: { ...headers, accept: 'text/event-stream' },
    method: 'POST',
  })
  await response.text()
  return {
    status: response.status,
    model_requests: (await stats(worker)).stats.model.requests - before,
  }
}

async function evict(worker: Worker) {
  const response = await fetch(worker.base + '/sessions/' + session + '/metrics', {
    headers: { ...headers, 'x-bench-evict': '1' },
  })
  if (response.status !== 204) throw new Error('evict failed: ' + response.status)
}

async function report(worker: Worker, k: number) {
  const response = await fetch(worker.base + '/sessions/' + session + '/turns/t' + k, { headers })
  return response.ok
    ? ((await response.json()) as { status?: string })
    : { status: 'http ' + response.status }
}

const median = (values: number[]) => {
  const sorted = [...values].sort((a, b) => a - b)
  if (!sorted.length) return null
  const mid = Math.floor(sorted.length / 2)
  return sorted.length % 2 ? sorted[mid]! : (sorted[mid - 1]! + sorted[mid]!) / 2
}
const mean = (values: number[]) =>
  values.length ? values.reduce((a, b) => a + b, 0) / values.length : null
const r3 = (value: number | null) => (value === null ? null : Math.round(value * 1000) / 1000)
const r4 = (value: number | null) => (value === null ? null : Math.round(value * 10000) / 10000)
const du = (dir: string) =>
  Number(execFileSync('du', ['-sb', dir], { encoding: 'utf8' }).split('\t')[0])

Fs.rmSync(out, { force: true, recursive: true })
Fs.mkdirSync(out, { recursive: true })
const modules = await bundle(out)
const file = config(out, modules)
const wrap: string[] = []
let worker = await launch(out, file, wrap)
if (kills > 0) {
  await killTest(worker)
  process.exit(0)
}
await stats(worker)
const turns: number[] = []
const per: Record<string, any>[] = []
const tracer = flags.get('strace')
  ? spawn(
      'strace',
      [
        '-f',
        '-y',
        '-qq',
        '-p',
        String(worker.proc.pid),
        '-o',
        Path.join(out, 'strace.txt'),
        '-e',
        'trace=fsync,fdatasync,sync_file_range,msync,syncfs,pwrite64,write,pwritev,writev',
      ],
      { stdio: 'ignore' },
    )
  : undefined
if (tracer) await sleep(1000)
let cpuTotal = 0
let writeBytesTotal = 0
let wcharTotal = 0
let peak = 0
const io0 = io(worker.proc.pid!)
const cpu0 = cpu(worker.proc.pid!)
for (let k = 1; k <= N; k++) {
  const reopened = reopenEvery > 0 && k % reopenEvery === 0
  if (reopened) await evict(worker)
  const turnCpu0 = cpu(worker.proc.pid!)
  const t = await turn(worker, k)
  turns.push(t.ms)
  const s = await stats(worker)
  per.push({
    ...s.stats,
    cpu_ms: cpu(worker.proc.pid!) - turnCpu0,
    database_bytes: s.database_bytes,
    reopened,
  })
}
const io1 = io(worker.proc.pid!)
const cpu1 = cpu(worker.proc.pid!)
cpuTotal = cpu1 - cpu0
writeBytesTotal = io1.write_bytes! - io0.write_bytes!
wcharTotal = io1.wchar! - io0.wchar!
peak = status(worker.proc.pid!, 'VmHWM')
let traced: Record<string, number> | undefined
if (tracer) {
  const exited = new Promise((resolve) => tracer.once('exit', resolve))
  tracer.kill('SIGINT')
  await exited
  traced = {}
  for (const line of Fs.readFileSync(Path.join(out, 'strace.txt'), 'utf8').split('\n')) {
    const call = /^\d+\s+(\w+)\((\d+)<([^>]*)>.*=\s+(-?\d+)/.exec(line)
    if (!call) continue
    const file =
      call[3]!.includes('/storage/') || call[3]!.includes('/dev/shm/')
        ? Path.basename(call[3]!).replace(/^[0-9a-f]{20,}/, 'do')
        : 'other'
    if (file === 'other' && !/sync/.test(call[1]!)) continue
    const key = call[1] + ':' + file
    traced[key] = (traced[key] ?? 0) + 1
    if (/write/.test(call[1]!))
      traced['bytes:' + file] = (traced['bytes:' + file] ?? 0) + Number(call[4])
  }
}
const last = await stats(worker, true)
const statuses = await readback(worker)
const diskOpen = du(storageDir)
const sum = (key: string) => per.reduce((total, entry) => total + (entry[key] ?? 0), 0)
const warmTurns = per.filter((entry) => !entry.reopened)
const reopenedTurns = per.filter((entry) => entry.reopened)
const warmCpuMs = mean(warmTurns.map((entry) => entry.cpu_ms))
const reopenCpuMs = mean(reopenedTurns.map((entry) => entry.cpu_ms))
const firstTen = per.slice(0, 10)
const lastTen = per.slice(-10)
const cpuMsPerTurn = cpuTotal / N
const doActiveMsPerTurn = sum('do_active_ms') / N
const doFetchCallsPerTurn = sum('do_fetch_calls') / N
const doRpcsPerTurn = sum('do_rpc_calls') / N
const doAlarmRunsPerTurn = sum('do_alarm_runs') / N
const doRequestsPerTurn = doFetchCallsPerTurn + doRpcsPerTurn + doAlarmRunsPerTurn
const billedRowsReadPerTurn = sum('billed_rows_read') / N
const billedRowsWrittenPerTurn = sum('billed_rows_written') / N
const rpcTotals = new Map<string, number>()
for (const entry of per) {
  const breakdown = entry.do_rpc_breakdown as Record<string, number> | undefined
  if (!breakdown) continue
  for (const pair of Object.entries(breakdown))
    rpcTotals.set(pair[0], (rpcTotals.get(pair[0]) ?? 0) + pair[1])
}
const doRpcBreakdown = Object.fromEntries([...rpcTotals].sort((a, b) => a[0].localeCompare(b[0])))
const doDurationUsd = (doActiveMsPerTurn / 1000) * 0.128 * 12.5
const doRequestsUsd = doRequestsPerTurn * 0.15
const doSqlWriteUsd = billedRowsWrittenPerTurn * 1.0
const doSqlReadUsd = billedRowsReadPerTurn * 0.001
const workerRequestsUsd = 1 * 0.3
const workerCpuUsd = cpuMsPerTurn * 0.02
const totalUsd =
  doDurationUsd + doRequestsUsd + doSqlWriteUsd + doSqlReadUsd + workerRequestsUsd + workerCpuUsd
const result: Record<string, unknown> = {
  harness: 'nanocode-ts-do',
  backend: storageKind === 'disk' ? 'workerd-do-sqlite' : 'workerd-do-sqlite-tmpfs',
  root,
  commit:
    execFileSync('git', ['-C', root, 'rev-parse', '--short', 'HEAD'], { encoding: 'utf8' }).trim() +
    (execFileSync('git', ['-C', root, 'status', '--porcelain', 'src'], { encoding: 'utf8' }).trim()
      ? '+dirty'
      : ''),
  N,
  delay_ms: delay,
  reopen_every: reopenEvery,
  total_ms: r3(turns.reduce((a, b) => a + b, 0)),
  turn_ms_p50: r3(median(turns)),
  cpu_ms_per_turn: r3(cpuMsPerTurn),
  warm_cpu_ms_per_turn: r3(warmCpuMs),
  warm_billed_rows_read_per_turn: r3(mean(warmTurns.map((entry) => entry.billed_rows_read))),
  warm_billed_rows_written_per_turn: r3(mean(warmTurns.map((entry) => entry.billed_rows_written))),
  reopens: reopenedTurns.length,
  reopen_cpu_ms_per_turn: r3(reopenCpuMs),
  reopen_billed_rows_read_per_turn: r3(mean(reopenedTurns.map((entry) => entry.billed_rows_read))),
  reopen_billed_rows_written_per_turn: r3(
    mean(reopenedTurns.map((entry) => entry.billed_rows_written)),
  ),
  turn_ms_first10_mean: r3(mean(turns.slice(0, 10))),
  turn_ms_last10_mean: r3(mean(turns.slice(-10))),
  sql_statements_per_turn: r3(sum('statements') / N),
  sql_writes_per_turn: r3((sum('inserts') + sum('updates') + sum('deletes')) / N),
  sql_selects_per_turn: r3(sum('selects') / N),
  sql_transactions_per_turn: r3(sum('transactions') / N),
  alarms_per_turn: r3(sum('alarms') / N),
  alarm_deletes_per_turn: r3(sum('alarm_deletes') / N),
  alarm_rows_per_turn: r3((sum('alarms') + sum('alarm_deletes')) / N),
  syncs_per_turn: r3(sum('syncs') / N),
  rows_written_per_turn: r3(sum('rows_written') / N),
  rows_read_per_turn: r3(sum('rows_read') / N),
  billed_rows_read_per_turn: r3(billedRowsReadPerTurn),
  billed_rows_written_per_turn: r3(billedRowsWrittenPerTurn),
  rows_read_per_turn_first10: r3(mean(firstTen.map((e) => e.rows_read))),
  rows_read_per_turn_last10: r3(mean(lastTen.map((e) => e.rows_read))),
  bound_bytes_per_turn: r3(sum('bound_bytes') / N),
  bound_bytes_per_turn_first10: r3(mean(firstTen.map((e) => e.bound_bytes))),
  bound_bytes_per_turn_last10: r3(mean(lastTen.map((e) => e.bound_bytes))),
  do_active_ms_per_turn: r3(doActiveMsPerTurn),
  do_fetch_calls_per_turn: r3(doFetchCallsPerTurn),
  do_rpcs_per_turn: r3(doRpcsPerTurn),
  do_rpc_breakdown: doRpcBreakdown,
  do_alarm_runs_per_turn: r3(doAlarmRunsPerTurn),
  do_requests_per_turn: r3(doRequestsPerTurn),
  cost_usd_per_1m_turns: {
    do_duration_usd: r4(doDurationUsd),
    do_requests_usd: r4(doRequestsUsd),
    do_sql_read_usd: r4(doSqlReadUsd),
    do_sql_write_usd: r4(doSqlWriteUsd),
    total_usd: r4(totalUsd),
    worker_cpu_usd: r4(workerCpuUsd),
    worker_requests_usd: r4(workerRequestsUsd),
  },
  db_bytes: last.database_bytes,
  disk_bytes: diskOpen,
  write_bytes_total: writeBytesTotal,
  wchar_total: wcharTotal,
  write_bytes_per_turn: r3(writeBytesTotal / N),
  peak_rss_mb: r3(peak),
  model_last_messages: per.at(-1)?.model?.last_messages,
  model_requests: per.at(-1)?.model?.requests,
  tool_result_bytes: per.at(-1)?.model?.tool_result_bytes,
  statuses,
  queries_last: last.stats.queries,
  ...(traced ? { strace_turns: traced } : {}),
}
const idleWait = Number(flags.get('idle-wait') ?? '0')
if (idleWait > 0) {
  await new Promise((resolve) => setTimeout(resolve, idleWait))
  const idle = (await stats(worker)).stats
  result.idle = {
    alarm_deletes: idle.alarm_deletes,
    alarms: idle.alarms,
    billed_rows_written: idle.billed_rows_written,
    bound_bytes: idle.bound_bytes,
    do_alarm_runs: idle.do_alarm_runs,
    rows_read: idle.rows_read,
    rows_written: idle.rows_written,
    wait_ms: idleWait,
  }
}
if (resume && storageKind === 'disk') {
  await stop(worker)
  result.disk_bytes_closed = du(Path.join(out, 'storage'))
  const relaunched = performance.now()
  worker = await launch(out, file)
  const launchMs = performance.now() - relaunched
  const r0 = io(worker.proc.pid!)
  const opened = performance.now()
  const warm = await fetch(worker.base + '/sessions/' + session + '/warm', {
    body: JSON.stringify({
      claude_orchestration: orchestration,
      model: 'claude-haiku-5-5',
      provider: 'claude',
    }),
    headers,
    method: 'POST',
  })
  await warm.body?.cancel()
  const openMs = performance.now() - opened
  const r1 = io(worker.proc.pid!)
  const opening = await stats(worker)
  const t = await turn(worker, N + 1)
  const r2 = io(worker.proc.pid!)
  const after = await stats(worker)
  const coldCpuMs = cpu(worker.proc.pid!)
  const coldExtraCpuMs = coldCpuMs - (reopenCpuMs ?? warmCpuMs ?? 0)
  const final = await report(worker, N + 1)
  const resumeStatuses = await readback(worker)
  const reposts = [await repost(worker, 1), await repost(worker, Math.ceil(N / 2))]
  const costs = result.cost_usd_per_1m_turns as Record<string, number | null>
  costs.cold_isolate_cpu_usd = r4((coldExtraCpuMs / N) * 0.02)
  costs.total_usd = r4(totalUsd + (coldExtraCpuMs / N) * 0.02)
  Object.assign(result, {
    cold_isolate_cpu_ms: r3(coldCpuMs),
    cold_isolate_extra_cpu_ms: r3(coldExtraCpuMs),
    cold_isolate_cpu_ms_per_turn: r3(coldExtraCpuMs / N),
    resume_launch_ms: r3(launchMs),
    resume_warm_status: warm.status,
    resume_open_ms: r3(openMs),
    resume_open_rows_read: opening.stats.rows_read,
    resume_open_statements: opening.stats.statements,
    resume_open_rchar: r1.rchar! - r0.rchar!,
    resume_open_read_bytes: r1.read_bytes! - r0.read_bytes!,
    resume_turn_ms: r3(t.ms),
    resume_turn_rows_read: after.stats.rows_read,
    resume_turn_rchar: r2.rchar! - r1.rchar!,
    resume_turn_status: final.status,
    resume_statuses: resumeStatuses,
    resume_reposts: reposts,
    resume_model_last_messages: after.stats.model.last_messages,
    resume_peak_rss_mb: r3(status(worker.proc.pid!, 'VmHWM')),
  })
}
await stop(worker, wrap.length ? 'SIGTERM' : 'SIGKILL')
if (storageKind === 'tmpfs') Fs.rmSync(storageDir, { force: true, recursive: true })
Fs.writeFileSync(Path.join(out, 'per-turn.json'), JSON.stringify(per))
console.log(JSON.stringify(result))

async function killTest(first: Worker) {
  const Http = await import('node:http')
  const tools = new Map<string, number>()
  const models: string[] = []
  const server = Http.createServer((request, response) => {
    const url = new URL(request.url ?? '/', 'http://log')
    if (url.pathname === '/tool') {
      const call = url.searchParams.get('call') ?? ''
      tools.set(call, (tools.get(call) ?? 0) + 1)
    } else models.push(url.searchParams.get('digest') ?? '')
    response.end('ok')
  })
  await new Promise<void>((resolve) =>
    server.listen(Number(process.env.BENCH_KILL_LOG_PORT), '127.0.0.1', resolve),
  )
  let worker = first
  const done = new Map<number, string>()
  const events: string[] = []
  let killed = 0
  let k = 0
  let claims = 0
  let prefetches = 0
  const poll = async (target: number, deadline: number) => {
    for (; Date.now() < deadline; await sleep(20)) {
      const found = await report(worker, target).catch(() => ({ status: 'unreachable' }))
      if (found.status === 'completed' || found.status === 'failed' || found.status === 'cancelled')
        return found.status
    }
    return 'timeout'
  }
  const submit = (target: number) =>
    fetch(worker.base + '/sessions/' + session + '/turns', {
      body: JSON.stringify({
        claude_orchestration: orchestration,
        model: 'claude-haiku-5-5',
        prompt: userText(target),
        provider: 'claude',
        request_id: 't' + target,
      }),
      headers,
      method: 'POST',
    }).then(
      async (response) => response.status + ' ' + (await response.text()).slice(0, 120),
      (error) => 'error ' + String(error),
    )
  while (killed < kills) {
    k++
    const at = Math.random() * Number(process.env.BENCH_KILL_MAX_MS ?? '250')
    const submitted = submit(k)
    await sleep(at)
    await stop(worker)
    killed++
    const outcome = await submitted
    worker = await launch(out, file)
    const metrics0 = await fetch(worker.base + '/sessions/' + session + '/metrics', { headers })
      .then((r) => r.json())
      .catch(() => ({}))
    let status = await poll(k, Date.now() + 20_000)
    if (status === 'timeout') {
      const again = await submit(k)
      status = (await poll(k, Date.now() + 20_000)) + ' after resubmit ' + again.slice(0, 40)
    }
    const metrics1 = (await fetch(worker.base + '/sessions/' + session + '/metrics', { headers })
      .then((r) => r.json())
      .catch(() => ({}))) as Record<string, number>
    claims += metrics1.model_head_claims ?? 0
    prefetches += metrics1.model_head_prefetches ?? 0
    done.set(k, status)
    for (const [earlier, was] of done) {
      if (earlier === k || was !== 'completed') continue
      const now = await report(worker, earlier)
      if (now.status !== 'completed') events.push('turn ' + earlier + ' regressed to ' + now.status)
    }
    events.push(
      'kill ' +
        killed +
        ' at ' +
        Math.round(at) +
        'ms turn ' +
        k +
        ': post=' +
        outcome.slice(0, 30) +
        ' -> ' +
        status +
        ' heads(prefetch/claim)=' +
        (metrics1.model_head_prefetches ?? 0) +
        '/' +
        (metrics1.model_head_claims ?? 0) +
        (metrics0 ? '' : ''),
    )
  }
  k++
  await submit(k)
  const last = await poll(k, Date.now() + 20_000)
  await stop(worker, 'SIGTERM')
  server.close()
  const { DatabaseSync } = await import('node:sqlite')
  const integrity: string[] = []
  for (const name of Fs.readdirSync(storageDir, { recursive: true }) as string[]) {
    if (!name.endsWith('.sqlite')) continue
    const scratch = Fs.mkdtempSync(Path.join(out, 'check-'))
    for (const suffix of ['', '-wal', '-shm'])
      if (Fs.existsSync(Path.join(storageDir, name + suffix)))
        Fs.copyFileSync(
          Path.join(storageDir, name + suffix),
          Path.join(scratch, 'db.sqlite' + suffix),
        )
    const db = new DatabaseSync(Path.join(scratch, 'db.sqlite'))
    integrity.push(
      Path.basename(name) +
        ':' +
        (db.prepare('PRAGMA integrity_check').get() as { integrity_check: string }).integrity_check,
    )
    db.close()
  }
  const duplicates = [...tools].filter(([, count]) => count > 1)
  const statuses: Record<string, number> = {}
  for (const status of done.values()) statuses[status] = (statuses[status] ?? 0) + 1
  console.log(
    JSON.stringify({
      kills: killed,
      turns: k,
      final_turn: last,
      statuses,
      tool_calls: tools.size,
      duplicate_tool_executions: duplicates,
      model_requests: models.length,
      duplicate_model_bodies: models.length - new Set(models).size,
      head_prefetches: prefetches,
      head_claims: claims,
      integrity,
      regressions: events.filter((e) => e.includes('regressed')),
    }),
  )
  Fs.writeFileSync(Path.join(out, 'kill-events.txt'), events.join('\n') + '\n')
}
