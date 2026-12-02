import { spawn, type ChildProcess } from 'node:child_process'
import * as Fs from 'node:fs'
import * as Net from 'node:net'
import * as Os from 'node:os'
import * as Path from 'node:path'
import type { Readable } from 'node:stream'
import { fileURLToPath } from 'node:url'
import { rolldown } from 'rolldown'
import workerdModule from 'workerd'
import * as Model from './model.ts'

type Build = { name: string; root: string; wasm: string }

type Config = {
  budgets: (number | null)[]
  builds: Build[]
  gates: Map<string, number>
  growInput: number
  growThinking: number
  repeat: number
  retry: boolean
  sampleMs: number
  scenarios: string[]
  sizes: number[]
  thinking: { megabytes: number; rounds: number }[]
  tool: number[]
  turnBytes: number
  turns: number[]
}

type Heap = { backing: number; embedder: number; total: number; used: number }

type Sample = Heap & { at: number; wasm: number[] }

type Worker = {
  base: string
  bundle: string
  gc: { count: number; peak: number }
  inspector: Inspector
  log: () => string
  proc: ChildProcess
}

type Inspector = {
  close: () => void
  contexts: Set<number>
  send: (method: string, params?: object) => Promise<Record<string, unknown>>
}

const workerd: string =
  typeof workerdModule === 'string'
    ? workerdModule
    : (workerdModule as unknown as { default: string }).default
const here = Path.dirname(fileURLToPath(import.meta.url))
const repository = Path.resolve(here, '../..')
const mebibyte = 1_048_576
const isolateLimit = 128 * mebibyte
const runtimeBudget = 64 * mebibyte
const token = 'memory-token'
const model = 'claude-opus-5-5'
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const mib = (bytes: number) => Number((bytes / mebibyte).toFixed(1))

function parse(argv: readonly string[]): Config {
  const flags = new Map<string, string>()
  for (let index = 0; index < argv.length; index += 2) {
    const name = argv[index] ?? ''
    const value = argv[index + 1]
    if (!name.startsWith('--') || value === undefined)
      throw new Error('expected --name value pairs, got ' + name)
    flags.set(name.slice(2), value)
  }
  const numbers = (name: string, fallback: string) =>
    (flags.get(name) ?? fallback)
      .split(',')
      .filter(Boolean)
      .map((value) => {
        const parsed = Number(value)
        if (!Number.isFinite(parsed) || parsed <= 0)
          throw new Error('--' + name + ' takes positive numbers')
        return parsed
      })
  const budgets = (flags.get('budgets') ?? '64')
    .split(',')
    .filter(Boolean)
    .map((value) => {
      if (value === 'none') return null
      const parsed = Number(value)
      if (!Number.isSafeInteger(parsed) || parsed <= 0)
        throw new Error('--budgets takes none or positive MiB counts, got ' + value)
      return parsed * mebibyte
    })
  const builds = (flags.get('builds') ?? 'current=.@dist/nanocode_wasm.wasm')
    .split(',')
    .map((spec) => {
      const match = /^([^=]+)=([^@]+)@(.+)$/.exec(spec)
      if (!match) throw new Error('--builds takes name=root@wasm entries, got ' + spec)
      const root = Path.resolve(repository, match[2]!)
      return { name: match[1]!, root, wasm: Path.resolve(root, match[3]!) }
    })
  const thinking = (flags.get('thinking') ?? '20x1,50x10')
    .split(',')
    .filter(Boolean)
    .map((spec) => {
      const match = /^(\d+(?:\.\d+)?)x(\d+)$/.exec(spec)
      if (!match) throw new Error('--thinking takes <megabytes>x<rounds> entries, got ' + spec)
      return { megabytes: Number(match[1]), rounds: Number(match[2]) }
    })
  const gates = new Map<string, number>()
  for (const spec of (flags.get('gate') ?? '').split(',').filter(Boolean)) {
    const at = spec.lastIndexOf('=')
    const limit = Number(spec.slice(at + 1))
    if (at <= 0 || !Number.isFinite(limit) || limit <= 0)
      throw new Error('--gate takes <step label>=<MiB> entries, got ' + spec)
    gates.set(spec.slice(0, at), limit * mebibyte)
  }
  return {
    budgets,
    builds,
    gates,
    growInput: numbers('grow-input', '2')[0]!,
    growThinking: numbers('grow-thinking', '2')[0]!,
    repeat: numbers('repeat', '1')[0]!,
    retry: (flags.get('retry') ?? 'true') === 'true',
    sampleMs: numbers('sample-ms', '10')[0]!,
    scenarios: (flags.get('scenarios') ?? 'grow,thinking,tool').split(','),
    sizes: numbers('sizes', '5,20,50,100'),
    thinking,
    tool: numbers('tool', '20'),
    turnBytes: numbers('turn-bytes', '2048')[0]!,
    turns: numbers('turns', '200,800,1600,3200'),
  }
}

async function bundle(build: Build, dir: string) {
  const app = Path.join(build.root, 'src', 'cloudflare', 'index.ts')
  const made = await rolldown({
    external: [/^cloudflare:/, /^node:/, /\.wasm$/],
    input: Path.join(here, 'worker.ts'),
    logLevel: 'silent',
    platform: 'neutral',
    resolve: {
      alias: { 'nanocode-ts-bench-app': app },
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
  if (!wasm.has('nanocode-ts/nanocode_wasm.wasm'))
    throw new Error('the bundle does not import nanocode_wasm.wasm')
  for (const specifier of wasm) {
    const file =
      specifier === 'nanocode-ts/nanocode_wasm.wasm'
        ? build.wasm
        : Path.join(repository, 'dist', Path.basename(specifier))
    if (specifier.endsWith('/python.wasm') || specifier.endsWith('/psh.wasm')) continue
    Fs.copyFileSync(file, Path.join(dir, Path.basename(specifier)))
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

function config(dir: string, modules: readonly string[], vars: Record<string, string>) {
  const storage = Path.join(dir, 'storage')
  Fs.mkdirSync(storage, { recursive: true })
  const file = Path.join(dir, 'config.capnp')
  Fs.writeFileSync(
    file,
    [
      'using Workerd = import "/workerd/workerd.capnp";',
      'const config :Workerd.Config = (',
      '  v8Flags = ["--expose-gc", "--trace-gc"],',
      '  services = [',
      '    (name = "main", worker = .worker),',
      '    (name = "storage", disk = (path = ' + JSON.stringify(storage) + ', writable = true)),',
      '    (name = "internet", network = (allow = ["public", "private", "local"])),',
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
      '    (className = "AgentSession", uniqueKey = "nanocode-memory-bench", enableSql = true),',
      '  ],',
      '  durableObjectStorage = (localDisk = "storage"),',
      '  globalOutbound = "internet",',
      ');',
      '',
    ].join('\n'),
  )
  return file
}

function freePort() {
  return new Promise<number>((resolve, reject) => {
    const server = Net.createServer()
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => {
      const address = server.address()
      server.close(() =>
        typeof address === 'object' && address
          ? resolve(address.port)
          : reject(new Error('no port')),
      )
    })
  })
}

async function inspect(port: number): Promise<Inspector> {
  const deadline = Date.now() + 30_000
  let url = ''
  while (!url) {
    const targets = await fetch('http://127.0.0.1:' + port + '/json/list').then(
      (response) => response.json() as Promise<{ webSocketDebuggerUrl?: string }[]>,
      () => [],
    )
    url = targets.find((target) => target.webSocketDebuggerUrl)?.webSocketDebuggerUrl ?? ''
    if (!url && Date.now() > deadline) throw new Error('workerd lists no inspector target')
    if (!url) await sleep(100)
  }
  const socket = new WebSocket(url)
  const pending = new Map<
    number,
    (reply: { error?: unknown; result?: Record<string, unknown> }) => void
  >()
  const contexts = new Set<number>()
  let serial = 0
  socket.addEventListener('message', (message) => {
    const reply = JSON.parse(String(message.data)) as {
      id?: number
      method?: string
      params?: { context?: { id: number }; executionContextId?: number }
    }
    if (reply.method === 'Runtime.executionContextCreated' && reply.params?.context)
      contexts.add(reply.params.context.id)
    if (reply.method === 'Runtime.executionContextDestroyed' && reply.params?.executionContextId)
      contexts.delete(reply.params.executionContextId)
    if (reply.id === undefined) return
    pending.get(reply.id)?.(reply)
    pending.delete(reply.id)
  })
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve, { once: true })
    socket.addEventListener('error', reject, { once: true })
  })
  const inspector: Inspector = {
    close: () => socket.close(),
    contexts,
    send: (method, params = {}) =>
      new Promise((resolve, reject) => {
        const id = ++serial
        pending.set(id, (reply) =>
          reply.error
            ? reject(new Error(method + ': ' + JSON.stringify(reply.error)))
            : resolve(reply.result ?? {}),
        )
        socket.send(JSON.stringify({ id, method, params }))
      }),
  }
  await inspector.send('Runtime.enable')
  return inspector
}

async function launch(dir: string, file: string): Promise<Worker> {
  const port = await freePort()
  const proc = spawn(
    'stdbuf',
    [
      '-oL',
      workerd,
      'serve',
      file,
      '--experimental',
      '--control-fd=3',
      '--inspector-addr=127.0.0.1:' + port,
    ],
    { cwd: dir, stdio: ['ignore', 'pipe', 'pipe', 'pipe'] },
  )
  let log = ''
  let partial = ''
  const gc = { count: 0, peak: 0 }
  proc.stdout!.on('data', (chunk) => {
    partial += chunk
    const lines = partial.split('\n')
    partial = lines.pop() ?? ''
    for (const text of lines) {
      const traced =
        /(?:Scavenge|Mark-Compact|Mark-Sweep)[^\d]*?([\d.]+) \(([\d.]+)\) -> ([\d.]+) \(([\d.]+)\) MB/.exec(
          text,
        )
      if (traced) {
        gc.count++
        gc.peak = Math.max(gc.peak, Number(traced[1]) * mebibyte)
      } else log = (log + text + '\n').slice(-20_000)
    }
  })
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
  const health = await fetch(base + '/health')
  if (!health.ok) throw new Error('the worker answered /health with ' + health.status + '\n' + log)
  const inspector = await inspect(port)
  return { base, bundle: dir, gc, inspector, log: () => log, proc }
}

async function stop(worker: Worker) {
  worker.inspector.close()
  if (worker.proc.exitCode !== null || worker.proc.signalCode !== null) return
  const exited = new Promise((resolve) => worker.proc.once('exit', resolve))
  worker.proc.kill('SIGKILL')
  await exited
}

async function heap(inspector: Inspector): Promise<Heap> {
  const usage = await inspector.send('Runtime.getHeapUsage')
  return {
    backing: Number(usage['backingStorageSize'] ?? 0),
    embedder: Number(usage['embedderHeapUsedSize'] ?? 0),
    total: Number(usage['totalSize'] ?? 0),
    used: Number(usage['usedSize'] ?? 0),
  }
}

async function evaluate(inspector: Inspector, expression: string) {
  const values = await Promise.all(
    [...inspector.contexts].map((contextId) =>
      inspector.send('Runtime.evaluate', { contextId, expression, returnByValue: true }).then(
        (result) => (result['result'] as { value?: unknown } | undefined)?.value,
        () => undefined,
      ),
    ),
  )
  return values.filter((value) => value !== undefined)
}

async function wasm(inspector: Inspector): Promise<number[]> {
  const values = await evaluate(inspector, 'globalThis.nanocodeMemory?.()')
  return values.flatMap((value) =>
    typeof value === 'string' ? (JSON.parse(value) as { live: number[] }).live : [],
  )
}

type Writes = {
  bytes: number
  largest: number
  query: string
  readBytes: number
  readRows: number
  statements: number
  transaction: number
}

async function writes(inspector: Inspector): Promise<Writes> {
  const values = await evaluate(inspector, 'globalThis.nanocodeWrites?.()')
  return values.reduce<Writes>(
    (total, value) => {
      if (typeof value !== 'string') return total
      const one = JSON.parse(value) as Writes
      return {
        bytes: total.bytes + one.bytes,
        largest: Math.max(total.largest, one.largest),
        query: one.largest > total.largest ? one.query : total.query,
        readBytes: total.readBytes + (one.readBytes ?? 0),
        readRows: total.readRows + (one.readRows ?? 0),
        statements: total.statements + one.statements,
        transaction: Math.max(total.transaction, one.transaction),
      }
    },
    { bytes: 0, largest: 0, query: '', readBytes: 0, readRows: 0, statements: 0, transaction: 0 },
  )
}

type HeapStep = {
  budgetPeak: number
  classesAtPeak: number[]
  count: number
  heapPeak: number
  live: number
  replies: number
  replyBytes: number
  requestBytes: number
}

type Heaps = {
  budgetPeak: number
  heapPeak: number
  memoryAtPeak: number
  steps: Record<string, HeapStep>
}

async function heaps(inspector: Inspector): Promise<Heaps | null> {
  const values = await evaluate(inspector, 'globalThis.nanocodeHeap?.()')
  const taken = values.find((value) => typeof value === 'string')
  return typeof taken === 'string' ? (JSON.parse(taken) as Heaps) : null
}

async function settled(inspector: Inspector) {
  await evaluate(inspector, 'gc()')
  const [measured, memories] = await Promise.all([heap(inspector), wasm(inspector)])
  return { ...measured, wasm: memories }
}

function status(pid: number, field: string) {
  const text = Fs.readFileSync('/proc/' + pid + '/status', 'utf8')
  const match = new RegExp('^' + field + ':\\s+(\\d+) kB', 'm').exec(text)
  return match ? Number(match[1]) * 1024 : 0
}

function sampler(worker: Worker, sampleMs: number) {
  const samples: Sample[] = []
  const began = performance.now()
  let running = true
  const loop = (async () => {
    while (running) {
      const [measured, memories] = await Promise.all([
        heap(worker.inspector),
        wasm(worker.inspector),
      ])
      samples.push({ ...measured, at: performance.now() - began, wasm: memories })
      await sleep(sampleMs)
    }
  })()
  return async () => {
    running = false
    await loop
    return samples
  }
}

const sum = (values: readonly number[]) => values.reduce((total, value) => total + value, 0)

type Uploads = { requests: number; writeMs: number; writes: number }

type Metrics = {
  runtime?: {
    model_requests?: number
    timing?: { spans?: Record<string, { count?: number; total_ms?: number }> }
  }
}

async function uploads(worker: Worker, session: string): Promise<Uploads> {
  const response = await fetch(worker.base + '/sessions/' + session + '/metrics', {
    headers: { authorization: 'Bearer ' + token },
  }).catch(() => undefined)
  const runtime = response?.ok ? ((await response.json()) as Metrics).runtime : undefined
  const span = runtime?.timing?.spans?.['host.http_write']
  return {
    requests: runtime?.model_requests ?? 0,
    writeMs: span?.total_ms ?? 0,
    writes: span?.count ?? 0,
  }
}

function uploaded(start: Uploads, end: Uploads): Uploads {
  if (end.requests < start.requests) return end
  return {
    requests: end.requests - start.requests,
    writeMs: Math.round(end.writeMs - start.writeMs),
    writes: end.writes - start.writes,
  }
}

async function turn(
  worker: Worker,
  endpoint: Awaited<ReturnType<typeof Model.start>>,
  options: { label: string; replies: Model.Reply[]; sampleMs: number; session: string },
) {
  const pid = worker.proc.pid!
  const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json' }
  for (const deadline = Date.now() + 10_000; Date.now() < deadline; await sleep(50)) {
    const metrics = await fetch(worker.base + '/sessions/' + options.session + '/metrics', {
      headers,
    })
    const runtime = metrics.ok
      ? ((await metrics.json()) as { runtime?: { wasm_memory_bytes?: number } }).runtime
      : undefined
    if ((runtime?.wasm_memory_bytes ?? 0) <= runtimeBudget) break
  }
  const before = await settled(worker.inspector)
  await writes(worker.inspector)
  await heaps(worker.inspector)
  Fs.writeFileSync('/proc/' + pid + '/clear_refs', '5')
  const rssBefore = status(pid, 'VmRSS')
  worker.gc.count = 0
  worker.gc.peak = 0
  const uploadsBefore = await uploads(worker, options.session)
  endpoint.queue.push(...options.replies)
  const first = endpoint.requests.length
  const stopSampling = sampler(worker, options.sampleMs)
  const started = performance.now()
  const id = 'turn-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8)
  const submitted = await fetch(worker.base + '/sessions/' + options.session + '/turns', {
    body: JSON.stringify({
      claude_orchestration: 'direct',
      model,
      prompt: 'Run the scripted step ' + options.label + '.',
      provider: 'claude',
      request_id: id,
      thinking: 'high',
    }),
    headers,
    method: 'POST',
  })
  if (submitted.status !== 200 && submitted.status !== 202)
    throw new Error('submitting answered ' + submitted.status + ' ' + (await submitted.text()))
  let report: { error?: unknown; status?: string } = {}
  let uploadsSeen = uploadsBefore
  for (;;) {
    const response = await fetch(worker.base + '/sessions/' + options.session + '/turns/' + id, {
      headers,
    }).catch(() => undefined)
    if (response?.ok) report = (await response.json()) as typeof report
    const uploadsNow = await uploads(worker, options.session)
    if (uploadsNow.requests >= uploadsSeen.requests) uploadsSeen = uploadsNow
    if (
      report.status === 'completed' ||
      report.status === 'failed' ||
      report.status === 'cancelled'
    )
      break
    if (worker.proc.exitCode !== null || worker.proc.signalCode !== null) {
      report = { error: 'workerd exited\n' + worker.log().slice(-4000), status: 'crashed' }
      break
    }
    await sleep(50)
  }
  const turnMs = performance.now() - started
  const samples = await stopSampling()
  const uploadsEnd = await uploads(worker, options.session)
  const uploadsAfter = uploadsEnd.requests >= uploadsSeen.requests ? uploadsEnd : uploadsSeen
  const after = await settled(worker.inspector)
  const written = await writes(worker.inspector)
  const heap = await heaps(worker.inspector)
  const requests = endpoint.requests.slice(first)
  const left = endpoint.queue.length
  endpoint.queue.length = 0
  const peak = (pick: (sample: Sample) => number) => Math.max(0, ...samples.map(pick))
  const combined = Math.max(
    peak((sample) => sample.used + sample.backing + sum(sample.wasm)),
    after.used + after.backing + sum(after.wasm),
  )
  return {
    after: { used: after.used, wasm: sum(after.wasm), wasmList: after.wasm },
    before: { used: before.used, wasm: sum(before.wasm) },
    conversationBytes: Math.max(0, ...requests.map((request) => request.bodyBytes)),
    gc: { ...worker.gc },
    writes: written,
    heap,
    error:
      report.status === 'completed'
        ? undefined
        : JSON.stringify(report.error ?? report).slice(0, 2000),
    label: options.label,
    peak: {
      backing: peak((sample) => sample.backing),
      combined,
      embedder: peak((sample) => sample.embedder),
      headroom: isolateLimit - combined,
      total: peak((sample) => sample.total),
      used: peak((sample) => sample.used),
      wasm: Math.max(
        peak((sample) => sum(sample.wasm)),
        sum(after.wasm),
      ),
      wasmList: samples.reduce<number[]>(
        (best, sample) => (sum(sample.wasm) > sum(best) ? sample.wasm : best),
        after.wasm,
      ),
    },
    repliesLeft: left,
    requests: requests.map((request) => ({
      bodyBytes: request.bodyBytes,
      echoed: request.echoed + '/' + request.expected,
      readMs: Math.round(request.readMs),
      replied: request.replied,
      responseBytes: request.responseBytes,
      status: request.status,
    })),
    rss: { before: rssBefore, hwm: status(pid, 'VmHWM') },
    samples: samples.length,
    status: report.status ?? 'unknown',
    turnMs: Math.round(turnMs),
    uploads: uploaded(uploadsBefore, uploadsAfter),
  }
}

async function advance(
  worker: Worker,
  endpoint: Awaited<ReturnType<typeof Model.start>>,
  options: { replies: Model.Reply[]; session: string },
) {
  const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json' }
  const id = 'turn-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8)
  endpoint.queue.push(...options.replies)
  const submitted = await fetch(worker.base + '/sessions/' + options.session + '/turns', {
    body: JSON.stringify({
      claude_orchestration: 'direct',
      model,
      prompt: 'Run the next scripted step.',
      provider: 'claude',
      request_id: id,
      thinking: 'high',
    }),
    headers,
    method: 'POST',
  })
  if (submitted.status !== 200 && submitted.status !== 202)
    throw new Error('submitting answered ' + submitted.status + ' ' + (await submitted.text()))
  for (;;) {
    const response = await fetch(worker.base + '/sessions/' + options.session + '/turns/' + id, {
      headers,
    })
    const report = response.ok ? ((await response.json()) as { status?: string }) : {}
    if (report.status === 'completed') break
    if (report.status === 'failed' || report.status === 'cancelled')
      throw new Error('a turn ended ' + JSON.stringify(report).slice(0, 2000))
    await sleep(20)
  }
  endpoint.queue.length = 0
}

type Result = Awaited<ReturnType<typeof turn>> & {
  budget: string
  build: string
  scenario: string
  elapsedMs: number
}

function line(result: Result) {
  return [
    result.build.padEnd(8),
    result.budget.padEnd(6),
    result.scenario.padEnd(10),
    result.label.padEnd(24),
    result.status.padEnd(9),
    'conv ' + String(mib(result.conversationBytes)).padStart(6),
    'js ' + String(mib(result.peak.used)).padStart(6),
    'gc ' + String(mib(result.gc.peak)).padStart(6),
    'wasm ' +
      String(mib(result.before.wasm)).padStart(6) +
      ' -> ' +
      String(mib(result.peak.wasm)).padStart(6),
    'sum ' + String(mib(result.peak.combined)).padStart(6),
    'backing ' + String(mib(result.peak.backing)).padStart(6),
    'hwm ' + String(mib(result.rss.hwm)).padStart(6),
    'heap ' +
      (result.heap
        ? mib(result.heap.heapPeak) +
          '/' +
          mib(result.heap.memoryAtPeak) +
          ' budget ' +
          mib(result.heap.budgetPeak)
        : '-'),
    'write ' +
      String(mib(result.writes.largest)).padStart(5) +
      '/' +
      String(mib(result.writes.bytes)).padStart(6),
    'txn ' + String(mib(result.writes.transaction)).padStart(5),
    'io KiB w ' +
      Math.round(result.writes.bytes / 1024) +
      ' r ' +
      Math.round(result.writes.readBytes / 1024) +
      '/' +
      result.writes.readRows +
      ' rows',
    'retained js ' + String(mib(result.after.used)).padStart(6),
    'wasm [' + result.peak.wasmList.map(mib).join(' ') + ']',
    String(result.turnMs).padStart(7) + ' ms',
    'http_write ' +
      result.uploads.writes +
      '/' +
      result.uploads.requests +
      ' req ' +
      result.uploads.writeMs +
      ' ms',
    String(result.samples).padStart(5) + ' samples',
    result.requests
      .map((request) => request.status + ':' + mib(request.bodyBytes) + '>' + request.echoed)
      .join(' '),
  ].join('  ')
}

type Unit = { name: string; steps: Step[] }

type Step = { label: string; replies: Model.Reply[] } | { label: 'reopen' }

const small: Model.Reply = { kind: 'text', textBytes: 1024, thinkingBytes: 4096 }

function units(config: Config): Unit[] {
  const found: Unit[] = []
  for (const name of config.scenarios) {
    if (name === 'grow' || name === 'turns') found.push({ name, steps: [] })
    else if (name === 'thinking')
      for (const spec of config.thinking) {
        const each = Math.round((spec.megabytes * mebibyte) / spec.rounds)
        found.push({
          name: 'thinking ' + spec.megabytes + 'MBx' + spec.rounds,
          steps: [
            {
              label: 'thinking ' + spec.megabytes + 'MBx' + spec.rounds,
              replies: [
                ...Array.from(
                  { length: spec.rounds - 1 },
                  (): Model.Reply => ({
                    inputBytes: 256,
                    kind: 'tool',
                    textBytes: 0,
                    thinkingBytes: each,
                  }),
                ),
                { kind: 'text', textBytes: 1024, thinkingBytes: each },
              ],
            },
            { label: 'next turn', replies: [small] },
            { label: 'reopen' },
            { label: 'reopened turn', replies: [small] },
          ],
        })
      }
    else if (name === 'tool')
      for (const megabytes of config.tool)
        found.push({
          name: 'tool ' + megabytes + 'MB',
          steps: [
            {
              label: 'tool ' + megabytes + 'MB',
              replies: [
                {
                  inputBytes: megabytes * mebibyte,
                  kind: 'tool',
                  textBytes: 0,
                  thinkingBytes: 4096,
                },
                small,
              ],
            },
            { label: 'next turn', replies: [small] },
          ],
        })
    else throw new Error('unknown scenario ' + name)
  }
  return found
}

async function scenario(
  unit: Unit,
  build: Build,
  options: {
    budget: number | null
    config: Config
    endpoint: Awaited<ReturnType<typeof Model.start>>
    out: string
  },
) {
  const { config, endpoint } = options
  const budget = budgetName(options.budget)
  const dir = Path.join(
    options.out,
    build.name + '-' + budget + '-' + unit.name.replace(/\W+/g, '-') + '-' + Date.now(),
  )
  Fs.mkdirSync(dir, { recursive: true })
  const modules = await bundle(build, dir)
  const file = configFile(dir, modules, { budget: options.budget, url: endpoint.url })
  endpoint.reset()
  const results: Result[] = []
  const began = performance.now()
  let worker = await launch(dir, file)
  const record = async (label: string, replies: Model.Reply[]) => {
    const result: Result = {
      ...(await turn(worker, endpoint, {
        label,
        replies,
        sampleMs: config.sampleMs,
        session: 'memory',
      })),
      budget,
      build: build.name,
      elapsedMs: Math.round(performance.now() - began),
      scenario: unit.name,
    }
    results.push(result)
    console.log(line(result))
    Fs.appendFileSync(Path.join(options.out, 'turns.jsonl'), JSON.stringify(result) + '\n')
    if (result.status !== 'completed')
      throw new Error(label + ' ended ' + result.status + ': ' + result.error)
    return result
  }
  const reopen = async () => {
    await stop(worker)
    worker = await launch(dir, file)
  }
  try {
    await record('open', [small])
    for (const step of unit.steps) {
      if (!('replies' in step)) await reopen()
      else await record(step.label, step.replies)
    }
    if (unit.name === 'grow') {
      let conversation = 0
      let growth = 0
      for (const size of config.sizes) {
        while (conversation < size * mebibyte) {
          growth++
          const grown = await record('grow ' + growth, [
            {
              inputBytes: config.growInput * mebibyte,
              kind: 'tool',
              textBytes: 0,
              thinkingBytes: config.growThinking * mebibyte,
            },
            small,
          ])
          conversation = grown.conversationBytes
        }
        await record('steady ' + size + 'MB', [small])
        if (config.retry)
          await record('retry ' + size + 'MB', [{ kind: 'error', status: 529 }, small])
        await reopen()
        await record('reopen ' + size + 'MB', [small])
      }
    }
    if (unit.name === 'turns') {
      const each: Model.Reply[] = [
        {
          inputBytes: Math.round(config.turnBytes / 4),
          kind: 'tool',
          textBytes: 0,
          thinkingBytes: Math.round(config.turnBytes / 2),
        },
        { kind: 'text', textBytes: Math.round(config.turnBytes / 4), thinkingBytes: 0 },
      ]
      let done = 1
      for (const count of config.turns) {
        for (; done < count - 1; done++)
          await advance(worker, endpoint, { replies: each, session: 'memory' })
        await record('steady ' + count + ' turns', each)
        await reopen()
        await record('reopen ' + count + ' turns', [small])
        done += 2
      }
    }
  } catch (error) {
    console.log(build.name + ' ' + unit.name + ' stopped: ' + String(error).slice(0, 1500))
  } finally {
    Fs.writeFileSync(Path.join(dir, 'workerd.log'), worker.log())
    await stop(worker)
    Fs.rmSync(Path.join(dir, 'storage'), { force: true, recursive: true })
  }
  return results
}

function budgetName(budget: number | null) {
  return budget === null ? 'none' : mib(budget) + 'MiB'
}

function configFile(
  dir: string,
  modules: readonly string[],
  options: { budget: number | null; url: string },
) {
  return config(dir, modules, {
    ACCESS_TOKEN: token,
    EVENT_COALESCE_MS: '100',
    EVENT_PAGE_SIZE: '128',
    EVENT_STREAM_KEEPALIVE_MS: '5000',
    EVENT_TAIL_BYTES: '4194304',
    MODEL_AUTH: 'api_key',
    MODEL_SOCKET_LINGER_MS: '30000',
    MODEL_URL: options.url,
    ...(options.budget === null ? {} : { OBJECT_MEMORY_BUDGET_BYTES: String(options.budget) }),
    RECOVERY_BACKOFF_MS: '3600000',
    RECOVERY_DELAY_MS: '5000',
    REMOTE_MAX_FRAME_BYTES: '1048576',
    REMOTE_TIMEOUT_MS: '30000',
    RUNTIME_MEMORY_BUDGET_BYTES: String(runtimeBudget),
    ...(process.env.BENCH_LIVE ? { BENCH_LIVE: process.env.BENCH_LIVE } : {}),
    ...(process.env.BENCH_STREAM ? { BENCH_STREAM: process.env.BENCH_STREAM } : {}),
  })
}

const options = parse(process.argv.slice(2))
const out = Path.join(
  repository,
  'output',
  'bench',
  'memory',
  new Date().toISOString().replace(/[:.]/g, '-'),
)
Fs.mkdirSync(out, { recursive: true })
const endpoint = await Model.start()
const all: Result[] = []
console.log(
  'workerd ' +
    Path.basename(Path.dirname(Path.dirname(workerd))) +
    ', ' +
    Os.cpus().length +
    ' CPUs, out ' +
    out,
)
for (let round = 0; round < options.repeat; round++)
  for (const unit of units(options))
    for (const budget of options.budgets) {
      const order = round % 2 === 0 ? options.builds : [...options.builds].reverse()
      for (const build of order)
        all.push(...(await scenario(unit, build, { budget, config: options, endpoint, out })))
    }
endpoint.close()

const median = (values: readonly number[]) => {
  const sorted = [...values].sort((a, b) => a - b)
  return sorted[Math.floor((sorted.length - 1) / 2)] ?? 0
}
const name = (result: Result) => result.scenario + ' / ' + result.label + ' / ' + result.budget
const keys = [...new Set(all.filter((result) => !/^grow \d/.test(result.label)).map(name))]
const summary = keys.map((key) => ({
  builds: options.builds.map((build) => {
    const runs = all.filter((result) => result.build === build.name && name(result) === key)
    return {
      backing: mib(median(runs.map((result) => result.peak.backing))),
      build: build.name,
      combined: mib(median(runs.map((result) => result.peak.combined))),
      conversation: mib(median(runs.map((result) => result.conversationBytes))),
      heap: mib(median(runs.map((result) => Math.max(result.gc.peak, result.peak.used)))),
      runs: runs.length,
      transaction: mib(Math.max(0, ...runs.map((result) => result.writes.transaction))),
      turnMs: median(runs.map((result) => result.turnMs)),
      wasm: mib(median(runs.map((result) => result.peak.wasm))),
      write: mib(Math.max(0, ...runs.map((result) => result.writes.largest))),
    }
  }),
  key,
}))
for (const entry of summary)
  console.log(
    entry.key.padEnd(40) +
      entry.builds
        .map(
          (build) =>
            build.build +
            ' n=' +
            build.runs +
            ' heap ' +
            build.heap +
            ' wasm ' +
            build.wasm +
            ' backing ' +
            build.backing +
            ' sum ' +
            build.combined +
            ' write ' +
            build.write +
            ' txn ' +
            build.transaction +
            ' ' +
            build.turnMs +
            'ms',
        )
        .join(' | '),
  )

Fs.writeFileSync(
  Path.join(out, 'results.json'),
  JSON.stringify(
    { anomalies: endpoint.anomalies, builds: options.builds, config: options, results: all },
    null,
    1,
  ),
)
if (endpoint.anomalies.length)
  console.log('anomalies:\n' + endpoint.anomalies.slice(0, 40).join('\n'))

const refused: string[] = []
for (const [label, limit] of options.gates) {
  const gated = all.filter((result) => result.label === label)
  if (gated.length === 0) refused.push('gate ' + label + ': no step ran with this label')
  for (const result of gated) {
    const verdict = result.peak.wasm > limit ? 'FAIL' : 'ok'
    console.log(
      'gate ' +
        label +
        ' ' +
        result.build +
        ' ' +
        result.budget +
        ': wasm ' +
        mib(result.peak.wasm) +
        ' MiB of ' +
        mib(limit) +
        ' ' +
        verdict,
    )
    if (verdict === 'FAIL')
      refused.push(
        'gate ' +
          label +
          ' ' +
          result.build +
          ' ' +
          result.budget +
          ': ' +
          mib(result.peak.wasm) +
          ' MiB',
      )
  }
}
if (refused.length) {
  console.error(refused.join('\n'))
  process.exit(1)
}
