import { CommandError, type CommandContext, type CommandHandler } from '../Shell.ts'
import { FsError, type FileSystem } from '../../FileSystem.ts'
import { breathe, decode, encode, parentOf } from '../Fs.ts'
import * as Psh from '../Psh.ts'
import { mkdirs } from './files.ts'
import * as Journal from './journal.ts'
import { pip, shippedModules, sitePackages, unsupportedImport } from './pip.ts'
import * as RustPython from './rustpython.ts'
import { embeddedOverlay } from '../python/index.ts'
import * as PythonWheels from '../../PythonWheels.ts'
import type { Options as PythonOptions, Sci } from '../../Python.ts'

type Mode =
  | {
      kind: 'code' | 'stdin' | 'file' | 'module' | 'pip'
      target: string
      argv: string[]
      filename: string
    }
  | {
      kind: 'venv'
      target: string
    }

export type Host = {
  has(name: string): boolean
  run(request: {
    cwd: string
    env: Record<string, string>
    fs: FileSystem
    script: string
    signal: AbortSignal
    stdin: Uint8Array
  }): Promise<{ status: number; stderr: Uint8Array; stdout: Uint8Array }>
}

const NO_IMAGE =
  "python3 needs nanocode-ts's python.data beside python.wasm: pass it as Python's data option"

const NO_MODULE =
  "python3 needs nanocode-ts's python.wasm: this host can't load it, so pass it as Python's module option"

function join(base: string, name: string): string {
  return base === '/' ? '/' + name : base + '/' + name
}

function usage(name: string): string {
  return 'usage: ' + name + ' [-c CMD | -m MOD | FILE | -] [ARGS...]'
}

function shellQuote(word: string): string {
  return "'" + word.replaceAll("'", "'\\''") + "'"
}

async function createVenv(ctx: CommandContext, target: string): Promise<number> {
  const base = ctx.resolve(target)
  await mkdirs(ctx.fs, base + '/bin')
  const py = encode('#!/bin/sh\nexec python3 "$@"\n')
  const pipBin = encode('#!/bin/sh\nexec pip "$@"\n')
  const pytestBin = encode('#!/bin/sh\nexec python3 -m pytest "$@"\n')
  const activate = encode(
    'VIRTUAL_ENV=' +
      shellQuote(base) +
      '\nexport VIRTUAL_ENV\nPATH="$VIRTUAL_ENV/bin:$PATH"\nexport PATH\n',
  )
  for (const [name, data] of [
    ['python', py],
    ['python3', py],
    ['pip', pipBin],
    ['pip3', pipBin],
    ['pytest', pytestBin],
    ['activate', activate],
  ] as const) {
    const full = base + '/bin/' + name
    await ctx.fs.write(full, data)
    if (ctx.fs.chmod) await ctx.fs.chmod(full, 0o755).catch(() => {})
  }
  await ctx.fs.write(
    base + '/pyvenv.cfg',
    encode('home = /usr/bin\ninclude-system-site-packages = true\nversion = 3.14.0\n'),
  )
  return 0
}

async function runUvCommand(
  ctx: CommandContext,
  mode: 'uv' | 'uvx',
  runPython: CommandHandler,
  extra?: PythonOptions['packages'],
): Promise<number> {
  const args = ctx.args.slice()
  if (mode === 'uv') {
    if (args[0] === '--version' || args[0] === 'version') {
      ctx.stdout.write('uv 0.9.5 (nanocode)\n')
      return 0
    }
    if (args[0] === 'pip') {
      const rest = args.slice(1).filter((arg) => arg !== '--system')
      return pip(ctx, rest, extra)
    }
    if (args[0] === 'add') {
      const rest = args.slice(1).filter((arg) => arg !== '--system')
      return pip(ctx, ['install', ...rest], extra)
    }
    if (args[0] === 'remove') {
      const rest = args.slice(1).filter((arg) => arg !== '--system')
      return pip(ctx, ['uninstall', '-y', ...rest], extra)
    }
    if (args[0] === 'venv') {
      let target = '.venv'
      for (let i = 1; i < args.length; i++) {
        const arg = args[i]!
        if (arg === '--python' || arg === '-p' || arg === '--seed') {
          if (arg !== '--seed') i++
          continue
        }
        if (arg.startsWith('-')) continue
        target = arg
        break
      }
      return createVenv(ctx, target)
    }
    if (args[0] === 'sync') {
      let projectDir = ctx.cwd
      for (let i = 1; i < args.length; i++) {
        const arg = args[i]!
        if (arg === '--project' || arg === '--directory') projectDir = ctx.resolve(args[++i] ?? '.')
        else if (arg.startsWith('--project=')) projectDir = ctx.resolve(arg.slice(10))
        else if (arg.startsWith('--directory=')) projectDir = ctx.resolve(arg.slice(12))
      }
      const pyprojectPath = join(projectDir, 'pyproject.toml')
      const text = await ctx.fs
        .read(pyprojectPath)
        .then(decode)
        .catch(() => '')
      const reqs = PythonWheels.parsePyproject(text)
      const specs = reqs.map((req) => (req.version ? req.name + '==' + req.version : req.name))
      if (!specs.length) return 0
      return pip(ctx, ['install', '-q', ...specs])
    }
    if (args[0] !== 'run')
      throw new CommandError(
        'only uv pip, uv add, uv remove, uv venv, uv sync and uv run work here; they use pip and python3',
        2,
      )
    args.shift()
  }
  const withPkgs: string[] = []
  let workdir = ctx.cwd
  let i = 0
  while (i < args.length) {
    const a = args[i]!
    if (a === '--') {
      i++
      break
    }
    if (a === '--with' || a === '--from') {
      if (i + 1 < args.length) withPkgs.push(args[i + 1]!)
      i += 2
      continue
    }
    if (a.startsWith('--with=')) {
      withPkgs.push(a.slice(7))
      i++
      continue
    }
    if (a.startsWith('--from=')) {
      withPkgs.push(a.slice(7))
      i++
      continue
    }
    if (a === '--directory' || a === '--project') {
      if (i + 1 < args.length) workdir = ctx.resolve(args[i + 1]!)
      i += 2
      continue
    }
    if (a.startsWith('--directory=')) {
      workdir = ctx.resolve(a.slice(12))
      i++
      continue
    }
    if (a === '--python' || a === '-p' || a === '--with-requirements' || a === '-w') {
      i += 2
      continue
    }
    if (a.startsWith('-')) {
      i++
      continue
    }
    break
  }
  const missing = withPkgs.filter(
    (spec) =>
      !PythonWheels.defaultProvidedPackages.has(
        PythonWheels.normalizeName(spec.replace(/[[<>=!~;].*$/, '')),
      ),
  )
  if (missing.length) {
    const status = await pip(ctx, ['install', '-q', ...missing], extra)
    if (status !== 0) return status
  }
  const cmd = args.slice(i)
  if (!cmd.length) return 0
  const runCtx =
    workdir === ctx.cwd
      ? ctx
      : {
          ...ctx,
          cwd: workdir,
          resolve: (path: string) => (path.startsWith('/') ? path : join(workdir, path)),
        }
  if (cmd[0] === 'python' || cmd[0] === 'python3')
    return (await runPython({ ...runCtx, name: 'python3', args: cmd.slice(1) })) ?? 0
  if (cmd[0]!.endsWith('.py'))
    return (await runPython({ ...runCtx, name: 'python3', args: cmd })) ?? 0
  if (cmd[0] === 'pytest')
    return (
      (await runPython({ ...runCtx, name: 'python3', args: ['-m', 'pytest', ...cmd.slice(1)] })) ??
      0
    )
  const ran = await runCtx.exec(cmd.map(shellQuote).join(' '))
  if (ran.stdout) ctx.stdout.write(ran.stdout)
  return ran.status
}

function parse(ctx: CommandContext, args: string[]): Mode | 'help' | 'version' {
  if (ctx.name === 'pip' || ctx.name === 'pip3')
    return { kind: 'pip', target: '', argv: args, filename: '' }
  let i = 0
  for (; i < args.length; i++) {
    const arg = args[i]
    if (arg === '--') {
      i++
      break
    }
    if (!arg.startsWith('-') || arg === '-') break
    if (/^-[uBEsSIOqbdRPW]+[cm]/.test(arg)) {
      const at = arg.search(/[cm]/)
      return parse(ctx, [
        ...args.slice(0, i),
        arg.slice(0, at),
        '-' + arg.slice(at),
        ...args.slice(i + 1),
      ])
    }
    if (/^-[cm]./.test(arg))
      return parse(ctx, [...args.slice(0, i), arg.slice(0, 2), arg.slice(2), ...args.slice(i + 1)])
    if (arg === '-c' || arg === '-m') {
      const value = args[i + 1]
      if (value === undefined)
        throw new CommandError(
          'Argument expected for the ' + arg + ' option\n' + usage(ctx.name),
          2,
        )
      const rest = args.slice(i + 2)
      if (arg === '-c')
        return { kind: 'code', target: value, argv: ['-c', ...rest], filename: '<string>' }
      if (value === 'pip' || value === 'pip3')
        return { kind: 'pip', target: '', argv: rest, filename: '' }
      if (value === 'venv' || value === 'virtualenv')
        return { kind: 'venv', target: rest.find((arg) => !arg.startsWith('-')) ?? '.venv' }
      return { kind: 'module', target: value, argv: [value, ...rest], filename: value }
    }
    if (arg === '-V' || arg === '--version') return 'version'
    if (arg === '-h' || arg === '--help') return 'help'
    if (arg === '-W' || arg === '-X') {
      i++
      continue
    }
    if (/^-[uBEsSIOqbdRPW]+$/.test(arg) || /^-[WX]./.test(arg)) continue
    throw new CommandError('unsupported option ' + arg + '\n' + usage(ctx.name), 2)
  }
  const file = args[i]
  if (file === undefined || file === '-')
    return {
      kind: 'stdin',
      target: '',
      argv: [file ?? '', ...args.slice(i + 1)],
      filename: '<stdin>',
    }
  return { kind: 'file', target: '', argv: args.slice(i), filename: ctx.resolve(file) }
}

export function pythonCommands(
  options: PythonOptions = {},
  psh?: WebAssembly.Module | Promise<WebAssembly.Module>,
  host?: Host,
): Record<string, CommandHandler> {
  const maxBytes = options.maxBytes ?? 64 * 1024 * 1024
  const handler: CommandHandler = async (given) => {
    if (options.unavailable) throw new CommandError(options.unavailable, 126)
    if (given.name === 'uv') return runUvCommand(given, 'uv', handler, options.packages)
    if (given.name === 'uvx') return runUvCommand(given, 'uvx', handler, options.packages)
    if (given.name === 'pytest')
      return handler({ ...given, name: 'python3', args: ['-m', 'pytest', ...given.args] })
    const ctx = given
    const mode = parse(ctx, ctx.args.slice())
    if (mode === 'help') {
      ctx.stdout.write(
        usage(ctx.name) +
          '\nPython on nanocode-python (RustPython with compiled-in extensions); pip installs pure-Python wheels into ' +
          sitePackages +
          '\n',
      )
      return 0
    }
    if (mode !== 'version' && mode.kind === 'pip') return pip(ctx, mode.argv, options.packages)
    if (mode !== 'version' && mode.kind === 'venv') return createVenv(ctx, mode.target)
    const stdin = ctx.stdin.read()
    const sci = options.sci
    const modules = sci?.modules ?? sciModules
    const run = {
      engine: psh === undefined ? undefined : await Psh.load(await psh),
      host,
      maxBytes,
      packages: options.packages,
      stdin,
      cpuMs: options.cpuMs,
      stepsPerMs: options.stepsPerMs,
    }
    if (
      sci &&
      (sci.mode === 'all' || (mode !== 'version' && (await importsAny(ctx, mode, stdin, modules))))
    )
      return runSci(ctx, sci, run)
    const compiled = await rustModule(options)
    if (!compiled) {
      ctx.stderr.write(NO_MODULE + '\n')
      return 126
    }
    const missing = await rustImage(options, compiled)
    if (missing) {
      ctx.stderr.write(missing + '\n')
      return 126
    }
    const status = await executeRust(ctx, compiled, { ...run, sci: sci && modules })
    return status === 'sci' ? runSci(ctx, sci!, run) : status
  }
  return {
    pip: handler,
    pip3: handler,
    pytest: handler,
    python: handler,
    python3: handler,
    uv: handler,
    uvx: handler,
  }
}

async function erase(fs: FileSystem, path: string): Promise<void> {
  const stat = await fs.stat(path)
  if (stat?.kind === 'directory')
    for (const name of await fs.list(path)) await erase(fs, join(path, name))
  await fs.remove(path)
}

async function apply(fs: FileSystem, changes: RustPython.Changes): Promise<void> {
  for (const path of [...changes.deleted].sort((a, b) => b.length - a.length)) {
    await erase(fs, path).catch((error) => {
      if (!(error instanceof FsError)) throw error
    })
  }
  for (const dir of [...changes.dirs].sort()) await mkdirs(fs, dir)
  for (const [path, data] of changes.files) {
    await breathe()
    await mkdirs(fs, parentOf(path))
    await fs.write(path, data)
  }
}

function absent(missing: RustPython.Missing): string {
  const top = missing.module.split('.')[0]
  const unsupported = unsupportedImport(missing.module)
  if (sciModules.includes(top))
    return (
      'python3: ' +
      unsupported +
      '; ' +
      top +
      " runs on nanocode-ts's separate polars interpreter (python-polars.wasm), which this host doesn't offer; pass it as Python's sci option"
    )
  if (!missing.package) return unsupported ? 'python3: ' + unsupported : missing.text
  const head = 'python3: ' + missing.module + ': '
  const error = missing.text.startsWith(head)
    ? missing.text.slice(head.length).replace(/ \(this simulated shell has no [^)]*\)$/, '')
    : missing.text
  const named = /^No module named '([^']+)'/.exec(error)?.[1]
  if (unsupported && (named === undefined || named === top)) return 'python3: ' + unsupported
  if (named === undefined) return 'python3: import ' + missing.module + ' failed: ' + error
  if (named !== top && !missing.module.startsWith(named + '.'))
    return (
      "python3: No module named '" +
      named +
      "', which " +
      missing.module +
      ' imports (pip install ' +
      named.split('.')[0] +
      ' if it is a pure-Python package)'
    )
  return (
    "python3: No module named '" +
    top +
    "' (nanocode's Python ships " +
    shippedModules.join(', ') +
    '; pure-Python packages: pip install ' +
    top +
    ')'
  )
}

let compiles: boolean | undefined

function canCompile(): boolean {
  if (compiles !== undefined) return compiles
  try {
    new (WebAssembly as unknown as { Module: new (bytes: Uint8Array) => unknown }).Module(
      new Uint8Array([0, 97, 115, 109, 1, 0, 0, 0]),
    )
    compiles = true
  } catch {
    compiles = false
  }
  return compiles
}

const packagedRust: { module?: Promise<WebAssembly.Module | undefined> } = {}

const packagedPython = '../../../python.wasm'

const packagedImage = '../../../python.data'

const imageLoads = new WeakMap<WebAssembly.Module, Promise<string | undefined>>()

type Data = Uint8Array | ArrayBuffer

async function packagedData(): Promise<Data | undefined> {
  const process = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } })
    .process
  const fs = process?.getBuiltinModule?.('node:fs') as
    | { promises: { readFile(path: URL): Promise<Uint8Array> } }
    | undefined
  const meta = import.meta as { resolve?: (specifier: string) => string; url?: string }
  const url = meta.resolve
    ? new URL(meta.resolve('nanocode-ts/python.data'))
    : meta.url
      ? new URL(packagedImage, meta.url)
      : undefined
  if (!fs || !url) return undefined
  return fs.promises.readFile(url)
}

// Loads python.data once per module and isolate; a failed load is retried on the next run.
function rustImage(
  options: PythonOptions,
  module: WebAssembly.Module,
): Promise<string | undefined> {
  if (!RustPython.needsImage(module)) return Promise.resolve(undefined)
  let loading = imageLoads.get(module)
  if (!loading) {
    loading = (async () => {
      const data = await (typeof options.data === 'function'
        ? options.data()
        : (options.data ?? packagedData()))
      if (!data) return NO_IMAGE
      await RustPython.provide(module, data)
      return undefined
    })().catch(
      (error: unknown) =>
        NO_IMAGE + ': ' + (error instanceof Error ? error.message : String(error)),
    )
    imageLoads.set(module, loading)
    void loading.then((failed) => {
      if (failed) imageLoads.delete(module)
    })
  }
  return loading
}

const moduleLoads = new WeakMap<() => Promise<WebAssembly.Module>, Promise<WebAssembly.Module>>()

function loadModule(load: () => Promise<WebAssembly.Module>): Promise<WebAssembly.Module> {
  let loading = moduleLoads.get(load)
  if (!loading) {
    loading = load()
    moduleLoads.set(load, loading)
    loading.catch(() => moduleLoads.delete(load))
  }
  return loading
}

function rustModule(options: PythonOptions): Promise<WebAssembly.Module | undefined> {
  if (options.module === false) return Promise.resolve(undefined)
  if (options.module instanceof WebAssembly.Module) return Promise.resolve(options.module)
  if (options.module) return loadModule(options.module)
  packagedRust.module ??= (async () => {
    const process = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } })
      .process
    const fs = process?.getBuiltinModule?.('node:fs') as
      | { promises: { readFile(path: URL): Promise<Uint8Array> } }
      | undefined
    const meta = import.meta as { resolve?: (specifier: string) => string; url?: string }
    const url = meta.resolve
      ? new URL(meta.resolve('nanocode-ts/python.wasm'))
      : meta.url
        ? new URL(packagedPython, meta.url)
        : undefined
    if (!fs || !url || !canCompile()) return undefined
    const bytes = await fs.promises.readFile(url)
    const compile = (
      WebAssembly as unknown as { compile(bytes: Uint8Array): Promise<WebAssembly.Module> }
    ).compile
    return compile(bytes)
  })().catch(() => undefined)
  return packagedRust.module
}

const notFound = 127

type Known = {
  effects: Journal.Effects
  exited: RustPython.Exited
  key: string
  replaced: boolean
}

function changing(child: RustPython.Child): RustPython.Exited {
  return {
    status: refusedStatus,
    stderr: encode(
      program(child.argv[0] ?? '') +
        ': python3 runs this command by running the script again up to it, and the script asked for a different command each time; make the command depend only on the files and earlier commands, not on the time or random numbers\n',
    ),
    stdout: new Uint8Array(),
  }
}

function words(argv: readonly string[]): string {
  return [program(argv[0] ?? ''), ...argv.slice(1)]
    .map((word) => "'" + word.replaceAll("'", "'\\''") + "'")
    .join(' ')
}

function shellScript(argv: readonly string[]): string | undefined {
  const name = program(argv[0] ?? '')
  return (name === 'sh' || name === 'bash') && argv[1] === '-c' && argv.length === 3
    ? argv[2]
    : undefined
}

const refusedStatus = 126

const programs = ['/usr/bin/', '/bin/', '/usr/sbin/', '/sbin/']

function program(path: string): string {
  const directory = programs.find((prefix) => path.startsWith(prefix))
  const name = directory === undefined ? path : path.slice(directory.length)
  return name.includes('/') ? path : name
}

async function executeRust(
  ctx: CommandContext,
  module: WebAssembly.Module,
  options: {
    cpuMs: number | undefined
    engine: Psh.Instance | undefined
    host: Host | undefined
    maxBytes: number
    packages?: PythonOptions['packages']
    sci?: readonly string[] | undefined
    stdin: string
    stepsPerMs: number | undefined
  },
): Promise<number | 'sci'> {
  const limit = Math.min(options.maxBytes, Math.floor(ctx.limits.maxMemoryBytes / 2))
  const cpuMs = Math.min(ctx.limits.timeoutMs, options.cpuMs ?? ctx.limits.timeoutMs)
  const deadline = Date.now() + ctx.limits.timeoutMs
  const cache = ctx.fs.sync ? undefined : RustPython.layered(ctx.fs, { limits: ctx.limits })
  const journal = Journal.create(embeddedOverlay(ctx.fs.sync ?? cache!.files, options.packages), {
    bytes: ctx.limits.maxMemoryBytes,
  })
  const files = journal.files
  const engine = options.engine
  const host = options.host
  const known: Known[] = []
  let spawned = 0
  let replaced = false
  const tape: RustPython.Tape = {
    clock: [],
    clockAt: 0,
    random: [],
    randomAt: 0,
    time: [],
    timeAt: 0,
  }
  let pending:
    | {
        at: number
        child: RustPython.Child
        clock: number
        key: string
        mark: Journal.Mark
        random: number
        time: number
      }
    | undefined
  const hasExec = (child: RustPython.Child): boolean => {
    const target = child.argv[0] ?? ''
    if (!target) return false
    if (target.includes('/')) {
      const resolved = target.startsWith('/')
        ? target
        : (child.cwd === '/' ? '/' : child.cwd + '/') + target
      return files.stat(resolved)?.kind === 'file'
    }
    for (const dir of (child.env.PATH ?? '/usr/local/bin:/usr/bin:/bin').split(':')) {
      if (dir && files.stat((dir.endsWith('/') ? dir : dir + '/') + target)?.kind === 'file')
        return true
    }
    return false
  }
  const now = (child: RustPython.Child): RustPython.Exited | 'host' | FsError['code'] => {
    const name = program(child.argv[0] ?? '')
    if (!engine) return 'host'
    const fs: FileSystem = {
      list: async (path) => files.list(path),
      mkdir: async (path) => files.mkdir(path),
      read: async (path) => files.read(path),
      remove: async (path) => files.remove(path),
      rename: async (from, to) => files.rename(from, to),
      stat: async (path) => files.stat(path),
      sync: files,
      write: async (path, data, append) => files.write(path, data, append),
    }
    const ran = Psh.runNow(engine, {
      commandFs: fs,
      commands: new Map(),
      cwd: child.cwd,
      env: child.env,
      fetch: undefined,
      fs,
      identity: Psh.identity(child.env),
      kept: undefined,
      limits: {
        depth: ctx.limits.maxCallDepth,
        file: ctx.limits.maxMemoryBytes,
        fuel: ctx.limits.maxCommands,
        memory: ctx.limits.maxMemoryBytes,
        operations: ctx.limits.maxFileOperations,
        output: ctx.limits.maxOutputLength,
      },
      machine: undefined,
      script: words(child.argv) + (child.merged ? ' 2>&1' : ''),
      shellLimits: ctx.limits,
      signal: ctx.signal,
      stdin: child.stdin,
      strict: false,
      without: ['curl', 'wget'],
    })
    if (!ran) return host ? 'host' : 'EAGAIN'
    if (ran.ended === 'cancelled') return 'EINTR'
    const missing = ran.missing.length > 0 || (ran.ended === 'exited' && ran.status === notFound)
    if (
      host &&
      missing &&
      (hasExec(child) || ran.missing.some((item) => host.has(item) || host.has(program(item))))
    )
      return 'host'
    if (ran.ended === 'exited' && ran.status === notFound && ran.missing.includes(name))
      return 'ENOENT'
    if (ran.ended === 'exited')
      return { status: ran.status, stderr: ran.stderr, stdout: ran.stdout }
    return {
      status: refusedStatus,
      stderr: encode(name + ': it ran more than this shell allows\n'),
      stdout: ran.stdout,
    }
  }
  const spawn: RustPython.Spawn | undefined =
    (engine || host) &&
    ((child) => {
      if (pending) return 'EAGAIN'
      try {
        return start(child)
      } catch (error) {
        if (error instanceof FsError) return error.code
        throw error
      }
    })
  const start = (child: RustPython.Child): ReturnType<RustPython.Spawn> => {
    const at = spawned++
    const key = JSON.stringify([
      child.argv,
      child.cwd,
      child.env,
      child.merged,
      decode(child.stdin),
    ])
    const before = known[at]
    if (before?.key === key) {
      journal.replay(before.effects)
      return before.exited
    }
    if (before?.replaced) return changing(child)
    if (before) known.length = at
    const mark = journal.mark()
    const ran = now(child)
    if (typeof ran === 'object') {
      if (!cache?.missed())
        known.push({
          effects: journal.capture(journal.touched(mark)),
          exited: ran,
          key,
          replaced: false,
        })
      return ran
    }
    if (ran !== 'host') return ran
    replaced = before !== undefined
    journal.rollback(mark)
    const name = program(child.argv[0] ?? '')
    if (shellScript(child.argv) === undefined && !host!.has(name) && !hasExec(child))
      return 'ENOENT'
    if (journal.overflowed()) return 'ENOMEM'
    pending = {
      at,
      child,
      clock: tape.clockAt,
      key,
      mark,
      random: tape.randomAt,
      time: tape.timeAt,
    }
    return 'EAGAIN'
  }
  const request = (): RustPython.Request => ({
    argv: effectiveArgv,
    cwd: ctx.cwd,
    depth: ctx.limits.maxCallDepth,
    env: { ...ctx.env, PWD: ctx.cwd },
    file: limit,
    memory: ctx.limits.maxMemoryBytes,
    output: ctx.limits.maxOutputLength,
    stdin: encode(options.stdin),
    steps:
      options.stepsPerMs === undefined
        ? Number.MAX_SAFE_INTEGER
        : Math.ceil(cpuMs * options.stepsPerMs),
    timeMs: deadline - Date.now(),
  })
  const stopped = () => ctx.signal.aborted || pending !== undefined || (cache?.missed() ?? false)
  const attempt = (): Promise<RustPython.Ran> =>
    RustPython.suspends
      ? RustPython.runAsync(module, {
          files,
          fresh: known.length > 0 || retriedStdlib,
          request: request(),
          retry,
          spawn: suspended,
          stopped,
          tape,
        })
      : Promise.resolve(
          RustPython.run(module, {
            files,
            fresh: known.length > 0 || retriedStdlib,
            request: request(),
            spawn,
            stopped,
            tape,
          }),
        )
  const retry = cache
    ? async () => {
        if (!cache.missed()) return false
        await cache.fetch()
        cache.settle()
        return true
      }
    : undefined
  const hosted = async (at: number, child: RustPython.Child, key: string) => {
    const started = journal.mark()
    const script = shellScript(child.argv) ?? words(child.argv)
    const exited = await host!.run({
      cwd: child.cwd,
      env: child.env,
      fs: Journal.view(files, { retry }),
      script: child.merged ? '{ ' + script + '\n} 2>&1' : script,
      signal: ctx.signal,
      stdin: child.stdin,
    })
    const touched = journal.touched(started)
    let effects: Journal.Effects | undefined
    while (!effects)
      try {
        effects = journal.capture(touched)
      } catch (error) {
        if (!retry || !(await retry())) throw error
      }
    known.length = at
    known.push({ effects, exited, key, replaced })
    return exited
  }
  const nests = (child: RustPython.Child) =>
    child.argv.some((word) => word.includes('python')) &&
    !RustPython.fits(module, ctx.limits.maxMemoryBytes)
  const resumed = async (
    child: RustPython.Child,
    at: number,
    mark: Journal.Mark,
  ): Promise<RustPython.Exited | FsError['code']> => {
    for (;;) {
      journal.rollback(mark)
      spawned = at
      known.length = at
      pending = undefined
      await retry!()
      const ran = spawn!(child)
      if (!cache!.missed()) return onward(child, at, ran)
    }
  }
  const onward = (
    child: RustPython.Child,
    at: number,
    ran: RustPython.Exited | FsError['code'],
  ): RustPython.Exited | FsError['code'] | Promise<RustPython.Exited | FsError['code']> => {
    if (ran !== 'EAGAIN' || !pending || !host || nests(pending.child)) return ran
    const { key } = pending
    pending = undefined
    return hosted(at, child, key).catch((error: unknown) => {
      if (error instanceof FsError) return error.code
      throw error
    })
  }
  const suspended: RustPython.Suspended | undefined =
    spawn &&
    ((child) => {
      const at = spawned
      const mark = journal.mark()
      const ran = spawn(child)
      return cache?.missed() ? resumed(child, at, mark) : onward(child, at, ran)
    })
  const forceSite = ctx.env['VIRTUAL_UID'] !== undefined && ctx.env['VIRTUAL_UID'] !== '0'
  let effectiveArgv: readonly string[] =
    (forceSite ? wrapWithSitecustomize(ctx.args) : undefined) ?? ctx.args
  let retriedStdlib = forceSite && effectiveArgv !== ctx.args
  const again = () => {
    if (cache) cache.reset()
    else journal.rollback({ first: 0, changes: 0 })
    journal.clear()
    spawned = 0
    pending = undefined
    tape.clockAt = 0
    tape.randomAt = 0
    tape.timeAt = 0
    return attempt()
  }
  await cache?.probe([ctx.cwd, sitePackages])
  let ran = await attempt()
  for (;;) {
    if (cache?.missed()) {
      await cache.fetch()
      ran = await again()
      continue
    }
    if (!pending || !host || ctx.signal.aborted) break
    const { at, child, key, mark } = pending
    tape.clock.length = pending.clock
    tape.random.length = pending.random
    tape.time.length = pending.time
    journal.rollback(mark)
    await hosted(at, child, key)
    ran = await again()
  }
  if (!retriedStdlib && !ctx.signal.aborted && needsStdlibUnlock(ran)) {
    const wrapped = wrapWithSitecustomize(ctx.args)
    if (wrapped) {
      retriedStdlib = true
      effectiveArgv = wrapped
      ran = await again()
    }
  }
  const notImported =
    ran.kind === 'needs'
      ? ran.missing.map((missing) => missing.module.split('.')[0]!)
      : ran.kind === 'exited' && ran.status !== 0
        ? uncaughtImport(decode(ran.stderr))
        : []
  if (
    options.sci &&
    !ctx.signal.aborted &&
    notImported.some((name) => options.sci!.includes(name))
  ) {
    if (!cache) journal.rollback({ first: 0, changes: 0 })
    return 'sci'
  }
  if (cache) await apply(ctx.fs, cache.changes())
  if (ran.kind !== 'needs') {
    const status = RustPython.report(ctx, ran, {
      cpuMs,
      stepsPerMs: options.stepsPerMs,
    })
    for (const name of notImported)
      if (sciModules.includes(name) || unsupportedImport(name))
        ctx.stderr.write(absent({ module: name, package: false, text: '' }) + '\n')
    return status
  }
  for (const missing of ran.missing) ctx.stderr.write(absent(missing) + '\n')
  return 127
}

const stdlibShims = new Set(['ctypes', 'grp', 'mmap', 'pwd', 'resource', 'ssl'])

function needsStdlibUnlock(ran: RustPython.Ran): boolean {
  if (ran.kind === 'needs') return ran.missing.some((m) => stdlibShims.has(m.module.split('.')[0]!))
  if (ran.kind === 'exited' && ran.status !== 0) {
    const err = decode(ran.stderr)
    for (const name of stdlibShims) {
      if (err.includes("No module named '" + name + "'")) return true
    }
    if (err.includes("Pandas requires version '2.0.2' or newer of 'xlrd'")) return true
  }
  return false
}

function wrapWithSitecustomize(args: readonly string[]): string[] | undefined {
  let i = 0
  while (i < args.length) {
    const a = args[i]!
    if (a === '-c' && i + 1 < args.length) {
      const code = args[i + 1]!
      const rest = args.slice(i + 2)
      const boot = 'import sitecustomize\n' + code
      return [...args.slice(0, i), '-c', boot, ...rest]
    }
    if (a === '-m' && i + 1 < args.length) {
      const mod = args[i + 1]!
      const rest = args.slice(i + 2)
      const boot =
        "import sitecustomize, runpy, sys; sys.argv = [sys.argv[1], *sys.argv[2:]]; runpy.run_module(sys.argv[0], run_name='__main__', alter_sys=True)"
      return [...args.slice(0, i), '-c', boot, mod, ...rest]
    }
    if (a === '-' || !a.startsWith('-')) {
      if (a === '-') return undefined
      const rest = args.slice(i + 1)
      const boot =
        "import os, sitecustomize, runpy, sys; p = sys.argv[1]; sys.argv = [p, *sys.argv[2:]]; d = os.path.dirname(os.path.abspath(p)); (d not in sys.path) and sys.path.insert(0, d); runpy.run_path(p, run_name='__main__')"
      return [...args.slice(0, i), '-c', boot, a, ...rest]
    }
    if (a === '-W' || a === '-X') i += 2
    else i += 1
  }
  return undefined
}

const sciModules: readonly string[] = ['polars']

function uncaughtImport(stderr: string): string[] {
  if (
    /UserWarning: Polars binary is missing!/.test(stderr) &&
    /File "[^"]*\/polars\/[^"]+\.py", line \d+/.test(stderr)
  )
    return ['polars']

  const match = /ModuleNotFoundError: No module named '([A-Za-z_]\w*)[.']\S*\s*$/.exec(stderr)
  return match ? [match[1]!] : []
}

const importLines =
  /(?:^|;)[ \t]*(?:from[ \t]+([A-Za-z_]\w*)[\w.]*[ \t]+import\b|import[ \t]+([^\n#;]+))/gm

export function importing(source: string, modules: readonly string[]): boolean {
  for (const match of source.matchAll(importLines)) {
    const names = match[1]
      ? [match[1]]
      : match[2]!.split(',').map((part) => part.trim().split(/[\s.]/)[0]!)
    if (names.some((name) => modules.includes(name))) return true
  }
  return modules.some((name) =>
    new RegExp('(?:__import__|import_module)\\(\\s*[\'"]' + name + '(?:[\'".])').test(source),
  )
}

async function readText(fs: FileSystem, path: string): Promise<string | undefined> {
  try {
    const stat = await fs.stat(path)
    if (stat?.kind !== 'file') return undefined
    return decode(await fs.read(path))
  } catch {
    return undefined
  }
}

async function importsAny(
  ctx: CommandContext,
  mode: Mode,
  stdin: string,
  modules: readonly string[],
): Promise<boolean> {
  if (mode.kind === 'code') return importing(mode.target, modules)
  if (mode.kind === 'stdin') return importing(stdin, modules)
  if (mode.kind === 'file') return importing((await readText(ctx.fs, mode.filename)) ?? '', modules)
  if (mode.kind !== 'module') return false
  if (modules.includes(mode.target.split('.')[0]!)) return true
  const base = join(ctx.cwd, mode.target.replaceAll('.', '/'))
  const source =
    (await readText(ctx.fs, base + '.py')) ?? (await readText(ctx.fs, base + '/__main__.py'))
  return importing(source ?? '', modules)
}

const skipped = new Set(['.git', 'node_modules'])
const skippedRoot = new Set(['dev', 'proc', 'sys'])

async function gather(
  ctx: CommandContext,
  cap: number,
  stdin: string,
): Promise<{
  dirs: Set<string>
  files: Map<string, Uint8Array>
  left: number
  links: Map<string, string>
  modes: Record<string, number>
}> {
  const dirs = new Set<string>()
  const files = new Map<string, Uint8Array>()
  const links = new Map<string, string>()
  const modes: Record<string, number> = {}
  const seen = new Set<string>()
  let bytes = 0
  let left = 0
  const visit = async (rawPath: string): Promise<void> => {
    const path = rawPath.length > 1 ? rawPath.replace(/\/+$/, '') : rawPath
    if (seen.has(path)) return
    seen.add(path)
    const stat = await (ctx.fs.lstat ? ctx.fs.lstat(path) : ctx.fs.stat(path)).catch(() => null)
    if (!stat) return
    if (stat.kind === 'symlink') {
      const target = stat.target ?? (await ctx.fs.readlink?.(path).catch(() => null))
      if (target) links.set(path, target)
      return
    }
    if (stat.kind === 'directory') {
      if (path !== '/') dirs.add(path)
      const names = await ctx.fs.list(path).catch(() => [] as string[])
      for (const name of names.sort()) {
        if (skipped.has(name)) continue
        if (path === '/' && skippedRoot.has(name)) continue
        await visit(join(path, name))
      }
      return
    }
    if (stat.kind !== 'file') return
    if (bytes + stat.size > cap) {
      left++
      return
    }
    await breathe()
    const data = await ctx.fs.read(path).catch(() => undefined)
    if (!data) return
    files.set(path, data)
    bytes += data.length
    if (stat.mode !== undefined) modes[path] = stat.mode & 0o777
  }
  const sources = [...ctx.args, ...(stdin ? [stdin] : [])]
  for (const arg of ctx.args)
    if (!arg.startsWith('-') && arg !== '/') {
      const path = ctx.resolve(arg)
      const stat = await ctx.fs.stat(path).catch(() => null)
      if (!stat) continue
      await visit(path)
      if (stat.kind === 'file' && path.endsWith('.py'))
        sources.push((await readText(ctx.fs, path)) ?? '')
    }
  for (const source of sources)
    for (const match of source.matchAll(/["'](\/[^"'\n*?]+)["']/g))
      if (match[1] !== '/' && !match[1]!.startsWith('/dev/') && !match[1]!.startsWith('/proc/'))
        await visit(match[1]!.replace(/\/+$/, ''))
  if (ctx.cwd !== '/') await visit(ctx.cwd)
  await visit(sitePackages)
  await visit('/')
  return { dirs, files, left, links, modes }
}

async function runSci(
  ctx: CommandContext,
  sci: Sci,
  run: Parameters<typeof executeRust>[2],
): Promise<number> {
  if (sci.module) {
    const compiled =
      sci.module instanceof WebAssembly.Module ? sci.module : await loadModule(sci.module)
    const missing = await rustImage({ data: sci.data }, compiled)
    if (missing) {
      ctx.stderr.write(missing.replace('python.data', 'python-polars.data') + '\n')
      return 126
    }
    const status = await executeRust(ctx, compiled, { ...run, sci: undefined })
    return status === 'sci' ? 127 : status
  }
  const cap = sci.sendBytes ?? ctx.limits.maxMemoryBytes
  const { dirs, files, left, links, modes } = await gather(ctx, cap, run.stdin)
  if (left) {
    ctx.stderr.write(
      'python3: the scientific interpreter was not dispatched: ' +
        left +
        ' files exceed sendBytes=' +
        cap +
        '\n',
    )
    return 1
  }
  let result
  try {
    result = await sci.run(
      {
        argv: ctx.args,
        cwd: ctx.cwd,
        ...(dirs.size ? { dirs: [...dirs].sort() } : {}),
        env: { ...ctx.env, PWD: ctx.cwd },
        files: [...files],
        ...(links.size ? { links: [...links] } : {}),
        memory: ctx.limits.maxMemoryBytes,
        ...(Object.keys(modes).length ? { modes } : {}),
        stdin: encode(run.stdin),
        timeMs: ctx.limits.timeoutMs,
      },
      ctx.signal,
    )
  } catch (error) {
    if (ctx.signal.aborted) return 130
    ctx.stderr.write(
      'python3: the scientific interpreter failed: ' +
        (error instanceof Error ? error.message : String(error)) +
        '\n',
    )
    return 1
  }
  for (const path of [...(result.deleted ?? [])].sort((a, b) => b.length - a.length))
    await erase(ctx.fs, path).catch((error) => {
      if (!(error instanceof FsError)) throw error
    })
  for (const dir of result.dirs ?? []) {
    await mkdirs(ctx.fs, dir)
  }
  for (const [path, data] of result.files) {
    await breathe()
    await mkdirs(ctx.fs, parentOf(path))
    await ctx.fs.write(path, data)
  }
  for (const [path, target] of result.links ?? []) {
    await mkdirs(ctx.fs, parentOf(path))
    await ctx.fs.remove(path).catch(() => {})
    await ctx.fs.symlink?.(target, path)
  }
  for (const [path, mode] of Object.entries(result.modes ?? {})) {
    await ctx.fs.chmod?.(path, mode & 0o777)
  }
  ctx.stdout.write(result.stdout)
  ctx.stderr.write(result.stderr)
  return result.status
}
