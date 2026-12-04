import * as Browser from './Browser.ts'
import type * as Command from './Command.ts'
import * as FileSystem from './FileSystem.ts'
import * as Js from './Js.ts'
import * as BunRuntime from './internal/Bun.ts'
import { decode, encode } from './internal/Fs.ts'
import * as Inflate from './internal/Inflate.ts'
import {
  BufferCtor,
  createCrypto,
  decodeBytes,
  encodeString,
  wrapBuffer,
} from './internal/NodeCrypto.ts'

export type Options = {
  fetch?: typeof fetch | undefined
  playwright?: boolean | undefined
}

class ExitSignal extends Error {
  readonly code: number
  constructor(code: number) {
    super('process.exit(' + code + ')')
    this.code = code
  }
}

class AssertionError extends Error {
  readonly actual: unknown
  readonly expected: unknown
  readonly operator: string
  constructor(options: {
    actual?: unknown
    expected?: unknown
    message: string
    operator?: string
  }) {
    super(options.message)
    this.name = 'AssertionError'
    this.actual = options.actual
    this.expected = options.expected
    this.operator = options.operator ?? 'assert'
  }
}

function normalizePath(path: string): string {
  return FileSystem.normalize(path.startsWith('/') ? path : '/' + path)
}

function resolvePath(cwd: string, ...segments: string[]): string {
  let cur = cwd
  for (const seg of segments) {
    if (!seg) continue
    cur = seg.startsWith('/') ? seg : cur.replace(/\/+$/, '') + '/' + seg
  }
  return normalizePath(cur)
}

function dirname(path: string): string {
  const norm = normalizePath(path)
  const idx = norm.lastIndexOf('/')
  return idx <= 0 ? '/' : norm.slice(0, idx)
}

function basename(path: string, suffix?: string): string {
  const norm = normalizePath(path)
  const base = norm === '/' ? '' : norm.slice(norm.lastIndexOf('/') + 1)
  return suffix && base.endsWith(suffix) ? base.slice(0, -suffix.length) : base
}

function extname(path: string): string {
  const base = basename(path)
  const idx = base.lastIndexOf('.')
  return idx <= 0 ? '' : base.slice(idx)
}

function deepEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true
  if (typeof a !== typeof b || a === null || b === null || typeof a !== 'object') return false
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    if (a.length !== b.length) return false
    for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false
    return true
  }
  if (a instanceof Date && b instanceof Date) return a.getTime() === b.getTime()
  if (a instanceof RegExp && b instanceof RegExp)
    return a.source === b.source && a.flags === b.flags
  if (a instanceof Map && b instanceof Map) {
    if (a.size !== b.size) return false
    for (const [k, v] of a) if (!b.has(k) || !deepEqual(v, b.get(k))) return false
    return true
  }
  if (a instanceof Set && b instanceof Set) {
    if (a.size !== b.size) return false
    for (const v of a) if (!b.has(v)) return false
    return true
  }
  if (Array.isArray(a) !== Array.isArray(b)) return false
  if (Array.isArray(a) && Array.isArray(b))
    return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]))
  const ka = Object.keys(a as Record<string, unknown>)
  const kb = Object.keys(b as Record<string, unknown>)
  if (ka.length !== kb.length) return false
  return ka.every(
    (k) =>
      Object.hasOwn(b as object, k) &&
      deepEqual((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]),
  )
}

function inspectValue(value: unknown): string {
  if (typeof value === 'string') return value
  if (value instanceof Error) return value.stack ?? value.message
  if (typeof value === 'bigint') return value.toString() + 'n'
  if (typeof value === 'symbol') return value.toString()
  if (typeof value === 'function') return '[Function' + (value.name ? ': ' + value.name : '') + ']'
  if (value instanceof Uint8Array)
    return (
      '<Buffer ' +
      Array.from(value.subarray(0, 50), (b) => b.toString(16).padStart(2, '0')).join(' ') +
      '>'
    )
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

function formatUtil(...args: unknown[]): string {
  if (!args.length) return ''
  if (typeof args[0] !== 'string') return args.map(inspectValue).join(' ')
  let idx = 1
  const head = args[0].replace(/%[sdifjoO%]/g, (spec) => {
    if (spec === '%%') return '%'
    if (idx >= args.length) return spec
    const val = args[idx++]
    if (spec === '%s') return String(val)
    if (spec === '%d' || spec === '%i') return String(Math.trunc(Number(val)))
    if (spec === '%f') return String(Number(val))
    return inspectValue(val)
  })
  const rest = args.slice(idx).map(inspectValue)
  return rest.length ? head + ' ' + rest.join(' ') : head
}

function createEventEmitterCtor() {
  type Listener = ((...args: unknown[]) => unknown) & { __once?: (...args: unknown[]) => unknown }

  class EventEmitter {
    private readonly map = new Map<string, Listener[]>()
    private max = 10

    addListener(event: string, fn: Listener): this {
      return this.on(event, fn)
    }

    emit(event: string, ...args: unknown[]): boolean {
      const list = this.map.get(event)
      if (!list || !list.length) {
        if (event === 'error')
          throw args[0] instanceof Error ? args[0] : new Error(String(args[0] ?? 'Unhandled error'))
        return false
      }
      for (const fn of list.slice()) fn.apply(this, args)
      return true
    }

    eventNames(): string[] {
      return [...this.map.keys()]
    }

    getMaxListeners(): number {
      return this.max
    }

    listenerCount(event: string): number {
      return this.map.get(event)?.length ?? 0
    }

    listeners(event: string): Listener[] {
      return (this.map.get(event) ?? []).slice()
    }

    off(event: string, fn: Listener): this {
      const list = this.map.get(event)
      if (!list) return this
      const idx = list.findIndex((item) => item === fn || item.__once === fn)
      if (idx >= 0) list.splice(idx, 1)
      if (!list.length) this.map.delete(event)
      return this
    }

    on(event: string, fn: Listener): this {
      const list = this.map.get(event) ?? []
      list.push(fn)
      this.map.set(event, list)
      return this
    }

    once(event: string, fn: Listener): this {
      const wrapper: Listener = (...args: unknown[]) => {
        this.off(event, wrapper)
        return fn.apply(this, args)
      }
      wrapper.__once = fn
      return this.on(event, wrapper)
    }

    prependListener(event: string, fn: Listener): this {
      const list = this.map.get(event) ?? []
      list.unshift(fn)
      this.map.set(event, list)
      return this
    }

    prependOnceListener(event: string, fn: Listener): this {
      const wrapper: Listener = (...args: unknown[]) => {
        this.off(event, wrapper)
        return fn.apply(this, args)
      }
      wrapper.__once = fn
      return this.prependListener(event, wrapper)
    }

    removeAllListeners(event?: string): this {
      if (event === undefined) this.map.clear()
      else this.map.delete(event)
      return this
    }

    removeListener(event: string, fn: Listener): this {
      return this.off(event, fn)
    }

    setMaxListeners(n: number): this {
      this.max = n
      return this
    }
  }

  return EventEmitter
}

async function snapshotFs(
  fs: FileSystem.FileSystem,
  roots: readonly string[],
): Promise<{ dirs: Set<string>; files: Map<string, Uint8Array> }> {
  const files = new Map<string, Uint8Array>()
  const dirs = new Set<string>(['/'])
  const visited = new Set<string>()
  const walkDir = async (dir: string): Promise<void> => {
    const norm = normalizePath(dir)
    if (visited.has(norm) || norm === '/usr' || norm === '/proc' || norm === '/dev') return
    visited.add(norm)
    const stat = await fs.stat(norm).catch(() => undefined)
    if (!stat || stat.kind !== 'directory') return
    dirs.add(norm)
    const entries = await fs.list(norm).catch(() => [])
    for (const name of entries) {
      const child = norm === '/' ? '/' + name : norm + '/' + name
      const cs = await fs.stat(child).catch(() => undefined)
      if (!cs) continue
      if (cs.kind === 'directory') await walkDir(child)
      else files.set(child, await fs.read(child))
    }
  }
  for (const root of roots) await walkDir(root)
  return { dirs, files }
}

type SyncBacking = {
  exists(path: string): boolean
  flush(): Promise<void>
  isDir(path: string): boolean
  list(path: string): string[]
  mkdir(path: string, recursive: boolean): void
  read(path: string): Uint8Array | undefined
  remove(path: string, recursive: boolean): void
  rename(from: string, to: string): void
  stat(path: string): FileSystem.FileStat | null
  write(path: string, data: Uint8Array, append?: boolean): void
}

async function createBacking(
  fs: FileSystem.FileSystem,
  roots: readonly string[],
): Promise<SyncBacking> {
  if (fs.sync) {
    const sync = fs.sync
    const ensureDir = (dir: string) => {
      const parts = normalizePath(dir).split('/').filter(Boolean)
      let cur = ''
      for (const part of parts) {
        cur += '/' + part
        if (!sync.stat(cur)) sync.mkdir(cur)
      }
    }
    const removeTree = (target: string) => {
      const st = sync.stat(target)
      if (!st) return
      if (st.kind === 'directory') {
        for (const name of sync.list(target))
          removeTree(target === '/' ? '/' + name : target + '/' + name)
      }
      sync.remove(target)
    }
    return {
      exists: (path) => sync.stat(normalizePath(path)) !== null,
      flush: async () => {},
      isDir: (path) => sync.stat(normalizePath(path))?.kind === 'directory',
      list: (path) => sync.list(normalizePath(path)).slice().sort(),
      mkdir: (path, recursive) => {
        const norm = normalizePath(path)
        if (recursive) ensureDir(norm)
        else if (!sync.stat(norm)) sync.mkdir(norm)
      },
      read: (path) => {
        const norm = normalizePath(path)
        const st = sync.stat(norm)
        if (!st || st.kind !== 'file') return undefined
        return sync.read(norm)
      },
      remove: (path, recursive) => {
        const norm = normalizePath(path)
        if (recursive) removeTree(norm)
        else if (sync.stat(norm)) sync.remove(norm)
      },
      rename: (from, to) => {
        const dst = normalizePath(to)
        ensureDir(dirname(dst))
        sync.rename(normalizePath(from), dst)
      },
      stat: (path) => sync.stat(normalizePath(path)),
      write: (path, data, append) => {
        const norm = normalizePath(path)
        ensureDir(dirname(norm))
        sync.write(norm, data, append)
      },
    }
  }

  const snap = await snapshotFs(fs, roots)
  const dirty = new Set<string>()
  const deleted = new Set<string>()
  const createdDirs = new Set<string>()

  const ensureParentDirs = (p: string) => {
    const parts = normalizePath(p).split('/').filter(Boolean)
    let cur = ''
    for (let i = 0; i < parts.length - 1; i++) {
      cur += '/' + parts[i]!
      if (!snap.dirs.has(cur)) {
        snap.dirs.add(cur)
        createdDirs.add(cur)
      }
    }
  }

  return {
    exists: (path) => {
      const norm = normalizePath(path)
      return snap.files.has(norm) || snap.dirs.has(norm)
    },
    flush: async () => {
      const mkdirp = async (dir: string) => {
        const parts = normalizePath(dir).split('/').filter(Boolean)
        let cur = ''
        for (const part of parts) {
          cur += '/' + part
          await fs.mkdir(cur).catch(() => {})
        }
      }
      for (const dir of [...createdDirs].sort((a, b) => a.length - b.length)) await mkdirp(dir)
      for (const file of dirty) {
        const data = snap.files.get(file)
        if (data) {
          await mkdirp(dirname(file))
          await fs.write(file, data)
        }
      }
      for (const file of deleted) await fs.remove(file).catch(() => {})
    },
    isDir: (path) => snap.dirs.has(normalizePath(path)),
    list: (path) => {
      const norm = normalizePath(path)
      const prefix = norm === '/' ? '/' : norm + '/'
      const names = new Set<string>()
      for (const f of snap.files.keys()) {
        if (f.startsWith(prefix)) {
          const rest = f.slice(prefix.length)
          if (rest && !rest.includes('/')) names.add(rest)
        }
      }
      for (const d of snap.dirs) {
        if (d !== norm && d.startsWith(prefix)) {
          const rest = d.slice(prefix.length)
          if (rest && !rest.includes('/')) names.add(rest)
        }
      }
      return [...names].sort()
    },
    mkdir: (path, recursive) => {
      const norm = normalizePath(path)
      if (recursive) ensureParentDirs(norm + '/_')
      snap.dirs.add(norm)
      createdDirs.add(norm)
    },
    read: (path) => snap.files.get(normalizePath(path)),
    remove: (path, recursive) => {
      const norm = normalizePath(path)
      const prefix = norm + '/'
      for (const f of Array.from(snap.files.keys())) {
        if (f === norm || (recursive && f.startsWith(prefix))) {
          snap.files.delete(f)
          dirty.delete(f)
          deleted.add(f)
        }
      }
      if (recursive) {
        for (const d of Array.from(snap.dirs))
          if (d === norm || d.startsWith(prefix)) snap.dirs.delete(d)
      }
    },
    rename: (from, to) => {
      const src = normalizePath(from)
      const dst = normalizePath(to)
      const data = snap.files.get(src)
      if (!data) throw new Error('ENOENT: ' + src)
      ensureParentDirs(dst)
      snap.files.set(dst, data)
      snap.files.delete(src)
      dirty.add(dst)
      dirty.delete(src)
      deleted.add(src)
      deleted.delete(dst)
    },
    stat: (path) => {
      const norm = normalizePath(path)
      const file = snap.files.get(norm)
      if (file) return { kind: 'file', mode: 0o644, mtime: Date.now(), size: file.byteLength }
      if (snap.dirs.has(norm)) return { kind: 'directory', mode: 0o755, mtime: Date.now(), size: 0 }
      return null
    },
    write: (path, data, append) => {
      const norm = normalizePath(path)
      ensureParentDirs(norm)
      if (append) {
        const prev = snap.files.get(norm) ?? new Uint8Array()
        const next = new Uint8Array(prev.length + data.length)
        next.set(prev)
        next.set(data, prev.length)
        snap.files.set(norm, next)
      } else {
        snap.files.set(norm, new Uint8Array(data))
      }
      dirty.add(norm)
      deleted.delete(norm)
    },
  }
}

function resolvePackageEntry(
  backing: SyncBacking,
  pkgDir: string,
  subpath: string,
  condition: 'import' | 'require',
): string | undefined {
  const pkgJsonPath = pkgDir + '/package.json'
  const raw = backing.read(pkgJsonPath)
  if (raw) {
    try {
      const pkg = JSON.parse(decode(raw)) as Record<string, unknown>
      const exportsField = pkg['exports']
      if (exportsField) {
        const target = subpath ? './' + subpath : '.'
        const pick = (entry: unknown): string | undefined => {
          if (typeof entry === 'string') return entry
          if (entry && typeof entry === 'object') {
            const rec = entry as Record<string, unknown>
            return (
              pick(rec[condition]) ??
              pick(rec['default']) ??
              pick(rec['node']) ??
              pick(rec['import']) ??
              pick(rec['require'])
            )
          }
          return undefined
        }
        if (typeof exportsField === 'string' && !subpath) {
          const hit = resolvePath(pkgDir, exportsField)
          if (backing.read(hit)) return hit
        } else if (typeof exportsField === 'object') {
          const rec = exportsField as Record<string, unknown>
          const mapped = pick(rec[target]) ?? (!subpath ? pick(rec) : undefined)
          if (mapped) {
            const hit = resolvePath(pkgDir, mapped)
            if (backing.read(hit)) return hit
          }
        }
      }
      if (!subpath) {
        const mainField =
          (condition === 'import' && typeof pkg['module'] === 'string'
            ? pkg['module']
            : undefined) ?? (typeof pkg['main'] === 'string' ? pkg['main'] : undefined)
        if (mainField) {
          const base = resolvePath(pkgDir, mainField)
          for (const cand of [
            base,
            base + '.mjs',
            base + '.js',
            base + '.cjs',
            base + '.json',
            base + '/index.js',
            base + '/index.mjs',
          ])
            if (backing.read(cand)) return cand
        }
      }
    } catch {}
  }
  const base = subpath ? resolvePath(pkgDir, subpath) : pkgDir
  for (const cand of [
    base,
    base + '.mjs',
    base + '.js',
    base + '.cjs',
    base + '.json',
    base + '/index.mjs',
    base + '/index.js',
    base + '/index.cjs',
  ])
    if (backing.read(cand)) return cand
  return undefined
}

function resolveFileSpecifier(
  backing: SyncBacking,
  specifier: string,
  fromFile: string,
  cwd: string,
  condition: 'import' | 'require',
): string | undefined {
  const fromDir = fromFile.startsWith('/') ? dirname(fromFile) : cwd
  if (specifier.startsWith('file://')) {
    const p = decodeURIComponent(specifier.slice('file://'.length))
    return backing.read(p) ? normalizePath(p) : undefined
  }
  if (specifier.startsWith('/') || specifier.startsWith('./') || specifier.startsWith('../')) {
    const resolved = specifier.startsWith('/')
      ? normalizePath(specifier)
      : resolvePath(fromDir, specifier)
    for (const cand of [
      resolved,
      resolved + '.ts',
      resolved + '.tsx',
      resolved + '.mts',
      resolved + '.cts',
      resolved + '.mjs',
      resolved + '.js',
      resolved + '.cjs',
      resolved + '.json',
      resolved + '/index.ts',
      resolved + '/index.tsx',
      resolved + '/index.mjs',
      resolved + '/index.js',
      resolved + '/index.cjs',
    ])
      if (backing.read(cand)) return cand
    if (backing.isDir(resolved)) return resolvePackageEntry(backing, resolved, '', condition)
    return undefined
  }
  const parts = specifier.split('/')
  const pkgName =
    specifier.startsWith('@') && parts.length >= 2 ? parts[0]! + '/' + parts[1]! : parts[0]!
  const subpath = specifier.slice(pkgName.length).replace(/^\/+/, '')
  let cur = fromDir
  for (;;) {
    const pkgDir = (cur === '/' ? '' : cur) + '/node_modules/' + pkgName
    if (backing.isDir(pkgDir)) {
      const hit = resolvePackageEntry(backing, pkgDir, subpath, condition)
      if (hit) return hit
    }
    const parent = dirname(cur)
    if (parent === cur) break
    cur = parent
  }
  return undefined
}

export async function run(ctx: Command.Context, options: Options = {}): Promise<number> {
  const isBun = ctx.name === 'bun'
  const args = ctx.args.slice()
  let evalCode: string | undefined
  let printResult = false
  let syntaxOnly = false
  let testMode = false
  const preload: string[] = []
  let scriptPath: string | undefined
  let scriptArgs: string[] = []
  const testFiles: string[] = []

  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!
    if (arg === '-v' || arg === '--version') {
      ctx.stdout.write(isBun ? '1.2.15\n' : 'v24.0.0\n')
      return 0
    }
    if (arg === '-c' || arg === '--check') {
      syntaxOnly = true
      continue
    }
    if (arg === '--test') {
      testMode = true
      continue
    }
    if (arg === '-r' || arg === '--require') {
      if (args[i + 1]) preload.push(args[++i]!)
      continue
    }
    if (arg === '-e' || arg === '--eval' || arg === '-p' || arg === '--print') {
      printResult = arg === '-p' || arg === '--print'
      evalCode = args[++i] ?? ''
      scriptArgs = args.slice(i + 1)
      break
    }
    if (arg.startsWith('--input-type=')) continue
    if (arg === '--input-type') {
      i++
      continue
    }
    if (arg.startsWith('-')) continue
    if (testMode) {
      testFiles.push(resolvePath(ctx.cwd, arg))
      continue
    }
    scriptPath = resolvePath(ctx.cwd, arg)
    scriptArgs = args.slice(i + 1)
    break
  }

  let currentCwd = ctx.cwd
  const scanRoots = [
    currentCwd,
    '/app',
    '/tests',
    '/logs',
    '/tmp',
    '/workspace',
    '/solution',
    '/results',
    ...(scriptPath ? [dirname(scriptPath)] : []),
    ...testFiles.map(dirname),
  ]
  const backing = await createBacking(ctx.fs, scanRoots)

  const EventEmitter = createEventEmitterCtor()
  const cryptoMod = createCrypto()

  type VirtualHandler = (req: unknown, res: unknown) => unknown
  const virtualServers = new Map<number, { host: string; handler: VirtualHandler }>()
  let nextPort = 18080

  const rawBaseFetch = options.fetch ?? ctx.fetch
  const baseFetch: typeof fetch = (input, init) =>
    !rawBaseFetch || rawBaseFetch === globalThis.fetch
      ? globalThis.fetch(input, init)
      : rawBaseFetch(input, init)

  const routedFetch: typeof fetch = async (input, init) => {
    const urlStr = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url
    try {
      const parsed = new URL(urlStr)
      const isLocal =
        parsed.hostname === 'localhost' ||
        parsed.hostname === '127.0.0.1' ||
        parsed.hostname === '0.0.0.0' ||
        parsed.hostname === '[::1]'
      const port = Number(parsed.port || (parsed.protocol === 'https:' ? 443 : 80))
      const srv = isLocal ? virtualServers.get(port) : undefined
      if (srv) {
        const method = init?.method ?? (input instanceof Request ? input.method : 'GET')
        const reqHeaders: Record<string, string> = {}
        const rawHeaders = new Headers(
          init?.headers ?? (input instanceof Request ? input.headers : undefined),
        )
        rawHeaders.forEach((v, k) => {
          reqHeaders[k.toLowerCase()] = v
        })
        const bodyBytes =
          init?.body === undefined || init?.body === null
            ? new Uint8Array()
            : typeof init.body === 'string'
              ? encode(init.body)
              : init.body instanceof Uint8Array
                ? init.body
                : new Uint8Array(await new Response(init.body).arrayBuffer())
        const req = Object.assign(new EventEmitter(), {
          headers: reqHeaders,
          httpVersion: '1.1',
          method: method.toUpperCase(),
          url: parsed.pathname + parsed.search,
        })
        const resHeaders = new Map<string, string>()
        const chunks: Uint8Array[] = []
        let statusCode = 200
        let statusMessage = 'OK'
        let ended = false
        let resolveResponse!: () => void
        const done = new Promise<void>((resolve) => {
          resolveResponse = resolve
        })
        const resEmitter = new EventEmitter()
        const res = Object.assign(resEmitter, {
          end(chunk?: string | Uint8Array) {
            if (chunk !== undefined)
              chunks.push(typeof chunk === 'string' ? encode(chunk) : new Uint8Array(chunk))
            if (!ended) {
              ended = true
              resEmitter.emit('finish')
              resolveResponse()
            }
          },
          getHeader: (name: string) => resHeaders.get(name.toLowerCase()),
          getHeaders: () => Object.fromEntries(resHeaders),
          removeHeader: (name: string) => resHeaders.delete(name.toLowerCase()),
          setHeader: (name: string, value: unknown) =>
            resHeaders.set(
              name.toLowerCase(),
              Array.isArray(value) ? value.join(', ') : String(value),
            ),
          get statusCode() {
            return statusCode
          },
          set statusCode(code: number) {
            statusCode = Number(code) || 200
          },
          get statusMessage() {
            return statusMessage
          },
          set statusMessage(msg: string) {
            statusMessage = String(msg)
          },
          write(chunk: string | Uint8Array) {
            chunks.push(typeof chunk === 'string' ? encode(chunk) : new Uint8Array(chunk))
            return true
          },
          writeHead(
            code: number,
            msgOrHeaders?: Record<string, unknown> | string,
            headers?: Record<string, unknown>,
          ) {
            statusCode = code
            const h = typeof msgOrHeaders === 'string' ? headers : msgOrHeaders
            if (typeof msgOrHeaders === 'string') statusMessage = msgOrHeaders
            if (h)
              for (const [k, v] of Object.entries(h))
                resHeaders.set(k.toLowerCase(), Array.isArray(v) ? v.join(', ') : String(v))
            return res
          },
        })
        void srv.handler(req, res)
        queueMicrotask(() => {
          if (bodyBytes.length) req.emit('data', wrapBuffer(bodyBytes))
          req.emit('end')
        })
        await done
        return new Response(BufferCtor.concat(chunks) as unknown as BodyInit, {
          headers: Object.fromEntries(resHeaders),
          status: statusCode,
          statusText: statusMessage,
        })
      }
    } catch {}
    return baseFetch(input, init)
  }

  const syncFs = {
    accessSync: (p: string) => {
      if (!backing.exists(resolvePath(currentCwd, p)))
        throw new Error('ENOENT: no such file or directory, access ' + JSON.stringify(p))
    },
    appendFileSync: (p: string, data: Uint8Array | string) => {
      const norm = resolvePath(currentCwd, p)
      backing.write(norm, typeof data === 'string' ? encode(data) : data, true)
    },
    chmodSync: () => {},
    copyFileSync: (src: string, dest: string) => {
      const data = backing.read(resolvePath(currentCwd, src))
      if (!data) throw new Error('ENOENT: ' + src)
      backing.write(resolvePath(currentCwd, dest), new Uint8Array(data))
    },
    cpSync: (src: string, dest: string, opts?: { recursive?: boolean }) => {
      const s = resolvePath(currentCwd, src)
      const d = resolvePath(currentCwd, dest)
      const copyOne = (from: string, to: string) => {
        if (backing.isDir(from)) {
          if (!opts?.recursive) throw new Error('EISDIR: ' + from)
          backing.mkdir(to, true)
          for (const name of backing.list(from))
            copyOne(
              from === '/' ? '/' + name : from + '/' + name,
              to === '/' ? '/' + name : to + '/' + name,
            )
          return
        }
        const data = backing.read(from)
        if (!data) throw new Error('ENOENT: ' + from)
        backing.write(to, new Uint8Array(data))
      }
      copyOne(s, d)
    },
    createReadStream: (p: string, opts?: { encoding?: string }) => {
      const stream = createReadable()
      const data = backing.read(resolvePath(currentCwd, p))
      queueMicrotask(() => {
        if (!data) stream.emit('error', new Error('ENOENT: ' + p))
        else {
          stream.push(
            opts?.encoding ? decodeBytes(data, opts.encoding) : wrapBuffer(new Uint8Array(data)),
          )
          stream.push(null)
        }
      })
      return stream
    },
    createWriteStream: (p: string) => {
      const target = resolvePath(currentCwd, p)
      const chunks: Uint8Array[] = []
      return createWritable({
        final() {
          backing.write(target, BufferCtor.concat(chunks))
        },
        write(chunk: Uint8Array | string) {
          chunks.push(typeof chunk === 'string' ? encode(chunk) : chunk)
        },
      })
    },
    existsSync: (p: string) => backing.exists(resolvePath(currentCwd, p)),
    lstatSync: (p: string) => syncFs.statSync(p),
    mkdirSync: (p: string, opts?: { recursive?: boolean }) => {
      backing.mkdir(resolvePath(currentCwd, p), Boolean(opts?.recursive))
    },
    mkdtempSync: (prefix: string) => {
      const dir = resolvePath(currentCwd, prefix + crypto.randomUUID().slice(0, 6))
      backing.mkdir(dir, true)
      return dir
    },
    readdirSync: (p: string, opts?: { recursive?: boolean; withFileTypes?: boolean }) => {
      const norm = resolvePath(currentCwd, p)
      const names = backing.list(norm)
      if (!opts?.withFileTypes) return names
      return names.map((name) => {
        const full = norm === '/' ? '/' + name : norm + '/' + name
        const isDir = backing.isDir(full)
        return {
          isDirectory: () => isDir,
          isFile: () => !isDir,
          isSymbolicLink: () => false,
          name,
          parentPath: norm,
          path: norm,
        }
      })
    },
    readFileSync: (p: string, encoding?: { encoding?: string } | string) => {
      const norm = resolvePath(currentCwd, p)
      const data = backing.read(norm)
      if (!data) throw new Error('ENOENT: no such file or directory, open ' + JSON.stringify(norm))
      const enc = typeof encoding === 'string' ? encoding : encoding?.encoding
      return enc ? decodeBytes(data, enc) : wrapBuffer(new Uint8Array(data))
    },
    realpathSync: (p: string) => resolvePath(currentCwd, p),
    renameSync: (from: string, to: string) => {
      backing.rename(resolvePath(currentCwd, from), resolvePath(currentCwd, to))
    },
    rmdirSync: (p: string, opts?: { recursive?: boolean }) => {
      backing.remove(resolvePath(currentCwd, p), Boolean(opts?.recursive))
    },
    rmSync: (p: string, opts?: { force?: boolean; recursive?: boolean }) => {
      const norm = resolvePath(currentCwd, p)
      if (!backing.exists(norm)) {
        if (opts?.force) return
        throw new Error('ENOENT: ' + norm)
      }
      backing.remove(norm, Boolean(opts?.recursive))
    },
    statSync: (p: string) => {
      const norm = resolvePath(currentCwd, p)
      const st = backing.stat(norm)
      if (!st) throw new Error('ENOENT: ' + norm)
      return {
        isDirectory: () => st.kind === 'directory',
        isFile: () => st.kind === 'file',
        isSymbolicLink: () => false,
        mode: st.mode,
        mtime: new Date(st.mtime),
        mtimeMs: st.mtime,
        size: st.size,
      }
    },
    unlinkSync: (p: string) => {
      backing.remove(resolvePath(currentCwd, p), false)
    },
    utimesSync: () => {},
    writeFileSync: (
      p: string,
      data: Uint8Array | string,
      opts?: { encoding?: string } | string,
    ) => {
      const enc = typeof opts === 'string' ? opts : (opts?.encoding ?? 'utf8')
      const bytes = typeof data === 'string' ? encodeString(data, enc) : new Uint8Array(data)
      backing.write(resolvePath(currentCwd, p), bytes, false)
    },
  }

  const fsPromises = {
    access: async (p: string) => syncFs.accessSync(p),
    appendFile: async (p: string, data: Uint8Array | string) => syncFs.appendFileSync(p, data),
    chmod: async () => {},
    copyFile: async (src: string, dest: string) => syncFs.copyFileSync(src, dest),
    cp: async (src: string, dest: string, opts?: { recursive?: boolean }) =>
      syncFs.cpSync(src, dest, opts),
    lstat: async (p: string) => syncFs.lstatSync(p),
    mkdir: async (p: string, opts?: { recursive?: boolean }) => syncFs.mkdirSync(p, opts),
    mkdtemp: async (prefix: string) => syncFs.mkdtempSync(prefix),
    readdir: async (p: string, opts?: { recursive?: boolean; withFileTypes?: boolean }) =>
      syncFs.readdirSync(p, opts),
    readFile: async (p: string, enc?: { encoding?: string } | string) =>
      syncFs.readFileSync(p, enc),
    realpath: async (p: string) => syncFs.realpathSync(p),
    rename: async (from: string, to: string) => syncFs.renameSync(from, to),
    rm: async (p: string, opts?: { force?: boolean; recursive?: boolean }) =>
      syncFs.rmSync(p, opts),
    rmdir: async (p: string, opts?: { recursive?: boolean }) => syncFs.rmdirSync(p, opts),
    stat: async (p: string) => syncFs.statSync(p),
    unlink: async (p: string) => syncFs.unlinkSync(p),
    writeFile: async (
      p: string,
      data: Uint8Array | string,
      opts?: { encoding?: string } | string,
    ) => syncFs.writeFileSync(p, data, opts),
  }

  const pathMod = {
    basename,
    delimiter: ':',
    dirname,
    extname,
    format: (obj: { base?: string; dir?: string; ext?: string; name?: string; root?: string }) => {
      const dir = obj.dir ?? obj.root ?? ''
      const base = obj.base ?? (obj.name ?? '') + (obj.ext ?? '')
      return dir ? (dir.endsWith('/') ? dir + base : dir + '/' + base) : base
    },
    isAbsolute: (p: string) => p.startsWith('/'),
    join: (...parts: string[]) => {
      const joined = parts.filter(Boolean).join('/')
      if (!joined) return '.'
      return joined.startsWith('/') ? normalizePath(joined) : normalizePath('/' + joined).slice(1)
    },
    normalize: (p: string) =>
      p.startsWith('/') ? normalizePath(p) : normalizePath('/' + p).slice(1) || '.',
    parse: (p: string) => {
      const base = basename(p)
      const ext = extname(p)
      return {
        base,
        dir: dirname(p),
        ext,
        name: ext ? base.slice(0, -ext.length) : base,
        root: p.startsWith('/') ? '/' : '',
      }
    },
    relative: (from: string, to: string) => {
      const a = resolvePath(currentCwd, from).split('/').filter(Boolean)
      const b = resolvePath(currentCwd, to).split('/').filter(Boolean)
      let i = 0
      while (i < a.length && i < b.length && a[i] === b[i]) i++
      return [...Array.from({ length: a.length - i }, () => '..'), ...b.slice(i)].join('/') || '.'
    },
    resolve: (...parts: string[]) => resolvePath(currentCwd, ...parts),
    sep: '/',
  }
  const fullPathMod = { ...pathMod, posix: pathMod }

  const urlMod = {
    URL,
    URLSearchParams,
    fileURLToPath: (u: URL | string) => {
      const s = typeof u === 'string' ? u : u.href
      return decodeURIComponent(s.replace(/^file:\/\//, ''))
    },
    format: (u: URL | string) => (typeof u === 'string' ? u : u.href),
    parse: (raw: string) => {
      const u = new URL(raw, 'http://localhost')
      return {
        hash: u.hash,
        host: u.host,
        hostname: u.hostname,
        href: u.href,
        path: u.pathname + u.search,
        pathname: u.pathname,
        port: u.port,
        protocol: u.protocol,
        query: u.search.slice(1),
        search: u.search,
      }
    },
    pathToFileURL: (p: string) => new URL('file://' + encodeURI(resolvePath(currentCwd, p))),
    resolve: (from: string, to: string) => new URL(to, from).href,
  }

  const assertFail = (
    msg: string,
    operator = 'fail',
    actual?: unknown,
    expected?: unknown,
  ): never => {
    throw new AssertionError({ actual, expected, message: msg, operator })
  }

  const assertFn = Object.assign(
    (val: unknown, msg?: string) => {
      if (!val) assertFail(msg ?? 'expected truthy value', 'ok', val, true)
    },
    {
      AssertionError,
      deepEqual: (a: unknown, b: unknown, msg?: string) => {
        if (!deepEqual(a, b))
          assertFail(msg ?? inspectValue(a) + ' !== ' + inspectValue(b), 'deepEqual', a, b)
      },
      deepStrictEqual: (a: unknown, b: unknown, msg?: string) => {
        if (!deepEqual(a, b))
          assertFail(msg ?? inspectValue(a) + ' !== ' + inspectValue(b), 'deepStrictEqual', a, b)
      },
      doesNotMatch: (text: string, re: RegExp, msg?: string) => {
        if (re.test(text)) assertFail(msg ?? text + ' matches ' + re, 'doesNotMatch', text, re)
      },
      doesNotReject: async (
        fnOrPromise: (() => Promise<unknown>) | Promise<unknown>,
        msg?: string,
      ) => {
        try {
          await (typeof fnOrPromise === 'function' ? fnOrPromise() : fnOrPromise)
        } catch (err) {
          assertFail(msg ?? 'unexpected rejection: ' + String(err), 'doesNotReject')
        }
      },
      doesNotThrow: (fn: () => unknown, msg?: string) => {
        try {
          fn()
        } catch (err) {
          assertFail(msg ?? 'unexpected throw: ' + String(err), 'doesNotThrow')
        }
      },
      equal: (a: unknown, b: unknown, msg?: string) => {
        if (a !== b) assertFail(msg ?? String(a) + ' !== ' + String(b), 'equal', a, b)
      },
      fail: (msg?: string) => assertFail(msg ?? 'failed', 'fail'),
      ifError: (err: unknown) => {
        if (err !== null && err !== undefined) throw err
      },
      match: (text: string, re: RegExp, msg?: string) => {
        if (!re.test(text)) assertFail(msg ?? text + ' does not match ' + re, 'match', text, re)
      },
      notDeepEqual: (a: unknown, b: unknown, msg?: string) => {
        if (deepEqual(a, b)) assertFail(msg ?? 'values are deeply equal', 'notDeepEqual', a, b)
      },
      notDeepStrictEqual: (a: unknown, b: unknown, msg?: string) => {
        if (deepEqual(a, b))
          assertFail(msg ?? 'values are deeply equal', 'notDeepStrictEqual', a, b)
      },
      notEqual: (a: unknown, b: unknown, msg?: string) => {
        if (a === b) assertFail(msg ?? String(a) + ' === ' + String(b), 'notEqual', a, b)
      },
      notStrictEqual: (a: unknown, b: unknown, msg?: string) => {
        if (Object.is(a, b))
          assertFail(msg ?? String(a) + ' === ' + String(b), 'notStrictEqual', a, b)
      },
      ok: (val: unknown, msg?: string) => {
        if (!val) assertFail(msg ?? 'expected truthy value', 'ok', val, true)
      },
      rejects: async (
        fnOrPromise: (() => Promise<unknown>) | Promise<unknown>,
        pattern?: RegExp | { message?: RegExp | string },
      ) => {
        let threw = false
        try {
          await (typeof fnOrPromise === 'function' ? fnOrPromise() : fnOrPromise)
        } catch (err) {
          threw = true
          if (pattern instanceof RegExp && !pattern.test(String(err)))
            assertFail('error did not match ' + pattern, 'rejects')
        }
        if (!threw) assertFail('expected promise to reject', 'rejects')
      },
      strictEqual: (a: unknown, b: unknown, msg?: string) => {
        if (!Object.is(a, b))
          assertFail(msg ?? String(a) + ' !== ' + String(b), 'strictEqual', a, b)
      },
      throws: (fn: () => unknown, pattern?: RegExp | (new (...a: unknown[]) => Error)) => {
        let threw = false
        try {
          fn()
        } catch (err) {
          threw = true
          if (pattern instanceof RegExp && !pattern.test(String(err)))
            assertFail('error did not match ' + pattern, 'throws')
          if (typeof pattern === 'function' && !(err instanceof pattern))
            assertFail('error was not instance of expected class', 'throws')
        }
        if (!threw) assertFail('expected function to throw', 'throws')
      },
    },
  )

  const createReadable = () => {
    const buf: unknown[] = []
    let ended = false
    const emitter = new EventEmitter()
    const stream = Object.assign(emitter, {
      [Symbol.asyncIterator]: async function* () {
        while (buf.length || !ended) {
          if (buf.length) yield buf.shift()
          else
            await new Promise<void>((resolve) => {
              const onData = () => {
                emitter.off('end', onEnd)
                resolve()
              }
              const onEnd = () => {
                emitter.off('data', onData)
                resolve()
              }
              emitter.once('data', onData)
              emitter.once('end', onEnd)
            })
        }
      },
      pipe<T extends { end?: () => unknown; write: (chunk: unknown) => unknown }>(dest: T): T {
        emitter.on('data', (chunk) => dest.write(chunk))
        emitter.on('end', () => dest.end?.())
        while (buf.length) dest.write(buf.shift())
        if (ended) dest.end?.()
        return dest
      },
      push(chunk: unknown): boolean {
        if (chunk === null) {
          ended = true
          emitter.emit('end')
          return false
        }
        buf.push(chunk)
        emitter.emit('data', chunk)
        return true
      },
      read: () => buf.shift() ?? null,
    })
    return stream
  }

  const createWritable = (
    opts: {
      final?: () => void
      write?: (chunk: Uint8Array | string) => void
    } = {},
  ) => {
    const emitter = new EventEmitter()
    return Object.assign(emitter, {
      end(chunk?: Uint8Array | string, cb?: () => void) {
        if (chunk !== undefined) opts.write?.(chunk)
        opts.final?.()
        emitter.emit('finish')
        cb?.()
      },
      write(chunk: Uint8Array | string, cb?: () => void) {
        opts.write?.(chunk)
        cb?.()
        return true
      },
    })
  }

  const ReadableCtor = Object.assign(
    function Readable() {
      return createReadable()
    },
    {
      from(iterable: Iterable<unknown> | AsyncIterable<unknown>) {
        const s = createReadable()
        queueMicrotask(async () => {
          for await (const item of iterable as AsyncIterable<unknown>) s.push(item)
          s.push(null)
        })
        return s
      },
    },
  )

  const WritableCtor = function Writable(opts?: {
    final?: () => void
    write?: (chunk: Uint8Array | string) => void
  }) {
    return createWritable(opts)
  }

  const PassThroughCtor = function PassThrough() {
    const r = createReadable()
    return Object.assign(r, {
      end(chunk?: unknown) {
        if (chunk !== undefined) r.push(chunk)
        r.push(null)
      },
      write(chunk: unknown) {
        return r.push(chunk)
      },
    })
  }

  const streamMod = {
    Duplex: PassThroughCtor,
    PassThrough: PassThroughCtor,
    Readable: ReadableCtor,
    Stream: EventEmitter,
    Transform: PassThroughCtor,
    Writable: WritableCtor,
    finished: async (s: InstanceType<typeof EventEmitter>) =>
      new Promise<void>((resolve, reject) => {
        s.once('end', () => resolve())
        s.once('finish', () => resolve())
        s.once('error', (err) => reject(err))
      }),
    pipeline: async (...streams: unknown[]) => {
      let prev = streams[0] as { pipe?: (d: unknown) => unknown }
      for (let i = 1; i < streams.length; i++) {
        const next = streams[i]
        if (typeof next === 'function') break
        prev?.pipe?.(next)
        prev = next as { pipe?: (d: unknown) => unknown }
      }
    },
  }

  const httpMod = {
    STATUS_CODES: {
      200: 'OK',
      201: 'Created',
      204: 'No Content',
      400: 'Bad Request',
      404: 'Not Found',
      500: 'Internal Server Error',
    },
    createServer(handler?: VirtualHandler) {
      let port = 0
      let host = '127.0.0.1'
      const emitter = new EventEmitter()
      const srv = Object.assign(emitter, {
        address: () => ({ address: host, family: 'IPv4', port }),
        close(cb?: () => void) {
          if (port) virtualServers.delete(port)
          emitter.emit('close')
          cb?.()
          return srv
        },
        listen(
          portOrCb?: number | (() => void),
          hostOrCb?: string | (() => void),
          cb?: () => void,
        ) {
          const p = typeof portOrCb === 'number' ? portOrCb : 0
          const h = typeof hostOrCb === 'string' ? hostOrCb : '127.0.0.1'
          const callback =
            typeof portOrCb === 'function'
              ? portOrCb
              : typeof hostOrCb === 'function'
                ? hostOrCb
                : cb
          host = h
          port = p === 0 ? nextPort++ : p
          virtualServers.set(port, {
            handler: (req, res) => {
              emitter.emit('request', req, res)
              if (handler) return handler(req, res)
              return undefined
            },
            host,
          })
          queueMicrotask(() => {
            emitter.emit('listening')
            callback?.()
          })
          return srv
        },
      })
      return srv
    },
    get(
      urlOrOpts: string | URL | Record<string, unknown>,
      optsOrCb?: Record<string, unknown> | ((res: unknown) => void),
      cb?: (res: unknown) => void,
    ) {
      const req = httpMod.request(urlOrOpts, optsOrCb, cb)
      req.end()
      return req
    },
    request(
      urlOrOpts: string | URL | Record<string, unknown>,
      optsOrCb?: Record<string, unknown> | ((res: unknown) => void),
      cb?: (res: unknown) => void,
    ) {
      const callback = typeof optsOrCb === 'function' ? optsOrCb : cb
      const opts =
        typeof optsOrCb === 'object'
          ? optsOrCb
          : typeof urlOrOpts === 'object' && !(urlOrOpts instanceof URL)
            ? urlOrOpts
            : {}
      const urlStr =
        typeof urlOrOpts === 'string'
          ? urlOrOpts
          : urlOrOpts instanceof URL
            ? urlOrOpts.href
            : 'http://' +
              String(opts['hostname'] ?? opts['host'] ?? '127.0.0.1') +
              (opts['port'] ? ':' + String(opts['port']) : '') +
              String(opts['path'] ?? '/')
      const bodyChunks: Uint8Array[] = []
      const reqEmitter = new EventEmitter()
      return Object.assign(reqEmitter, {
        end(chunk?: Uint8Array | string) {
          if (chunk !== undefined)
            bodyChunks.push(typeof chunk === 'string' ? encode(chunk) : chunk)
          const method = String(opts['method'] ?? 'GET').toUpperCase()
          const body =
            bodyChunks.length && method !== 'GET' && method !== 'HEAD'
              ? (BufferCtor.concat(bodyChunks) as unknown as BodyInit)
              : undefined
          void routedFetch(urlStr, {
            ...(body !== undefined ? { body } : {}),
            headers: (opts['headers'] as Record<string, string> | undefined) ?? {},
            method,
          }).then(
            async (resp) => {
              const bytes = new Uint8Array(await resp.arrayBuffer())
              const resStream = Object.assign(createReadable(), {
                headers: Object.fromEntries(resp.headers.entries()),
                statusCode: resp.status,
                statusMessage: resp.statusText,
              })
              callback?.(resStream)
              reqEmitter.emit('response', resStream)
              resStream.push(wrapBuffer(bytes))
              resStream.push(null)
            },
            (err) => reqEmitter.emit('error', err),
          )
        },
        write(chunk: Uint8Array | string) {
          bodyChunks.push(typeof chunk === 'string' ? encode(chunk) : chunk)
          return true
        },
      })
    },
  }

  const childProcessMod = {
    exec: (
      cmd: string,
      optsOrCb?:
        | Record<string, unknown>
        | ((err: Error | null, stdout: string, stderr: string) => void),
      cb?: (err: Error | null, stdout: string, stderr: string) => void,
    ) => {
      const callback = typeof optsOrCb === 'function' ? optsOrCb : cb
      const emitter = new EventEmitter()
      void ctx.exec(cmd).then(
        (res) => {
          const err =
            res.status === 0
              ? null
              : Object.assign(new Error('Command failed: ' + cmd), { code: res.status })
          callback?.(err, res.stdout, '')
          emitter.emit('exit', res.status)
          emitter.emit('close', res.status)
        },
        (err) => {
          callback?.(err instanceof Error ? err : new Error(String(err)), '', '')
          emitter.emit('error', err)
        },
      )
      return emitter
    },
    execFile: (
      file: string,
      fileArgs?: string[] | ((err: Error | null, stdout: string, stderr: string) => void),
      optsOrCb?:
        | Record<string, unknown>
        | ((err: Error | null, stdout: string, stderr: string) => void),
      cb?: (err: Error | null, stdout: string, stderr: string) => void,
    ) => {
      const realArgs = Array.isArray(fileArgs) ? fileArgs : []
      const callback =
        typeof fileArgs === 'function' ? fileArgs : typeof optsOrCb === 'function' ? optsOrCb : cb
      const quoted = [file, ...realArgs]
        .map((w) => "'" + w.replaceAll("'", "'\\''") + "'")
        .join(' ')
      return childProcessMod.exec(quoted, callback)
    },
    spawn: (file: string, spawnArgs: string[] = []) => {
      const emitter = new EventEmitter()
      const stdout = createReadable()
      const stderr = createReadable()
      const quoted = [file, ...spawnArgs]
        .map((w) => "'" + w.replaceAll("'", "'\\''") + "'")
        .join(' ')
      void ctx.exec(quoted).then(
        (res) => {
          if (res.stdout) stdout.push(wrapBuffer(encode(res.stdout)))
          stdout.push(null)
          stderr.push(null)
          emitter.emit('exit', res.status)
          emitter.emit('close', res.status)
        },
        (err) => emitter.emit('error', err),
      )
      return Object.assign(emitter, { pid: 100, stderr, stdout })
    },
  }

  const gunzipBytes = (data: Uint8Array): Uint8Array => {
    if (data.length < 18 || data[0] !== 0x1f || data[1] !== 0x8b)
      throw new Error('incorrect header check')
    const flags = data[3]!
    let off = 10
    if (flags & 4) {
      const len = data[off]! | (data[off + 1]! << 8)
      off += 2 + len
    }
    if (flags & 8) {
      while (off < data.length && data[off] !== 0) off++
      off++
    }
    if (flags & 16) {
      while (off < data.length && data[off] !== 0) off++
      off++
    }
    if (flags & 2) off += 2
    const isize = new DataView(data.buffer, data.byteOffset, data.byteLength).getUint32(
      data.length - 4,
      true,
    )
    return Inflate.inflate(data, off, isize).data
  }

  const zlibMod = {
    deflate: (input: Uint8Array | string, cb: (err: Error | null, res?: Uint8Array) => void) => {
      const data = typeof input === 'string' ? encode(input) : input
      const stream = new Response(data as unknown as BodyInit).body!.pipeThrough(
        new CompressionStream('deflate') as unknown as TransformStream<Uint8Array, Uint8Array>,
      )
      void new Response(stream).arrayBuffer().then(
        (ab) => cb(null, wrapBuffer(new Uint8Array(ab))),
        (err) => cb(err instanceof Error ? err : new Error(String(err))),
      )
    },
    gunzip: (input: Uint8Array | string, cb: (err: Error | null, res?: Uint8Array) => void) => {
      const data = typeof input === 'string' ? encode(input) : input
      try {
        cb(null, wrapBuffer(gunzipBytes(data)))
      } catch (err) {
        cb(err instanceof Error ? err : new Error(String(err)))
      }
    },
    gunzipSync: (input: Uint8Array | string) =>
      wrapBuffer(gunzipBytes(typeof input === 'string' ? encode(input) : input)),
    gzip: (input: Uint8Array | string, cb: (err: Error | null, res?: Uint8Array) => void) => {
      const data = typeof input === 'string' ? encode(input) : input
      const stream = new Response(data as unknown as BodyInit).body!.pipeThrough(
        new CompressionStream('gzip') as unknown as TransformStream<Uint8Array, Uint8Array>,
      )
      void new Response(stream).arrayBuffer().then(
        (ab) => cb(null, wrapBuffer(new Uint8Array(ab))),
        (err) => cb(err instanceof Error ? err : new Error(String(err))),
      )
    },
    inflate: (input: Uint8Array | string, cb: (err: Error | null, res?: Uint8Array) => void) => {
      const data = typeof input === 'string' ? encode(input) : input
      try {
        const stream = new Response(data as unknown as BodyInit).body!.pipeThrough(
          new DecompressionStream('deflate') as unknown as TransformStream<Uint8Array, Uint8Array>,
        )
        void new Response(stream).arrayBuffer().then(
          (ab) => cb(null, wrapBuffer(new Uint8Array(ab))),
          (err) => cb(err instanceof Error ? err : new Error(String(err))),
        )
      } catch (err) {
        cb(err instanceof Error ? err : new Error(String(err)))
      }
    },
    inflateSync: (input: Uint8Array | string, size?: number) => {
      const data = typeof input === 'string' ? encode(input) : input
      return wrapBuffer(Inflate.zlib(data, 0, size ?? data.length).data)
    },
  }

  const utilMod = {
    TextDecoder,
    TextEncoder,
    callbackify:
      (fn: (...a: unknown[]) => Promise<unknown>) =>
      (...args: unknown[]) => {
        const cb = args.pop() as (err: unknown, val?: unknown) => void
        fn(...args).then(
          (val) => cb(null, val),
          (err) => cb(err),
        )
      },
    deprecate: <T>(fn: T) => fn,
    format: formatUtil,
    inherits: (ctor: { prototype: object }, superCtor: { prototype: object }) => {
      Object.setPrototypeOf(ctor.prototype, superCtor.prototype)
    },
    inspect: inspectValue,
    isDeepStrictEqual: deepEqual,
    promisify:
      (fn: (...a: unknown[]) => unknown) =>
      (...args: unknown[]) =>
        new Promise((resolve, reject) => {
          fn(...args, (err: unknown, ...res: unknown[]) => {
            if (err) reject(err)
            else resolve(res.length <= 1 ? res[0] : res)
          })
        }),
    types: {
      isArrayBuffer: (v: unknown) => v instanceof ArrayBuffer,
      isDate: (v: unknown) => v instanceof Date,
      isMap: (v: unknown) => v instanceof Map,
      isPromise: (v: unknown) => v instanceof Promise,
      isRegExp: (v: unknown) => v instanceof RegExp,
      isSet: (v: unknown) => v instanceof Set,
      isTypedArray: (v: unknown) => ArrayBuffer.isView(v) && !(v instanceof DataView),
      isUint8Array: (v: unknown) => v instanceof Uint8Array,
    },
  }

  const querystringMod = {
    escape: encodeURIComponent,
    parse: (str: string) => {
      const out: Record<string, string | string[]> = {}
      for (const [k, v] of new URLSearchParams(str)) {
        const prev = out[k]
        if (prev === undefined) out[k] = v
        else if (Array.isArray(prev)) prev.push(v)
        else out[k] = [prev, v]
      }
      return out
    },
    stringify: (obj: Record<string, unknown>) => {
      const params = new URLSearchParams()
      for (const [k, v] of Object.entries(obj ?? {})) {
        if (Array.isArray(v)) for (const item of v) params.append(k, String(item))
        else if (v !== undefined) params.set(k, String(v))
      }
      return params.toString()
    },
    unescape: decodeURIComponent,
  }

  const timersMod = {
    clearImmediate: clearTimeout,
    clearInterval,
    clearTimeout,
    setImmediate: (fn: (...a: unknown[]) => unknown, ...a: unknown[]) =>
      setTimeout(() => fn(...a), 0),
    setInterval,
    setTimeout,
  }

  const timersPromisesMod = {
    setImmediate: async <T = undefined>(value?: T) => value,
    setTimeout: async <T = undefined>(ms = 0, value?: T) => {
      await new Promise((resolve) => setTimeout(resolve, Math.min(ms, 5_000)))
      return value
    },
  }

  type TestCase = { fn: () => Promise<void> | void; name: string }
  const registeredTests: TestCase[] = []
  let suitePrefix = ''

  const registerTest = (name: string, fnOrOpts: unknown, maybeFn?: unknown) => {
    const fn = (typeof fnOrOpts === 'function' ? fnOrOpts : maybeFn) as
      | (() => Promise<void> | void)
      | undefined
    if (fn) registeredTests.push({ fn, name: suitePrefix ? suitePrefix + ' > ' + name : name })
  }

  const registerSuite = (name: string, fn: () => void) => {
    const prev = suitePrefix
    suitePrefix = prev ? prev + ' > ' + name : name
    try {
      fn()
    } finally {
      suitePrefix = prev
    }
  }

  const testMod = Object.assign(registerTest, {
    after: () => {},
    afterEach: () => {},
    before: () => {},
    beforeEach: () => {},
    describe: registerSuite,
    it: registerTest,
    suite: registerSuite,
    test: registerTest,
  })

  const overlayFs: FileSystem.FileSystem = {
    ...ctx.fs,
    read: async (p: string) => {
      const norm = resolvePath(currentCwd, p)
      const hit = backing.read(norm)
      return hit ? new Uint8Array(hit) : ctx.fs.read(norm)
    },
    write: async (p: string, data: Uint8Array) => {
      backing.write(resolvePath(currentCwd, p), data, false)
    },
  }

  const playwrightMod = Browser.createPlaywright({
    fetch: routedFetch,
    fs: overlayFs,
  })

  const osMod = {
    EOL: '\n',
    arch: () => 'x64',
    cpus: () => [{ model: 'Virtual CPU', speed: 2400 }],
    endianness: () => 'LE',
    freemem: () => 512 * 1024 * 1024,
    homedir: () => ctx.env['HOME'] ?? '/home/user',
    hostname: () => 'localhost',
    networkInterfaces: () => ({}),
    platform: () => 'linux',
    release: () => '6.1.0',
    tmpdir: () => ctx.env['TMPDIR'] ?? '/tmp',
    totalmem: () => 1024 * 1024 * 1024,
    type: () => 'Linux',
    userInfo: () => ({
      gid: 0,
      homedir: ctx.env['HOME'] ?? '/home/user',
      shell: '/bin/bash',
      uid: 0,
      username: ctx.env['USER'] ?? 'user',
    }),
  }

  const processEmitter = new EventEmitter()
  let processExitCode: number | undefined
  const startedAt = Date.now()
  const processObj = Object.assign(processEmitter, {
    arch: 'x64',
    argv: [isBun ? 'bun' : 'node', scriptPath ?? '-e', ...scriptArgs],
    argv0: isBun ? 'bun' : 'node',
    chdir: (dir: string) => {
      const next = resolvePath(currentCwd, dir)
      if (!backing.isDir(next)) throw new Error('ENOENT: no such directory ' + next)
      currentCwd = next
    },
    cwd: () => currentCwd,
    env: { ...ctx.env },
    execPath: '/usr/local/bin/node',
    exit: (code?: number) => {
      throw new ExitSignal(code ?? processExitCode ?? 0)
    },
    get exitCode() {
      return processExitCode
    },
    set exitCode(v: number | undefined) {
      processExitCode = v
    },
    hrtime: Object.assign(
      (prev?: [number, number]): [number, number] => {
        const ms = performance.now()
        const sec = Math.floor(ms / 1000)
        const ns = Math.floor((ms % 1000) * 1e6)
        if (!prev) return [sec, ns]
        let ds = sec - prev[0]
        let dn = ns - prev[1]
        if (dn < 0) {
          ds--
          dn += 1e9
        }
        return [ds, dn]
      },
      { bigint: () => BigInt(Math.floor(performance.now() * 1e6)) },
    ),
    memoryUsage: () => ({
      arrayBuffers: 0,
      external: 0,
      heapTotal: 16 * 1024 * 1024,
      heapUsed: 8 * 1024 * 1024,
      rss: 32 * 1024 * 1024,
    }),
    nextTick: (fn: (...a: unknown[]) => unknown, ...a: unknown[]) => queueMicrotask(() => fn(...a)),
    pid: 1,
    platform: 'linux',
    ppid: 0,
    stderr: {
      write: (s: string | Uint8Array) => {
        ctx.stderr.write(typeof s === 'string' ? s : decode(s))
        return true
      },
    },
    stdin: {
      isTTY: false,
      on: () => {},
    },
    stdout: {
      write: (s: string | Uint8Array) => {
        ctx.stdout.write(typeof s === 'string' ? s : decode(s))
        return true
      },
    },
    uptime: () => (Date.now() - startedAt) / 1000,
    version: 'v24.0.0',
    versions: { node: '24.0.0', v8: '13.6.0' },
  })

  const consoleObj = {
    assert: (cond: unknown, ...a: unknown[]) => {
      if (!cond)
        ctx.stderr.write('Assertion failed' + (a.length ? ': ' + formatUtil(...a) : '') + '\n')
    },
    debug: (...a: unknown[]) => ctx.stdout.write(formatUtil(...a) + '\n'),
    dir: (obj: unknown) => ctx.stdout.write(inspectValue(obj) + '\n'),
    error: (...a: unknown[]) => ctx.stderr.write(formatUtil(...a) + '\n'),
    info: (...a: unknown[]) => ctx.stdout.write(formatUtil(...a) + '\n'),
    log: (...a: unknown[]) => ctx.stdout.write(formatUtil(...a) + '\n'),
    warn: (...a: unknown[]) => ctx.stderr.write(formatUtil(...a) + '\n'),
  }

  const builtins: Record<string, Record<string, unknown>> = {}
  const registerBuiltin = (name: string, mod: Record<string, unknown>) => {
    builtins[name] = mod
    if (!name.startsWith('node:')) builtins['node:' + name] = mod
  }

  registerBuiltin('assert', Object.assign({ ...assertFn, default: assertFn }))
  registerBuiltin('assert/strict', Object.assign({ ...assertFn, default: assertFn }))
  registerBuiltin('buffer', { Buffer: BufferCtor, default: { Buffer: BufferCtor } })
  registerBuiltin('child_process', { ...childProcessMod, default: childProcessMod })
  registerBuiltin('crypto', { ...cryptoMod, default: cryptoMod })
  registerBuiltin('events', {
    EventEmitter,
    default: EventEmitter,
    once: (emitter: InstanceType<typeof EventEmitter>, event: string) =>
      new Promise((resolve) => emitter.once(event, (...a: unknown[]) => resolve(a))),
  })
  registerBuiltin('fs', { ...syncFs, default: syncFs, promises: fsPromises })
  registerBuiltin('fs/promises', { ...fsPromises, default: fsPromises })
  registerBuiltin('http', { ...httpMod, default: httpMod })
  registerBuiltin('https', { ...httpMod, default: httpMod })
  registerBuiltin('os', { ...osMod, default: osMod })
  registerBuiltin('path', { ...fullPathMod, default: fullPathMod })
  registerBuiltin('path/posix', { ...fullPathMod, default: fullPathMod })
  registerBuiltin('process', { ...processObj, default: processObj })
  registerBuiltin('querystring', { ...querystringMod, default: querystringMod })
  registerBuiltin('stream', { ...streamMod, default: streamMod })
  registerBuiltin('stream/promises', {
    default: { finished: streamMod.finished, pipeline: streamMod.pipeline },
    finished: streamMod.finished,
    pipeline: streamMod.pipeline,
  })
  registerBuiltin('test', { ...testMod, default: testMod })
  registerBuiltin('timers', { ...timersMod, default: timersMod })
  registerBuiltin('timers/promises', { ...timersPromisesMod, default: timersPromisesMod })
  registerBuiltin('url', { ...urlMod, default: urlMod })
  registerBuiltin('util', { ...utilMod, default: utilMod })
  registerBuiltin('zlib', { ...zlibMod, default: zlibMod })
  if (options.playwright !== false) {
    builtins['playwright'] = { ...playwrightMod, default: playwrightMod }
    builtins['playwright-core'] = { ...playwrightMod, default: playwrightMod }
  }

  const moduleCache = new Map<string, Record<string, unknown>>()

  const makeRequire = (fromFile: string) => {
    const req = Object.assign(
      (specifier: string): unknown => {
        const mod = loadModuleSync(specifier, fromFile)
        return Object.hasOwn(mod, 'default') && Object.keys(mod).length === 1
          ? mod['default']
          : (mod['default'] ?? mod)
      },
      {
        resolve: (specifier: string): string => {
          if (Object.hasOwn(builtins, specifier)) return specifier
          const hit = resolveFileSpecifier(backing, specifier, fromFile, currentCwd, 'require')
          if (!hit) throw new Error('Cannot find module ' + JSON.stringify(specifier))
          return hit
        },
      },
    )
    return req
  }

  const moduleApi = {
    builtinModules: Object.keys(builtins)
      .filter((k) => !k.startsWith('node:') && k !== 'playwright' && k !== 'playwright-core')
      .sort(),
    createRequire: (from: string | URL) =>
      makeRequire(
        typeof from === 'string' && from.startsWith('file://')
          ? urlMod.fileURLToPath(from)
          : typeof from === 'string'
            ? from
            : urlMod.fileURLToPath(from),
      ),
    isBuiltin: (name: string) => Object.hasOwn(builtins, name),
  }
  registerBuiltin('module', { ...moduleApi, default: moduleApi })

  class BunCryptoHasher {
    private readonly inner: ReturnType<typeof cryptoMod.createHash>
    constructor(algorithm: string) {
      this.inner = cryptoMod.createHash(algorithm)
    }
    digest(encoding?: string) {
      return this.inner.digest(encoding)
    }
    update(data: Uint8Array | string) {
      this.inner.update(data)
      return this
    }
  }

  const bunObj = {
    CryptoHasher: BunCryptoHasher,
    argv: processObj.argv,
    build: (buildOptions: BunRuntime.build.Options) =>
      BunRuntime.build(buildOptions, { backing, cwd: currentCwd }),
    file: (target: string) => {
      const resolved = resolvePath(currentCwd, target)
      return {
        arrayBuffer: async () => {
          const data = backing.read(resolved)
          if (!data) throw new Error('ENOENT: ' + resolved)
          return data.slice().buffer
        },
        bytes: async () => {
          const data = backing.read(resolved)
          if (!data) throw new Error('ENOENT: ' + resolved)
          return new Uint8Array(data)
        },
        exists: async () => backing.exists(resolved),
        json: async () => {
          const data = backing.read(resolved)
          if (!data) throw new Error('ENOENT: ' + resolved)
          return JSON.parse(decode(data))
        },
        get size() {
          return backing.stat(resolved)?.size ?? 0
        },
        text: async () => {
          const data = backing.read(resolved)
          if (!data) throw new Error('ENOENT: ' + resolved)
          return decode(data)
        },
      }
    },
    version: '1.2.15',
    write: async (
      target: string,
      data: ArrayBuffer | Uint8Array | string | { bytes(): Promise<Uint8Array> },
    ) => {
      const resolved = resolvePath(currentCwd, target)
      const bytes =
        typeof data === 'string'
          ? encode(data)
          : data instanceof Uint8Array
            ? new Uint8Array(data)
            : data instanceof ArrayBuffer
              ? new Uint8Array(data)
              : await data.bytes()
      backing.write(resolved, bytes, false)
      return bytes.byteLength
    },
  }

  const maybeStrip = (filePath: string, source: string): string =>
    /\.(?:tsx?|mts|cts)$/.test(filePath) ? BunRuntime.stripTypeScript(source) : source

  const baseGlobals = (
    filename: string,
    modObj?: { exports: unknown },
  ): Record<string, unknown> => ({
    Bun: bunObj,
    Buffer: BufferCtor,
    __dirname: filename.startsWith('/') ? dirname(filename) : currentCwd,
    __filename: filename,
    clearImmediate: timersMod.clearImmediate,
    console: consoleObj,
    exports: modObj ? modObj.exports : {},
    fetch: routedFetch,
    global: undefined,
    module: modObj ?? { exports: {} },
    process: processObj,
    require: makeRequire(filename),
    setImmediate: timersMod.setImmediate,
  })

  const loadModuleSync: Js.SyncModuleLoader = (specifier, from) => {
    if (Object.hasOwn(builtins, specifier)) return builtins[specifier]!
    const hit = resolveFileSpecifier(backing, specifier, from, currentCwd, 'require')
    if (!hit) throw new Error('Cannot find module ' + JSON.stringify(specifier))
    const cached = moduleCache.get(hit)
    if (cached) return cached
    const text = decode(backing.read(hit)!)
    if (hit.endsWith('.json')) {
      const parsed = JSON.parse(text) as unknown
      const out = { default: parsed }
      moduleCache.set(hit, out)
      return out
    }
    const modObj: { exports: unknown } = { exports: {} }
    const ran = Js.executeSync(maybeStrip(hit, text), {
      filename: hit,
      globals: baseGlobals(hit, modObj),
      importMeta: { dirname: dirname(hit), filename: hit, url: 'file://' + encodeURI(hit) },
      loadModuleSync,
    })
    const exportsMap =
      Object.keys(ran.exports).length > 0
        ? ran.exports
        : modObj.exports && typeof modObj.exports === 'object'
          ? { ...(modObj.exports as Record<string, unknown>), default: modObj.exports }
          : { default: modObj.exports }
    moduleCache.set(hit, exportsMap)
    return exportsMap
  }

  const loadModule: Js.ModuleLoader = async (specifier, from) => {
    if (Object.hasOwn(builtins, specifier)) return builtins[specifier]!
    const hit = resolveFileSpecifier(backing, specifier, from, currentCwd, 'import')
    if (!hit) throw new Error('Cannot find module ' + JSON.stringify(specifier))
    const cached = moduleCache.get(hit)
    if (cached) return cached
    const text = decode(backing.read(hit)!)
    if (hit.endsWith('.json')) {
      const parsed = JSON.parse(text) as unknown
      const out = { default: parsed }
      moduleCache.set(hit, out)
      return out
    }
    const modObj: { exports: unknown } = { exports: {} }
    const ran = await Js.execute(maybeStrip(hit, text), {
      filename: hit,
      globals: baseGlobals(hit, modObj),
      importMeta: { dirname: dirname(hit), filename: hit, url: 'file://' + encodeURI(hit) },
      loadModule,
      loadModuleSync,
    })
    const exportsMap =
      Object.keys(ran.exports).length > 0
        ? ran.exports
        : modObj.exports && typeof modObj.exports === 'object'
          ? { ...(modObj.exports as Record<string, unknown>), default: modObj.exports }
          : { default: modObj.exports }
    moduleCache.set(hit, exportsMap)
    return exportsMap
  }

  let exitCode = 0
  try {
    for (const spec of preload) await loadModule(spec, currentCwd + '/<preload>')
    if (testMode) {
      const targets = testFiles.length
        ? testFiles
        : backing
            .list(currentCwd)
            .filter((name) => /\.(?:test|spec)\.(?:m|c)?js$/.test(name))
            .map((name) => resolvePath(currentCwd, name))
      for (const file of targets) {
        const data = backing.read(file)
        if (!data) continue
        await Js.execute(decode(data), {
          filename: file,
          globals: baseGlobals(file),
          importMeta: { dirname: dirname(file), filename: file, url: 'file://' + encodeURI(file) },
          loadModule,
          loadModuleSync,
        })
      }
    } else {
      if (evalCode === undefined && !scriptPath) {
        const stdin = ctx.stdin.read()
        if (!stdin.trim()) return 0
        evalCode = stdin
      }
      if (evalCode === undefined && !backing.read(scriptPath!)) {
        ctx.stderr.write((isBun ? 'bun' : 'node') + ': cannot find module ' + scriptPath + '\n')
        return 1
      }
      const rawCode = evalCode ?? decode(backing.read(scriptPath!)!)
      const code =
        evalCode !== undefined
          ? isBun
            ? BunRuntime.stripTypeScript(rawCode)
            : rawCode
          : maybeStrip(scriptPath!, rawCode)
      if (syntaxOnly) {
        Js.checkSyntax(code)
        return 0
      }
      const filename = scriptPath ?? '<eval>'
      const ran = await Js.execute(code, {
        filename,
        globals: baseGlobals(filename),
        importMeta: {
          dirname: filename.startsWith('/') ? dirname(filename) : currentCwd,
          filename,
          url: filename.startsWith('/') ? 'file://' + encodeURI(filename) : filename,
        },
        loadModule,
        loadModuleSync,
      })
      if (printResult) ctx.stdout.write(inspectValue(ran.value) + '\n')
    }
    if (registeredTests.length) {
      let passed = 0
      let failed = 0
      for (const tc of registeredTests) {
        try {
          await tc.fn()
          passed++
          ctx.stdout.write('ok - ' + tc.name + '\n')
        } catch (err) {
          failed++
          ctx.stdout.write(
            'not ok - ' +
              tc.name +
              ': ' +
              (err instanceof Error ? err.message : String(err)) +
              '\n',
          )
        }
      }
      ctx.stdout.write('# pass ' + passed + '\n# fail ' + failed + '\n')
      if (failed > 0) exitCode = 1
    }
    if (exitCode === 0 && processExitCode !== undefined) exitCode = processExitCode
  } catch (error) {
    if (error instanceof ExitSignal) {
      exitCode = error.code
    } else {
      ctx.stderr.write(
        (error instanceof Error ? (error.stack ?? error.message) : String(error)) + '\n',
      )
      exitCode = 1
    }
  } finally {
    virtualServers.clear()
    await backing.flush()
  }
  return exitCode
}

export function commands(options: Options = {}): Record<string, Command.Handler> {
  const nodeHandler: Command.Handler = (ctx) => run(ctx, options)

  const bunHandler: Command.Handler = async (ctx) => {
    const args = ctx.args.slice()
    if (!args.length || args[0] === '--version' || args[0] === '-v') {
      ctx.stdout.write('1.2.15\n')
      return 0
    }
    if (args[0] === 'run') {
      const target = args[1]
      if (!target) {
        ctx.stderr.write('bun run: missing script or file\n')
        return 1
      }
      const pkgPath = resolvePath(ctx.cwd, 'package.json')
      const pkgBytes = await ctx.fs.read(pkgPath).catch(() => undefined)
      if (pkgBytes) {
        try {
          const pkg = JSON.parse(decode(pkgBytes)) as { scripts?: Record<string, string> }
          const script = pkg.scripts?.[target]
          if (typeof script === 'string') {
            const extra = args
              .slice(2)
              .map((w) => "'" + w.replaceAll("'", "'\\''") + "'")
              .join(' ')
            const ran = await ctx.exec(extra ? script + ' ' + extra : script)
            if (ran.stdout) ctx.stdout.write(ran.stdout)
            return ran.status
          }
        } catch {}
      }
      return run({ ...ctx, args: args.slice(1), name: 'bun' }, options)
    }
    return run({ ...ctx, name: 'bun' }, options)
  }

  const npxHandler: Command.Handler = async (ctx) => {
    const args = ctx.args.filter((a) => a !== '-y' && a !== '--yes')
    const bin = args[0]
    if (!bin) return 0
    if (bin === 'node' || bin === 'nodejs') return run({ ...ctx, args: args.slice(1) }, options)
    if (bin === 'playwright') {
      if (args[1] === '--version' || args[1] === '-V') {
        ctx.stdout.write('Version 1.52.0 (virtual workspace)\n')
        return 0
      }
      if (args[1] === 'install') return 0
      return 0
    }
    const localBin = resolvePath(ctx.cwd, 'node_modules/.bin/' + bin)
    const stat = await ctx.fs.stat(localBin).catch(() => null)
    if (stat?.kind === 'file') return run({ ...ctx, args: [localBin, ...args.slice(1)] }, options)
    ctx.stderr.write('npx: command not available in virtual workspace: ' + bin + '\n')
    return 127
  }

  const playwrightHandler: Command.Handler = (ctx) => {
    if (ctx.args[0] === '--version' || ctx.args[0] === '-V') {
      ctx.stdout.write('Version 1.52.0 (virtual workspace)\n')
      return Promise.resolve(0)
    }
    if (ctx.args[0] === 'install') return Promise.resolve(0)
    ctx.stderr.write('playwright: use the Python or Node playwright API in this workspace\n')
    return Promise.resolve(0)
  }

  return {
    bun: bunHandler,
    node: nodeHandler,
    nodejs: nodeHandler,
    npx: npxHandler,
    ...(options.playwright !== false ? { playwright: playwrightHandler } : {}),
  }
}
