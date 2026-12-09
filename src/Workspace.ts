import type * as Contracts from './Contracts.ts'

export type EscalatedHost = {
  workspace: Contracts.WorkspaceHost
  release?: () => Promise<void> | void
}

export type LazyOptions = {
  /** Zero-cold-start workspace used until escalation triggers (e.g. `Bash.workspace()`). */
  initial: Contracts.WorkspaceHost
  /** Releases the initial workspace on `close()`, if needed. */
  releaseInitial?: () => Promise<void> | void
  /** Lazily provisions or attaches the heavier workspace (e.g. a Cloudflare Container). */
  acquire: (signal?: AbortSignal) => Promise<EscalatedHost>
  /** Decides whether a `run()` call should trigger escalation. Defaults to `() => true`. */
  shouldEscalate?: (request: Contracts.ShellRun) => boolean
  /**
   * When `true` and `acquire` rejects (without abort/close), stay on `initial`
   * for the remainder of the handle's lifetime instead of failing closed.
   */
  fallbackOnError?: boolean
  /** Optional turn-level abort signal checked before and during escalation. */
  signal?: AbortSignal
}

export type LazyWorkspace = {
  readonly host: Contracts.WorkspaceHost
  readonly escalated: boolean
  readonly fellBack: boolean
  escalate(signal?: AbortSignal): Promise<Contracts.WorkspaceHost | null>
  close(): Promise<void>
}

function combineSignals(a?: AbortSignal, b?: AbortSignal): AbortSignal | undefined {
  if (a && b) return AbortSignal.any([a, b])
  return b ?? a
}

/**
 * Wraps a zero-cold-start `WorkspaceHost` (such as `nanocode-ts/bash`) so turns
 * start machine-less with a stable tool prefix and lazily escalate to a container
 * or remote sandbox on the first shell command that needs one.
 */
export function lazy(options: LazyOptions): LazyWorkspace {
  const shouldEscalate = options.shouldEscalate ?? (() => true)
  let escalatedHost: EscalatedHost | null = null
  let escalatedReleased = false
  let inFlight: Promise<Contracts.WorkspaceHost | null> | null = null
  let fellBack = false
  let closed = false

  const active = (): Contracts.WorkspaceHost => escalatedHost?.workspace ?? options.initial

  const runEscalation = async (
    callSignal?: AbortSignal,
  ): Promise<Contracts.WorkspaceHost | null> => {
    if (closed) throw new Error('Lazy workspace has already been closed.')
    const signal = combineSignals(options.signal, callSignal)
    if (signal?.aborted) throw new Error('Workspace escalation was aborted.')
    if (escalatedHost) return escalatedHost.workspace
    if (fellBack) return null
    if (inFlight) return inFlight

    const pending = (async (): Promise<Contracts.WorkspaceHost | null> => {
      let acquired: EscalatedHost
      try {
        acquired = await options.acquire(signal)
      } catch (error) {
        if (closed) throw new Error('Lazy workspace has already been closed.')
        if (signal?.aborted) throw new Error('Workspace escalation was aborted.')
        if (options.fallbackOnError === true) {
          fellBack = true
          return null
        }
        throw error
      }
      if (closed || signal?.aborted) {
        await Promise.resolve(acquired.release?.()).catch(() => undefined)
        throw new Error(
          closed ? 'Lazy workspace has already been closed.' : 'Workspace escalation was aborted.',
        )
      }
      escalatedHost = acquired
      return acquired.workspace
    })()

    inFlight = pending
    try {
      return await pending
    } finally {
      if (inFlight === pending) inFlight = null
    }
  }

  const host: Contracts.WorkspaceHost = {
    ...(options.initial.instructions !== undefined
      ? { instructions: options.initial.instructions }
      : {}),
    read: (path) => active().read(path),
    write: (path, contents) => active().write(path, contents),
    remove: (path) => active().remove(path),
    async run(request, signal) {
      if (closed) throw new Error('Lazy workspace has already been closed.')
      if (signal.aborted) throw new Error('Workspace command was aborted.')
      if (!escalatedHost && !fellBack && shouldEscalate(request)) {
        await runEscalation(signal)
      }
      return active().run(request, signal)
    },
  }

  if (options.initial.readBytes) {
    host.readBytes = (path) => {
      const current = active()
      if (!current.readBytes) throw new Error('Active workspace does not support readBytes.')
      return current.readBytes(path)
    }
  }

  if (options.initial.writeBytes) {
    host.writeBytes = (path, data, append) => {
      const current = active()
      if (!current.writeBytes) throw new Error('Active workspace does not support writeBytes.')
      return current.writeBytes(path, data, append)
    }
  }

  if (options.initial.wasm) {
    host.wasm = (request, signal) => {
      const current = active()
      if (!current.wasm) throw new Error('Active workspace does not support wasm.')
      return current.wasm(request, signal)
    }
  }

  return {
    host,
    get escalated() {
      return escalatedHost !== null
    },
    get fellBack() {
      return fellBack
    },
    escalate: (signal) => runEscalation(signal),
    async close() {
      if (closed) return
      closed = true
      if (inFlight) await inFlight.catch(() => undefined)
      if (escalatedHost && !escalatedReleased) {
        escalatedReleased = true
        await Promise.resolve(escalatedHost.release?.()).catch(() => undefined)
      }
      await Promise.resolve(options.releaseInitial?.()).catch(() => undefined)
    },
  }
}
