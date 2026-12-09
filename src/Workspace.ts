import type * as Contracts from './Contracts.ts'

export type EscalatedHost = {
  release?: () => Promise<void> | void
  workspace: Contracts.WorkspaceHost
}

export type LazyOptions = {
  acquire: (signal?: AbortSignal) => Promise<EscalatedHost>
  fallbackOnError?: boolean
  initial: Contracts.WorkspaceHost
  releaseInitial?: () => Promise<void> | void
  shouldEscalate?: (request: Contracts.ShellRun) => boolean
  signal?: AbortSignal
}

export type LazyWorkspace = {
  close(): Promise<void>
  escalate(signal?: AbortSignal): Promise<Contracts.WorkspaceHost | null>
  readonly escalated: boolean
  readonly fellBack: boolean
  readonly host: Contracts.WorkspaceHost
}

type LiveState =
  | { kind: 'acquiring'; pending: Promise<Contracts.WorkspaceHost | null> }
  | { kind: 'fallback' }
  | { kind: 'initial' }
  | { acquired: EscalatedHost; kind: 'ready' }

type State = LiveState | { done: Promise<void>; kind: 'closed'; previous: LiveState }

function wait<T>(pending: Promise<T>, signal: AbortSignal): Promise<T> {
  signal.throwIfAborted()

  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason)
    signal.addEventListener('abort', abort, { once: true })
    pending.then(
      (value) => {
        signal.removeEventListener('abort', abort)
        if (signal.aborted) reject(signal.reason)
        else resolve(value)
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort)
        reject(error)
      },
    )
  })
}

export function lazy(options: LazyOptions): LazyWorkspace {
  const controller = new AbortController()
  const lifetime = options.signal
    ? AbortSignal.any([controller.signal, options.signal])
    : controller.signal
  const operations = new Set<Promise<unknown>>()
  const shouldEscalate = options.shouldEscalate ?? (() => true)
  let state: State = { kind: 'initial' }

  const check = () => {
    if (state.kind === 'closed') throw new Error('Lazy workspace has already been closed.')
    lifetime.throwIfAborted()
  }

  const combined = (signal?: AbortSignal) =>
    signal ? AbortSignal.any([lifetime, signal]) : lifetime

  const acquire = (): Promise<Contracts.WorkspaceHost | null> => {
    check()
    if (state.kind === 'ready') return Promise.resolve(state.acquired.workspace)
    if (state.kind === 'fallback') return Promise.resolve(null)
    if (state.kind === 'acquiring') return state.pending

    const draining = Promise.allSettled(operations)
    const pending = Promise.resolve().then(async () => {
      try {
        await draining
        lifetime.throwIfAborted()

        let acquired: EscalatedHost
        try {
          acquired = await options.acquire(lifetime)
        } catch (error) {
          lifetime.throwIfAborted()
          if (!options.fallbackOnError) throw error
          state = { kind: 'fallback' }
          return null
        }

        try {
          lifetime.throwIfAborted()
          for (const capability of ['readBytes', 'writeBytes', 'wasm'] as const) {
            if (options.initial[capability] && !acquired.workspace[capability]) {
              throw new Error(`Acquired workspace does not support ${capability}.`)
            }
          }
        } catch (error) {
          try {
            await acquired.release?.()
          } catch (releaseError) {
            throw new AggregateError([error, releaseError], 'Workspace acquisition cleanup failed.')
          }
          throw error
        }

        state = { acquired, kind: 'ready' }
        return acquired.workspace
      } catch (error) {
        if (state.kind === 'acquiring') state = { kind: 'initial' }
        throw error
      }
    })
    state = { kind: 'acquiring', pending }
    return pending
  }

  const use = async <T>(
    operation: (workspace: Contracts.WorkspaceHost) => Promise<T>,
    signal = lifetime,
  ): Promise<T> => {
    check()
    signal.throwIfAborted()
    if (state.kind === 'acquiring') await wait(state.pending, signal)
    check()
    signal.throwIfAborted()

    const workspace = state.kind === 'ready' ? state.acquired.workspace : options.initial
    const pending = Promise.resolve().then(() => {
      check()
      signal.throwIfAborted()
      return operation(workspace)
    })
    operations.add(pending)
    try {
      return await pending
    } finally {
      operations.delete(pending)
    }
  }

  const host: Contracts.WorkspaceHost = {
    ...(options.initial.instructions !== undefined
      ? { instructions: options.initial.instructions }
      : {}),
    read: (path) => use((workspace) => workspace.read(path)),
    remove: (path) => use((workspace) => workspace.remove(path)),
    async run(request, signal) {
      const commandSignal = combined(signal)
      check()
      commandSignal.throwIfAborted()
      if (state.kind === 'initial' && shouldEscalate(request)) {
        await wait(acquire(), commandSignal)
      }
      return use((workspace) => workspace.run(request, commandSignal), commandSignal)
    },
    write: (path, contents) => use((workspace) => workspace.write(path, contents)),
  }

  if (options.initial.readBytes) {
    host.readBytes = (path) =>
      use((workspace) => {
        if (!workspace.readBytes) throw new Error('Active workspace does not support readBytes.')
        return workspace.readBytes(path)
      })
  }

  if (options.initial.wasm) {
    host.wasm = (request, signal) => {
      const commandSignal = combined(signal)
      return use((workspace) => {
        if (!workspace.wasm) throw new Error('Active workspace does not support wasm.')
        return workspace.wasm(request, commandSignal)
      }, commandSignal)
    }
  }

  if (options.initial.writeBytes) {
    host.writeBytes = (path, data, append) =>
      use((workspace) => {
        if (!workspace.writeBytes) throw new Error('Active workspace does not support writeBytes.')
        return workspace.writeBytes(path, data, append)
      })
  }

  return {
    close() {
      if (state.kind === 'closed') return state.done

      const previous = state
      const draining = Promise.allSettled(operations)
      const done = Promise.resolve().then(async () => {
        const errors: unknown[] = []
        if (previous.kind === 'acquiring') {
          try {
            await previous.pending
          } catch (error) {
            if (error !== lifetime.reason) errors.push(error)
          }
        }
        await draining

        if (previous.kind === 'ready') {
          try {
            await previous.acquired.release?.()
          } catch (error) {
            errors.push(error)
          }
        }
        try {
          await options.releaseInitial?.()
        } catch (error) {
          errors.push(error)
        }
        if (errors.length) throw new AggregateError(errors, 'Workspace cleanup failed.')
      })
      state = { done, kind: 'closed', previous }
      controller.abort(new Error('Lazy workspace has already been closed.'))
      return done
    },
    async escalate(signal) {
      const callerSignal = combined(signal)
      check()
      callerSignal.throwIfAborted()
      return wait(acquire(), callerSignal)
    },
    get escalated() {
      return (state.kind === 'closed' ? state.previous : state).kind === 'ready'
    },
    get fellBack() {
      return (state.kind === 'closed' ? state.previous : state).kind === 'fallback'
    },
    host,
  }
}
