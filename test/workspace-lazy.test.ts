import assert from 'node:assert/strict'
import test from 'node:test'
import { type Contracts, Workspace } from '../src/index.ts'

function memoryWorkspace(tag: string): Contracts.WorkspaceHost {
  const files = new Map<string, string>()
  return {
    async read(path) {
      return files.get(path) ?? null
    },
    async write(path, contents) {
      files.set(path, contents)
    },
    async remove(path) {
      files.delete(path)
    },
    async run(request) {
      return {
        stdout: `${tag}:${request.command}`,
        stderr: '',
        exit_code: 0,
        truncated: false,
      }
    },
  }
}

test('Workspace.lazy stays on initial host until run() triggers single-flight escalation', async () => {
  let acquireCalls = 0
  let initialReleases = 0
  let escalatedReleases = 0

  const lazy = Workspace.lazy({
    initial: memoryWorkspace('wasm'),
    releaseInitial: () => {
      initialReleases += 1
    },
    async acquire() {
      acquireCalls += 1
      await new Promise((r) => setTimeout(r, 15))
      return {
        workspace: memoryWorkspace('container'),
        release: () => {
          escalatedReleases += 1
        },
      }
    },
  })

  await lazy.host.write('/workspace/note.txt', 'hello')
  assert.equal(await lazy.host.read('/workspace/note.txt'), 'hello')
  assert.equal(lazy.escalated, false)
  assert.equal(acquireCalls, 0)

  const ac = new AbortController()
  const [a, b, c] = await Promise.all([
    lazy.host.run({ command: 'git status', cwd: '/workspace', timeout_ms: 5000 }, ac.signal),
    lazy.host.run({ command: 'ls', cwd: '/workspace', timeout_ms: 5000 }, ac.signal),
    lazy.host.run({ command: 'pwd', cwd: '/workspace', timeout_ms: 5000 }, ac.signal),
  ])
  assert.equal(acquireCalls, 1)
  assert.equal(lazy.escalated, true)
  assert.equal(a.stdout, 'container:git status')
  assert.equal(b.stdout, 'container:ls')
  assert.equal(c.stdout, 'container:pwd')

  await lazy.close()
  await lazy.close()
  assert.equal(initialReleases, 1)
  assert.equal(escalatedReleases, 1)

  await assert.rejects(() => lazy.escalate(), /already been closed/)
  await assert.rejects(
    () => lazy.host.run({ command: 'echo nope', cwd: '/workspace', timeout_ms: 5000 }, ac.signal),
    /already been closed/,
  )
})

test('Workspace.lazy releases newly acquired host if closed mid-escalation', async () => {
  let unblock!: () => void
  const gate = new Promise<void>((resolve) => {
    unblock = resolve
  })
  let leakedReleases = 0

  const lazy = Workspace.lazy({
    initial: memoryWorkspace('wasm'),
    async acquire() {
      await gate
      return {
        workspace: memoryWorkspace('container'),
        release: () => {
          leakedReleases += 1
        },
      }
    },
  })

  const escalating = lazy.escalate()
  const closing = lazy.close()
  unblock()

  await assert.rejects(escalating, /already been closed/)
  await closing
  assert.equal(leakedReleases, 1)
})

test('Workspace.lazy supports explicit fail-closed and fallbackOnError policies', async () => {
  const failClosed = Workspace.lazy({
    initial: memoryWorkspace('wasm'),
    async acquire() {
      throw new Error('no sandbox available')
    },
  })
  await assert.rejects(
    () =>
      failClosed.host.run(
        { command: 'pwd', cwd: '/workspace', timeout_ms: 5000 },
        new AbortController().signal,
      ),
    /no sandbox available/,
  )
  await failClosed.close()

  const fallback = Workspace.lazy({
    initial: memoryWorkspace('wasm'),
    fallbackOnError: true,
    async acquire() {
      throw new Error('no sandbox available')
    },
  })
  const out = await fallback.host.run(
    { command: 'echo ok', cwd: '/workspace', timeout_ms: 5000 },
    new AbortController().signal,
  )
  assert.equal(out.stdout, 'wasm:echo ok')
  assert.equal(fallback.escalated, false)
  assert.equal(fallback.fellBack, true)
  await fallback.close()
})
