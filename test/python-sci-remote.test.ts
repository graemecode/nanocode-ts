import assert from 'node:assert/strict'
import { describe, test } from 'node:test'
import { Bash, MemoryFileSystem, PythonSci } from '../src/bash/index.ts'
import type { SciRequest, SciResult } from '../src/bash/Python.ts'

describe('PythonSci remote workspace sync and fetch binding', () => {
  test('gather sends empty dirs, /tests dir args, stdin paths, modes, and symlinks, and applies returned dirs/files/modes', async () => {
    const fs = MemoryFileSystem.create()
    await fs.mkdir('/app')
    await fs.mkdir('/output')
    await fs.mkdir('/tests')
    await fs.mkdir('/tests/baseline')
    await fs.write('/tests/baseline/types.py', new TextEncoder().encode('VALUE = 42\n'))
    await fs.chmod('/tests/baseline/types.py', 0o600)
    await fs.mkdir('/usr')
    await fs.mkdir('/usr/local')
    await fs.mkdir('/usr/local/bin')
    await fs.write('/usr/local/bin/helper', new TextEncoder().encode('#!/bin/sh\necho hi\n'))
    await fs.chmod('/usr/local/bin/helper', 0o755)
    await fs.symlink('/tests/baseline/types.py', '/app/types_link.py')

    let seen: SciRequest | undefined
    const bash = await Bash.create({
      cwd: '/app',
      fs,
      python: {
        module: false,
        sci: {
          mode: 'all',
          run: async (request): Promise<SciResult> => {
            seen = request
            return {
              kind: 'exited',
              status: 0,
              stdout: 'ok\n',
              stderr: '',
              dirs: ['/logs/verifier/empty'],
              files: [['/logs/verifier/reward.txt', new TextEncoder().encode('1\n')]],
              modes: { '/logs/verifier/reward.txt': 0o644 },
              deleted: [],
            }
          },
        },
      },
    })

    const res = await bash.exec(
      "python3 - /tests <<'PY'\nopen('/tests/baseline/types.py').read()\nPY",
    )
    assert.equal(res.exitCode, 0, res.stderr)
    assert.equal(res.stdout, 'ok\n')
    assert.ok(seen, 'sci.run should be called')
    assert.ok(seen.dirs?.includes('/output'), 'empty /output dir should be sent')
    assert.ok(seen.dirs?.includes('/tests/baseline'), '/tests/baseline dir should be sent')
    const fileMap = new Map(seen.files)
    assert.equal(new TextDecoder().decode(fileMap.get('/tests/baseline/types.py')), 'VALUE = 42\n')
    assert.equal(seen.modes?.['/tests/baseline/types.py'], 0o600)
    assert.equal(seen.modes?.['/usr/local/bin/helper'], 0o755)
    assert.deepEqual(seen.links, [['/app/types_link.py', '/tests/baseline/types.py']])
    assert.equal((await fs.stat('/logs/verifier/empty'))?.kind, 'directory')
    assert.equal(new TextDecoder().decode(await fs.read('/logs/verifier/reward.txt')), '1\n')
    assert.equal(((await fs.stat('/logs/verifier/reward.txt'))?.mode ?? 0) & 0o777, 0o644)
  })

  test('pack and unpack preserve dirs, modes, and links', () => {
    const raw = PythonSci.pack(
      {
        argv: ['-c', 'pass'],
        cwd: '/app',
        dirs: ['/app', '/output'],
        env: {},
        links: [['/app/link', '/tests/a.py']],
        memory: 1024,
        modes: { '/tests/a.py': 0o755 },
        stdin: '',
        timeMs: 1000,
      },
      [['/tests/a.py', new TextEncoder().encode('x = 1')]],
    )
    const { header, files } = PythonSci.unpack<{
      dirs?: string[]
      links?: [string, string][]
      modes?: Record<string, number>
    }>(raw)
    assert.deepEqual(header.dirs, ['/app', '/output'])
    assert.deepEqual(header.links, [['/app/link', '/tests/a.py']])
    assert.deepEqual(header.modes, { '/tests/a.py': 0o755 })
    assert.equal(files.length, 1)
  })

  test('Bash.create wraps fetch so strict this-checking fetch never throws Illegal invocation', async () => {
    let called = false
    const strictFetch = function (this: unknown, _input: RequestInfo | URL): Promise<Response> {
      if (this !== undefined && this !== globalThis) {
        throw new TypeError('Illegal invocation: function called with incorrect this reference')
      }
      called = true
      return Promise.resolve(new Response('hello-from-fetch', { status: 200 }))
    } as typeof fetch

    const bash = await Bash.create({ fetch: strictFetch })
    const res = await bash.exec('curl -fsS https://example.com/test')
    assert.equal(res.exitCode, 0, res.stderr)
    assert.equal(res.stdout, 'hello-from-fetch')
    assert.equal(called, true)
  })
})
