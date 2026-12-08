import * as assert from 'node:assert/strict'
import * as Bash from '../../src/bash/Bash.ts'
import * as SqlFileSystem from '../../src/bash/SqlFileSystem.ts'
import * as App from '../../src/cloudflare/internal/AppEntry.ts'
import * as Lease from '../../src/cloudflare/internal/Lease.ts'
import * as Remote from '../../src/Remote.ts'
import type * as Contracts from '../../src/Contracts.ts'
import {
  Rng,
  SimDurableObjectState,
  SimSqlStorage,
  SimWebSocket,
  runtimeRegistry,
  yieldTicks,
} from './sim.ts'
import { actorContext, wrapDoActor } from './sim.ts'
import type { SeamResult } from './seam1-lease.ts'

type ModelEntry =
  | { kind: 'dir'; mode: number }
  | { kind: 'file'; data: Uint8Array; mode: number }
  | { kind: 'link'; target: string }

function makeSqlHost(
  storage: SimSqlStorage,
  opts: { maxTxBytes?: number; failNext?: () => Error | undefined } = {},
): Contracts.SqlHost {
  let spSeq = 0
  return {
    value_limit: 8192,
    async transaction(_db, _label, statements, access) {
      const err = opts.failNext?.()
      if (err) throw err
      if (opts.maxTxBytes !== undefined && access === 'write') {
        let txBytes = 0
        for (const stmt of statements) {
          for (let i = 1; i < stmt.length; i++) {
            const v = stmt[i]
            if (v instanceof ArrayBuffer) txBytes += v.byteLength
            else if (ArrayBuffer.isView(v)) txBytes += v.byteLength
          }
        }
        assert.ok(
          txBytes <= opts.maxTxBytes,
          'SQL write transaction exceeded budget: ' + txBytes + ' > ' + opts.maxTxBytes,
        )
      }
      const sp = 'fs_sp_' + ++spSeq
      storage.db.exec('SAVEPOINT ' + sp)
      try {
        const results: Contracts.SqlValue[][][] = []
        for (const stmt of statements) {
          const [query, ...params] = stmt
          const cursor = storage.exec(query, ...params)
          results.push([...cursor.raw()] as Contracts.SqlValue[][])
        }
        storage.db.exec('RELEASE SAVEPOINT ' + sp)
        return results
      } catch (error) {
        try {
          storage.db.exec('ROLLBACK TO SAVEPOINT ' + sp)
          storage.db.exec('RELEASE SAVEPOINT ' + sp)
        } catch {}
        throw error
      }
    },
  }
}

export async function runSeam6(seed: number): Promise<SeamResult> {
  const rng = new Rng(seed)
  let ops = 0
  let modelEntries = 0

  const sqlStorage = new SimSqlStorage()
  try {
    let failCount = 1
    const host = makeSqlHost(sqlStorage, {
      failNext: () => {
        if (failCount > 0) {
          failCount--
          return new Error('transient SQL failure on first schema init')
        }
        return undefined
      },
    })
    const fs = SqlFileSystem.create(host, { scope: 'owner' })
    await assert.rejects(fs.mkdir('/dir'), /transient SQL failure/)
    await fs.mkdir('/dir')
    assert.equal((await fs.stat('/dir'))?.kind, 'directory')
    ops += 2

    const model = new Map<string, ModelEntry>()
    model.set('/', { kind: 'dir', mode: 0o755 })
    model.set('/dir', { kind: 'dir', mode: 0o755 })

    const names = ['a', 'b', 'c', 'd', 'e']
    let injectNextCrash = false
    const crashHost = makeSqlHost(sqlStorage, {
      failNext: () => {
        if (injectNextCrash) {
          injectNextCrash = false
          return new Error('simulated crash mid-fs-op')
        }
        return undefined
      },
    })
    let curFs = SqlFileSystem.create(crashHost, { scope: 'owner' })

    const stepCount = rng.int(12, 20)
    for (let i = 0; i < stepCount; i++) {
      const op = rng.pick([
        'write',
        'append',
        'mkdir',
        'remove',
        'rename',
        'symlink',
        'chmod',
        'crash-write',
        'reopen',
      ])
      const name = rng.pick(names)
      const p = '/dir/' + name
      ops++

      if (op === 'write') {
        const size = rng.bool(0.35) ? rng.int(4500, 12000) : rng.int(1, 200)
        const data = rng.bytes(size)
        const existing = model.get(p)
        if (existing?.kind === 'dir') {
          await assert.rejects(curFs.write(p, data), /EISDIR/)
        } else if (existing?.kind === 'link') {
          continue
        } else {
          await curFs.write(p, data)
          model.set(p, { kind: 'file', data, mode: existing?.mode ?? 0o644 })
        }
      } else if (op === 'append') {
        const extra = rng.bytes(rng.bool(0.3) ? rng.int(4200, 9000) : rng.int(1, 120))
        const existing = model.get(p)
        if (existing?.kind === 'file') {
          await curFs.write(p, extra, true)
          const merged = new Uint8Array(existing.data.length + extra.length)
          merged.set(existing.data, 0)
          merged.set(extra, existing.data.length)
          model.set(p, { kind: 'file', data: merged, mode: existing.mode })
        }
      } else if (op === 'mkdir') {
        const sub = '/dir/sub-' + rng.int(0, 2)
        if (!model.has(sub)) {
          await curFs.mkdir(sub)
          model.set(sub, { kind: 'dir', mode: 0o755 })
        }
      } else if (op === 'remove') {
        const existing = model.get(p)
        if (existing && existing.kind !== 'dir') {
          await curFs.remove(p)
          model.delete(p)
        }
      } else if (op === 'rename') {
        const other = '/dir/' + rng.pick(names)
        if (other !== p && model.has(p)) {
          const src = model.get(p)!
          const dst = model.get(other)
          if (dst?.kind === 'dir') {
            await assert.rejects(curFs.rename(p, other), /EISDIR/)
          } else if (src.kind === 'dir' && dst && dst.kind !== 'dir') {
            await assert.rejects(
              curFs.rename(p, other),
              (err: { code?: string }) => err?.code === 'ENOTDIR',
            )
          } else if (src.kind !== 'dir') {
            await curFs.rename(p, other)
            model.delete(p)
            model.set(other, src)
          }
        }
      } else if (op === 'symlink') {
        const linkPath = '/dir/link-' + rng.int(0, 1)
        if (!model.has(linkPath)) {
          await curFs.symlink('/dir/a', linkPath)
          model.set(linkPath, { kind: 'link', target: '/dir/a' })
        }
      } else if (op === 'chmod') {
        const existing = model.get(p)
        if (existing?.kind === 'file') {
          const mode = rng.pick([0o600, 0o644, 0o755])
          await curFs.chmod(p, mode)
          model.set(p, { ...existing, mode })
        }
      } else if (op === 'crash-write') {
        const existing = model.get(p)
        if (existing?.kind === 'file') {
          injectNextCrash = true
          await assert.rejects(curFs.write(p, rng.bytes(50)), /simulated crash/)
          const readBack = await curFs.read(p)
          assert.deepEqual(readBack, existing.data, 'crashed write corrupted prior file contents')
        }
      } else if (op === 'reopen') {
        curFs = SqlFileSystem.create(crashHost, { scope: 'owner' })
      }
    }

    await curFs.mkdir('/dir/dir-over-file')
    await curFs.write('/dir/target-file', new Uint8Array([1, 2, 3]))
    await assert.rejects(
      curFs.rename('/dir/dir-over-file', '/dir/target-file'),
      (err: { code?: string }) => err?.code === 'ENOTDIR',
      'renaming directory over file must throw ENOTDIR',
    )
    await curFs.remove('/dir/dir-over-file')
    await curFs.remove('/dir/target-file')
    ops += 3

    const reopened = SqlFileSystem.create(makeSqlHost(sqlStorage), { scope: 'owner' })
    for (const [entryPath, expected] of model) {
      if (entryPath === '/') continue
      if (expected.kind === 'file') {
        const actual = await reopened.read(entryPath)
        assert.deepEqual(actual, expected.data, 'byte mismatch after reopen at ' + entryPath)
        const st = await reopened.stat(entryPath)
        assert.equal(st?.mode, expected.mode)
      } else if (expected.kind === 'dir') {
        const st = await reopened.stat(entryPath)
        assert.equal(st?.kind, 'directory')
      } else if (expected.kind === 'link') {
        assert.equal(await reopened.readlink(entryPath), expected.target)
      }
      ops++
    }
    modelEntries = model.size
  } finally {
    sqlStorage.db.close()
  }

  runtimeRegistry.reset()
  const doState = new SimDurableObjectState('hands-' + seed)
  try {
    const app = App.create({
      authenticate: async () => 'acct-hand',
      egress: () => ({
        async fetch() {
          if (actorContext.getStore() === 'do') runtimeRegistry.doModelFetches++
          return Response.json({ ok: true })
        },
      }),
      hands: 'attached',
    })
    const env: Record<string, unknown> = {}
    const AgentDO = app.AgentSession as unknown as new (
      ctx: unknown,
      env: unknown,
    ) => {
      begin(r: Lease.BeginRequest): Promise<Lease.Begun>
      fetch(req: Request): Promise<Response>
      handExecute(r: Lease.HandExecuteRequest): Promise<Lease.HandExecuteResult>
      handList(r: { scope: string }): Promise<{ hands: Lease.AttachedHand[]; version: number }>
      handRecord(r: {
        connection: string
        epoch: number
        request: Contracts.RemoteRequest
        scope: string
      }): Promise<unknown>
      handRecover(r: {
        call_id: string
        epoch: number
        scope?: string
        session_id: string
      }): Promise<{ kind: string; frame?: string | null }>
      webSocketClose(ws: WebSocket, code: number, reason: string): Promise<void>
      webSocketError(ws: WebSocket): Promise<void>
      webSocketMessage(ws: WebSocket, msg: string | ArrayBuffer): Promise<void>
    }
    let session = wrapDoActor(new AgentDO(doState, env))

    const attachHand = async (handName: string, runtimeId: string) => {
      const descriptor = {
        account_id: 'acct-hand',
        session_id: 's-hand',
        session_name: 'hand-sess',
        subscription: false,
      }
      const req = new Request('https://session.internal/internal/hands/' + handName, {
        method: 'GET',
        headers: {
          upgrade: 'websocket',
          'x-nanocode-descriptor': JSON.stringify(descriptor),
        },
      })
      const res = await session.fetch(req)
      assert.equal(res.status, 101)
      const clientWs = (res as unknown as { webSocket: SimWebSocket }).webSocket
      const serverWs = clientWs.peer!
      const catalogFrame = JSON.stringify({
        type: 'catalog',
        hand: handName,
        runtime_id: runtimeId,
        definitions: [],
      })
      await session.webSocketMessage(serverWs as unknown as WebSocket, catalogFrame)
      await doState.flushWaitUntil()
      return { clientWs, serverWs }
    }

    const { serverWs: s1 } = await attachHand('box-1', 'rt-1')
    let list = await session.handList({ scope: 'owner' })
    assert.equal(list.hands.length, 1)
    const connId = list.hands[0]!.connection
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    const epoch = begun.epoch

    const reqFrame = JSON.stringify({
      type: 'request',
      id: 42,
      operation: { exec: { context: { session_id: 's-hand', call_id: 'call-' + seed } } },
    })
    await session.handRecord({
      connection: connId,
      epoch,
      request: { op: 'remote_send', frames: [reqFrame] },
      scope: 'owner',
    })
    const sendRes = await session.handExecute({
      connection: connId,
      epoch,
      id: 1,
      request: { op: 'remote_send', frames: [reqFrame] },
      scope: 'owner',
    })
    assert.equal(sendRes.kind, 'result')
    assert.ok(
      s1.sent.includes(reqFrame),
      'handExecute did not forward remote_send frame to attached hand socket',
    )
    ops += 2

    const staleExec = await session.handExecute({
      connection: connId,
      epoch: epoch - 1,
      id: 2,
      request: { op: 'remote_catalog' },
      scope: 'owner',
    })
    assert.equal(staleExec.kind, 'stale')
    ops++

    const pollPromise = session.handExecute({
      connection: connId,
      epoch,
      id: 3,
      request: { op: 'remote_poll' },
      scope: 'owner',
    })

    await session.webSocketError(s1 as unknown as WebSocket)

    const queuedFrame = JSON.stringify({ type: 'ping', seq: 99 })
    const parkedSend = await session.handExecute({
      connection: connId,
      epoch,
      id: 4,
      request: { op: 'remote_send', frames: [queuedFrame] },
      scope: 'owner',
    })
    assert.equal(parkedSend.kind, 'result')

    const { serverWs: s2 } = await attachHand('box-1', 'rt-1')
    assert.ok(s2.sent.includes(queuedFrame), 'queued frame during park was not replayed on rebind')
    const pollAfterRebind = await pollPromise
    assert.equal(pollAfterRebind.kind, 'result')

    const updateFrame = JSON.stringify({ type: 'update', id: 42, delta: 'part1' })
    const replyFrame = JSON.stringify({ type: 'reply', id: 42, delivered: true, output: 'done' })
    await session.webSocketMessage(s2 as unknown as WebSocket, updateFrame)
    await session.webSocketMessage(s2 as unknown as WebSocket, replyFrame)
    ops += 4

    session = new AgentDO(doState, env)
    const listAfterRestart = await session.handList({ scope: 'owner' })
    assert.equal(
      listAfterRestart.hands.length,
      1,
      'restoreHands lost attached hand after DO restart',
    )

    const recovered = await session.handRecover({
      call_id: 'call-' + seed,
      epoch,
      session_id: 's-hand',
    })
    assert.equal(recovered.kind, 'recovered')
    assert.ok(
      recovered.frame && recovered.frame.includes('done'),
      'handRecover lost reply across DO restart',
    )
    ops += 2

    // Verify in-flight (unreplied) hand request across DO restart:
    // 1) hand reconnect triggers { type: 'resume', pending: [43] }
    // 2) handRecover awaits the delayed reply instead of returning null immediately
    const delayedReqFrame = JSON.stringify({
      type: 'request',
      id: 43,
      operation: { exec: { context: { session_id: 's-hand', call_id: 'call-delayed-' + seed } } },
    })
    await session.handRecord({
      connection: listAfterRestart.hands[0]!.connection,
      epoch,
      request: { op: 'remote_send', frames: [delayedReqFrame] },
      scope: 'owner',
    })
    // Simulate hard DO restart (e.g. workerd crash) with no reply persisted yet
    session = new AgentDO(doState, env)
    const delayedRecoverPromise = session.handRecover({
      call_id: 'call-delayed-' + seed,
      epoch,
      scope: 'owner',
      session_id: 's-hand',
    })
    await yieldTicks(2)
    const { serverWs: s3 } = await attachHand('box-1', 'rt-1')
    assert.ok(
      s3.sent.some((frame) => {
        const parsed = JSON.parse(frame) as { pending?: number[]; type?: string }
        return parsed.type === 'resume' && parsed.pending?.includes(43)
      }),
      'registerHand did not send resume frame for pending hand request across DO restart',
    )
    const delayedReplyFrame = JSON.stringify({
      type: 'reply',
      id: 43,
      delivered: true,
      output: 'recovered-cell-yield',
    })
    await session.webSocketMessage(s3 as unknown as WebSocket, delayedReplyFrame)
    const delayedRecovered = await delayedRecoverPromise
    assert.equal(delayedRecovered.kind, 'recovered')
    assert.ok(
      delayedRecovered.frame && delayedRecovered.frame.includes('recovered-cell-yield'),
      'handRecover did not await and return delayed reply across DO restart',
    )

    const longWaitFrame = JSON.stringify({
      type: 'request',
      id: 44,
      operation: {
        Wait: {
          context: { call_id: 'call-wait-' + seed, session_id: 's-hand' },
          input: JSON.stringify({ cell_id: '1', yield_time_ms: 180_000 }),
        },
      },
    })
    const recordedBefore = Date.now()
    await session.handRecord({
      connection: (await session.handList({ scope: 'owner' })).hands[0]!.connection,
      epoch,
      request: { frames: [longWaitFrame], op: 'remote_send' },
      scope: 'owner',
    })
    const waitRow = doState.storage.sql
      .exec<{ deadline: number }>(
        'SELECT deadline FROM hand_requests WHERE id = ? AND session_id = ?',
        44,
        's-hand',
      )
      .toArray()[0]
    assert.ok(
      waitRow && waitRow.deadline >= recordedBefore + 180_000,
      'handRecord did not include Wait yield_time_ms in hand_requests.deadline',
    )
    const awaitUpdate = JSON.stringify({
      id: 44,
      type: 'update',
      update: { await_ms: 420_000 },
    })
    await session.webSocketMessage(s3 as unknown as WebSocket, awaitUpdate)
    const extendedRow = doState.storage.sql
      .exec<{ deadline: number }>(
        'SELECT deadline FROM hand_requests WHERE id = ? AND session_id = ?',
        44,
        's-hand',
      )
      .toArray()[0]
    assert.ok(
      extendedRow && extendedRow.deadline >= recordedBefore + 420_000,
      'recordHandReply did not extend hand_requests.deadline on await_ms update',
    )
    const ceilingRow = doState.storage.sql
      .exec<{ max_deadline: number }>(
        'SELECT max_deadline FROM hand_requests WHERE id = ? AND session_id = ?',
        44,
        's-hand',
      )
      .toArray()[0]
    assert.ok(
      ceilingRow && extendedRow.deadline <= ceilingRow.max_deadline,
      'hand_requests.deadline exceeded max_deadline ceiling',
    )
    await session.webSocketMessage(
      s3 as unknown as WebSocket,
      JSON.stringify({ delivered: true, id: 44, output: 'wait-done', type: 'reply' }),
    )
    ops += 7

    const liveWs = doState.getWebSockets('hand')[0]!
    await session.webSocketClose(liveWs as unknown as WebSocket, Remote.handLeft, 'shutdown')
    await yieldTicks(5)
    const listAfterDetach = await session.handList({ scope: 'owner' })
    assert.equal(listAfterDetach.hands.length, 0, 'clean handLeft disconnect did not detach hand')
    ops++

    // Verify Remote.executor rebind preserves queued frames if next.send throws mid-replay
    const brokenS1 = new SimWebSocket()
    const exec = Remote.accept(brokenS1 as unknown as WebSocket, {
      max_frame_bytes: 65_536,
      timeout_ms: 5_000,
      resumes: true,
    })
    exec.receive(JSON.stringify({ type: 'catalog', tools: [] }))
    exec.park()
    const f1 = JSON.stringify({ type: 'ping', seq: 1 })
    const f2 = JSON.stringify({ type: 'ping', seq: 2 })
    await exec.execute({ op: 'remote_send', frames: [f1, f2] }, 10)
    const flakyS2 = new SimWebSocket()
    let flakyCount = 0
    const origSend = flakyS2.send.bind(flakyS2)
    flakyS2.send = (data: string | ArrayBuffer | ArrayBufferView) => {
      flakyCount++
      if (flakyCount === 2) throw new Error('socket dropped mid-rebind')
      origSend(data)
    }
    assert.equal(
      exec.rebind(flakyS2 as unknown as WebSocket, JSON.stringify({ type: 'catalog', tools: [] })),
      false,
    )
    const healthyS3 = new SimWebSocket()
    assert.equal(
      exec.rebind(
        healthyS3 as unknown as WebSocket,
        JSON.stringify({ type: 'catalog', tools: [] }),
      ),
      true,
    )
    assert.ok(flakyS2.sent.includes(f1), 'first queued frame should have been sent on s2')
    assert.ok(
      healthyS3.sent.includes(f2),
      'unflushed queued frame f2 was lost when rebind next.send threw!',
    )
    await exec.dispose()
    assert.equal(runtimeRegistry.doWasmInstantiations, 0)
    assert.equal(runtimeRegistry.doModelFetches, 0)
    const customStorage = new SimSqlStorage()
    try {
      const customFs = SqlFileSystem.create(makeSqlHost(customStorage), { scope: 'custom-' + seed })
      const customDir = '/work-' + seed
      await customFs.mkdir(customDir)
      const customShell = await Bash.create({
        commands: {
          probe: async (ctx) => {
            ctx.stdout.write(ctx.cwd + ':' + (ctx.env['TASK_MODE'] ?? '') + '\n')
            return 0
          },
        },
        cwd: customDir,
        env: { TASK_MODE: 'sandboxless-' + seed },
        fs: customFs,
      })
      const probeOut = await customShell.exec('pwd && probe')
      assert.equal(probeOut.exitCode, 0, probeOut.stderr)
      assert.equal(probeOut.stdout, customDir + '\n' + customDir + ':sandboxless-' + seed + '\n')
    } finally {
      customStorage.db.close()
    }
    ops += 3
  } finally {
    doState.close()
  }

  return {
    ops,
    digest: 'fs=' + modelEntries + ',ops=' + ops,
    invariants: [
      'SqlFileSystem crash/reopen byte-for-byte & metadata parity vs POSIX model',
      'SqlFileSystem transient schema init failure does not permanently brick instance',
      'SqlFileSystem rename dir-over-file throws ENOTDIR',
      '/hands WebSocket park/rebind replays queued frames mid-tool-call',
      '/hands restoreHands + handRecover survives DO crash/restart cleanly',
      'Remote.executor rebind preserves remaining queued frames if send throws',
      'Bash workspace honors custom commands, env, and non-default cwd over SqlFileSystem',
    ],
  }
}
