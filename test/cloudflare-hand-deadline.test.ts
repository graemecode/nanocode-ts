import * as assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import * as Remote from '../src/Remote.ts'
import type * as AppTypes from '../src/cloudflare/internal/AppEntry.ts'
import { installDstHooks } from './dst/hooks.ts'
import { SimDurableObjectState, SimWebSocket } from './dst/sim.ts'

installDstHooks()
const App = await import('../src/cloudflare/internal/AppEntry.ts')

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

function makeHarness(
  options: {
    maxHandDeadlineExtendMs?: number
    recoveryDelayMs?: number
    remoteTimeoutMs?: number
  } = {},
) {
  const created = App.create({
    egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
    ...(options.maxHandDeadlineExtendMs === undefined
      ? {}
      : { maxHandDeadlineExtendMs: options.maxHandDeadlineExtendMs }),
    provider: 'claude',
    recoveryDelayMs: options.recoveryDelayMs ?? 40,
    remoteTimeoutMs: options.remoteTimeoutMs ?? 120,
  })
  const doState = new SimDurableObjectState('hand-deadline')
  const env = {
    SESSIONS: {
      get: () => {
        throw new Error('unused')
      },
      idFromName: () => {
        throw new Error('unused')
      },
    },
  } as unknown as AppTypes.Env

  const instantiate = () =>
    new (created.AgentSession as unknown as new (
      state: SimDurableObjectState,
      env: AppTypes.Env,
    ) => InstanceType<typeof created.AgentSession>)(doState, env)

  return { doState, instantiate }
}

async function attachHand(
  session: ReturnType<ReturnType<typeof makeHarness>['instantiate']>,
  doState: SimDurableObjectState,
  options: { hand: string; runtimeId: string },
) {
  const descriptor = {
    account: 'acct-deadline',
    author: 'owner',
    provider: 'claude',
    scope: 'owner',
    session_id: 's-deadline',
    session_name: 'deadline-sess',
    subscription: false,
  }
  const req = new Request('https://session.internal/internal/hands/' + options.hand, {
    headers: {
      upgrade: 'websocket',
      'x-nanocode-descriptor': JSON.stringify(descriptor),
    },
    method: 'GET',
  })
  const res = await session.fetch(req)
  assert.equal(res.status, 101)
  const clientWs = (res as unknown as { webSocket: SimWebSocket }).webSocket
  const serverWs = clientWs.peer!
  await session.webSocketMessage(
    serverWs as unknown as WebSocket,
    JSON.stringify({
      definitions: [],
      hand: options.hand,
      runtime_id: options.runtimeId,
      type: 'catalog',
    }),
  )
  await doState.flushWaitUntil()
  const list = await session.handList({ scope: 'owner' })
  return { connection: list.hands[0]!.connection, serverWs }
}

describe('cloudflare hand_requests yield and extension deadlines', () => {
  it('computes deadlines for Execute, Wait, Call, and Notices variants', async () => {
    const { doState, instantiate } = makeHarness({ remoteTimeoutMs: 1_000 })
    const session = instantiate()
    const { connection } = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-1',
    })
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')

    const frames = [
      JSON.stringify({
        id: 1,
        operation: {
          Execute: {
            context: { call_id: 'exec-pragma', session_id: 's-deadline' },
            local_tools: [],
            source: '// @exec: {"yield_time_ms": 180000}\nawait tools.Bash({ command: "pytest" })',
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 2,
        operation: {
          Execute: {
            context: { call_id: 'exec-default', session_id: 's-deadline' },
            local_tools: [],
            source: 'await tools.Bash({ command: "pytest" })',
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 3,
        operation: {
          Wait: {
            context: { call_id: 'wait-600s', session_id: 's-deadline' },
            input: JSON.stringify({ cell_id: '46', yield_time_ms: 600_000 }),
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 4,
        operation: {
          Wait: {
            context: { call_id: 'wait-terminate', session_id: 's-deadline' },
            input: JSON.stringify({ cell_id: '46', terminate: true, yield_time_ms: 600_000 }),
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 5,
        operation: {
          Call: {
            context: { call_id: 'call-runtime', session_id: 's-deadline' },
            input: {},
            name: 'custom_tool',
            run_time_ms: 90_000,
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 6,
        operation: {
          Call: {
            context: { call_id: 'call-bash-secs', session_id: 's-deadline' },
            input: { command: 'pytest', timeout: 240 },
            name: 'bash',
          },
        },
        type: 'request',
      }),
      JSON.stringify({
        id: 7,
        operation: {
          Call: {
            context: {
              call_id: 'call-exec-cmd',
              session_id: 's-deadline',
              tool_settings: { min_wait_ms: 45_000 },
            },
            input: { yield_time_ms: 15_000 },
            name: 'exec_command',
          },
        },
        type: 'request',
      }),
    ]

    const before = Date.now()
    await session.handRecord({
      connection,
      epoch: begun.epoch,
      request: { frames, op: 'remote_send' },
      scope: 'owner',
    })
    const after = Date.now()

    const deadlines = new Map(
      doState.storage.sql
        .exec<{ call_id: string; deadline: number }>('SELECT call_id, deadline FROM hand_requests')
        .toArray()
        .map((row) => [row.call_id, row.deadline]),
    )

    const assertWindow = (callId: string, expectedMs: number) => {
      const value = deadlines.get(callId)
      assert.ok(value !== undefined, 'missing row for ' + callId)
      assert.ok(
        value >= before + expectedMs && value <= after + expectedMs,
        callId +
          ' deadline ' +
          value +
          ' outside [' +
          (before + expectedMs) +
          ', ' +
          (after + expectedMs) +
          ']',
      )
    }

    assertWindow('exec-pragma', 1_000 + 180_000)
    assertWindow('exec-default', 1_000 + 10_000)
    assertWindow('wait-600s', 1_000 + 600_000)
    assertWindow('wait-terminate', 1_000)
    assertWindow('call-runtime', 1_000 + 90_000)
    assertWindow('call-bash-secs', 1_000 + 240_000)
    assertWindow('call-exec-cmd', 1_000 + 45_000)
  })

  it('keeps handRecover waiting past remoteTimeoutMs for Wait yield_time_ms across DO restart', async () => {
    const { doState, instantiate } = makeHarness({ recoveryDelayMs: 40, remoteTimeoutMs: 120 })
    let session = instantiate()
    const { connection } = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-1',
    })
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')

    await session.handRecord({
      connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 10,
            operation: {
              Wait: {
                context: { call_id: 'call-long-wait', session_id: 's-deadline' },
                input: JSON.stringify({ cell_id: '1', yield_time_ms: 400 }),
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    session = instantiate()
    const { serverWs } = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-1',
    })

    const recoverPromise = session.handRecover({
      call_id: 'call-long-wait',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })

    await sleep(220)
    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        delivered: true,
        id: 10,
        result: { Ok: { nested_calls: [], output: 'done' } },
        type: 'reply',
      }),
    )

    const recovered = await recoverPromise
    assert.equal(recovered.kind, 'recovered')
    assert.ok(recovered.frame && recovered.frame.includes('done'))
  })

  it('extends deadline on await_ms and fallback Bash updates and survives pruning during handRecover', async () => {
    const { doState, instantiate } = makeHarness({ recoveryDelayMs: 40, remoteTimeoutMs: 120 })
    const session = instantiate()
    const { connection, serverWs } = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-1',
    })
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')

    await session.handRecord({
      connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 20,
            operation: {
              Execute: {
                context: { call_id: 'call-await-live', session_id: 's-deadline' },
                local_tools: [],
                source: '// @exec: {"yield_time_ms": 100}\nawait tools.Bash({ command: "slow" })',
              },
            },
            type: 'request',
          }),
          JSON.stringify({
            id: 21,
            operation: {
              Execute: {
                context: { call_id: 'call-bash-fallback', session_id: 's-deadline' },
                local_tools: [],
                source: '// @exec: {"yield_time_ms": 100}\nawait tools.Bash({ command: "pytest" })',
              },
            },
            type: 'request',
          }),
          JSON.stringify({
            id: 22,
            operation: {
              Execute: {
                context: { call_id: 'call-bash-bg', session_id: 's-deadline' },
                local_tools: [],
                source:
                  '// @exec: {"yield_time_ms": 100}\nawait tools.Bash({ command: "bg", run_in_background: true })',
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const initialBgDeadline = doState.storage.sql
      .exec<{ deadline: number }>('SELECT deadline FROM hand_requests WHERE id = 22')
      .toArray()[0]!.deadline

    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        id: 21,
        type: 'update',
        update: {
          call_id: 'nested-1',
          input: { command: 'pytest', timeout: 500 },
          name: 'Bash',
        },
      }),
    )
    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        id: 22,
        type: 'update',
        update: {
          call_id: 'nested-bg',
          input: { command: 'bg', run_in_background: true, timeout: 500 },
          name: 'Bash',
        },
      }),
    )

    const afterBgDeadline = doState.storage.sql
      .exec<{ deadline: number }>('SELECT deadline FROM hand_requests WHERE id = 22')
      .toArray()[0]!.deadline
    assert.equal(afterBgDeadline, initialBgDeadline)

    const recoverAwait = session.handRecover({
      call_id: 'call-await-live',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })
    const recoverBash = session.handRecover({
      call_id: 'call-bash-fallback',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })

    await sleep(60)
    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        id: 20,
        type: 'update',
        update: { await_ms: 400 },
      }),
    )

    await sleep(240)
    await session.handRecord({
      connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 23,
            operation: {
              Wait: {
                context: { call_id: 'call-trigger-prune', session_id: 's-deadline' },
                input: JSON.stringify({ cell_id: '9', terminate: true }),
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const surviving = doState.storage.sql
      .exec<{ id: number }>('SELECT id FROM hand_requests WHERE id IN (20, 21) ORDER BY id')
      .toArray()
      .map((row) => row.id)
    assert.deepEqual(surviving, [20, 21])

    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        delivered: true,
        id: 20,
        result: { Ok: { nested_calls: [], output: 'await-ok' } },
        type: 'reply',
      }),
    )
    await session.webSocketMessage(
      serverWs as unknown as WebSocket,
      JSON.stringify({
        delivered: true,
        id: 21,
        result: { Ok: { nested_calls: [], output: 'bash-ok' } },
        type: 'reply',
      }),
    )

    const [resAwait, resBash] = await Promise.all([recoverAwait, recoverBash])
    assert.equal(resAwait.kind, 'recovered')
    assert.ok(resAwait.frame && resAwait.frame.includes('await-ok'))
    assert.equal(resBash.kind, 'recovered')
    assert.ok(resBash.frame && resBash.frame.includes('bash-ok'))
  })

  it('caps cumulative deadline extensions across repeated updates and DO restarts', async () => {
    const { doState, instantiate } = makeHarness({
      maxHandDeadlineExtendMs: 250,
      recoveryDelayMs: 40,
      remoteTimeoutMs: 100,
    })
    let session = instantiate()
    let attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-cap',
    })
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')

    await session.handRecord({
      connection: attached.connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 30,
            operation: {
              Execute: {
                context: { call_id: 'call-capped', session_id: 's-deadline' },
                local_tools: [],
                source: '// @exec: {"yield_time_ms": 50}\nawait tools.Bash({ command: "hang" })',
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const initialRow = doState.storage.sql
      .exec<{ deadline: number; max_deadline: number }>(
        'SELECT deadline, max_deadline FROM hand_requests WHERE id = 30',
      )
      .toArray()[0]!
    assert.equal(initialRow.max_deadline, initialRow.deadline + 250)

    await session.webSocketMessage(
      attached.serverWs as unknown as WebSocket,
      JSON.stringify({ id: 30, type: 'update', update: { await_ms: 400 } }),
    )
    const afterFirst = doState.storage.sql
      .exec<{ deadline: number }>('SELECT deadline FROM hand_requests WHERE id = 30')
      .toArray()[0]!.deadline
    assert.equal(afterFirst, initialRow.max_deadline)

    await sleep(80)
    await session.webSocketMessage(
      attached.serverWs as unknown as WebSocket,
      JSON.stringify({
        id: 30,
        type: 'update',
        update: { call_id: 'nested-hang', input: { command: 'hang', timeout: 500 }, name: 'Bash' },
      }),
    )
    const afterSecond = doState.storage.sql
      .exec<{ deadline: number }>('SELECT deadline FROM hand_requests WHERE id = 30')
      .toArray()[0]!.deadline
    assert.equal(afterSecond, initialRow.max_deadline)

    session = instantiate()
    attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-cap',
    })
    await sleep(50)
    await session.webSocketMessage(
      attached.serverWs as unknown as WebSocket,
      JSON.stringify({ id: 30, type: 'update', update: { await_ms: 400 } }),
    )
    const afterRestart = doState.storage.sql
      .exec<{ deadline: number }>('SELECT deadline FROM hand_requests WHERE id = 30')
      .toArray()[0]!.deadline
    assert.equal(afterRestart, initialRow.max_deadline)
  })

  it('migrates legacy hand_requests rows without max_deadline and caps extensions', async () => {
    const { doState, instantiate } = makeHarness({
      maxHandDeadlineExtendMs: 200,
      recoveryDelayMs: 40,
      remoteTimeoutMs: 100,
    })
    const initialDeadline = Date.now() + 150
    doState.storage.sql.exec(
      'CREATE TABLE hand_requests (hand TEXT NOT NULL, runtime TEXT NOT NULL, id INTEGER NOT NULL, scope TEXT NOT NULL, session_id TEXT NOT NULL, call_id TEXT NOT NULL, deadline INTEGER NOT NULL, reply TEXT, replied INTEGER, PRIMARY KEY (hand, runtime, id)) WITHOUT ROWID',
    )
    doState.storage.sql.exec(
      'INSERT INTO hand_requests (hand, runtime, id, scope, session_id, call_id, deadline) VALUES (?, ?, ?, ?, ?, ?, ?)',
      'box-1',
      'rt-legacy',
      50,
      'owner',
      's-deadline',
      'call-legacy',
      initialDeadline,
    )

    const session = instantiate()
    const attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-legacy',
    })
    await session.webSocketMessage(
      attached.serverWs as unknown as WebSocket,
      JSON.stringify({ id: 50, type: 'update', update: { await_ms: 500 } }),
    )
    const row = doState.storage.sql
      .exec<{ deadline: number; max_deadline: number | null }>(
        'SELECT deadline, max_deadline FROM hand_requests WHERE id = 50',
      )
      .toArray()[0]!
    assert.equal(row.max_deadline, initialDeadline + 200)
    assert.equal(row.deadline, initialDeadline + 200)
  })

  it('fast-fails handRecover on handLeft and dead sockets while preserving reconnect grace', async () => {
    const { doState, instantiate } = makeHarness({ recoveryDelayMs: 40, remoteTimeoutMs: 120 })
    const session = instantiate()
    let attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-live',
    })
    const begun = await session.begin({ scope: 'owner' })
    assert.equal(begun.kind, 'leased')

    await session.handRecord({
      connection: attached.connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 40,
            operation: {
              Wait: {
                context: { call_id: 'call-hand-left', session_id: 's-deadline' },
                input: JSON.stringify({ cell_id: '1', yield_time_ms: 60_000 }),
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const leftStart = Date.now()
    const leftRecover = session.handRecover({
      call_id: 'call-hand-left',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })
    await sleep(20)
    await session.webSocketClose(attached.serverWs as unknown as WebSocket, Remote.handLeft, 'bye')
    const leftResult = await leftRecover
    assert.equal(leftResult.kind, 'recovered')
    assert.equal(leftResult.frame, null)
    assert.ok(Date.now() - leftStart < 1_000, 'handLeft should fast-fail handRecover immediately')

    attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-drop',
    })
    await session.handRecord({
      connection: attached.connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 41,
            operation: {
              Wait: {
                context: { call_id: 'call-dead-drop', session_id: 's-deadline' },
                input: JSON.stringify({ cell_id: '2', yield_time_ms: 60_000 }),
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const dropStart = Date.now()
    const dropRecover = session.handRecover({
      call_id: 'call-dead-drop',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })
    await session.webSocketClose(attached.serverWs as unknown as WebSocket, 1006, 'network lost')
    const dropResult = await dropRecover
    assert.equal(dropResult.kind, 'recovered')
    assert.equal(dropResult.frame, null)
    assert.ok(
      Date.now() - dropStart < 1_000,
      'dead hand socket should fast-fail after reconnect grace rather than waiting 60s',
    )

    attached = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-reconnect',
    })
    await session.handRecord({
      connection: attached.connection,
      epoch: begun.epoch,
      request: {
        frames: [
          JSON.stringify({
            id: 42,
            operation: {
              Wait: {
                context: { call_id: 'call-reconnect-ok', session_id: 's-deadline' },
                input: JSON.stringify({ cell_id: '3', yield_time_ms: 400 }),
              },
            },
            type: 'request',
          }),
        ],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const reconnectRecover = session.handRecover({
      call_id: 'call-reconnect-ok',
      epoch: begun.epoch,
      scope: 'owner',
      session_id: 's-deadline',
    })
    await session.webSocketClose(attached.serverWs as unknown as WebSocket, 1006, 'blip')
    await sleep(40)
    const rebound = await attachHand(session, doState, {
      hand: 'box-1',
      runtimeId: 'rt-reconnect',
    })
    await sleep(140)
    await session.webSocketMessage(
      rebound.serverWs as unknown as WebSocket,
      JSON.stringify({
        delivered: true,
        id: 42,
        result: { Ok: { nested_calls: [], output: 'reconnected-ok' } },
        type: 'reply',
      }),
    )
    const reconnectResult = await reconnectRecover
    assert.equal(reconnectResult.kind, 'recovered')
    assert.ok(reconnectResult.frame && reconnectResult.frame.includes('reconnected-ok'))
  })
})
