import * as assert from 'node:assert/strict'
import * as Fs from 'node:fs'
import * as Path from 'node:path'
import * as ServerEvents from '../../src/client/ServerEvents.ts'
import * as SessionOptions from '../../src/cloudflare/internal/SessionOptions.ts'
import type * as App from '../../src/cloudflare/App.ts'
import type * as Contracts from '../../src/Contracts.ts'
import * as VercelEgress from '../../src/plans/vercel/Egress.ts'
import type * as Plans from '../../src/plans/Plans.ts'
import type { SeamResult } from './seam1-lease.ts'

function mulberry32(seed: number): () => number {
  let a = seed >>> 0
  return () => {
    a |= 0
    a = (a + 0x6d2b79f5) | 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

export async function runSeam8(seed: number): Promise<SeamResult> {
  const rng = mulberry32(seed ^ 0x50415249)
  let ops = 0

  ops++

  const sep = rng() < 0.5 ? '\r\n' : '\n'
  const count = 3 + Math.floor(rng() * 5)
  const expected: { data: string; event: string; id: string }[] = []
  let raw = ''
  for (let i = 0; i < count; i++) {
    const event = i % 2 === 0 ? 'delta' : 'tool_result'
    const id = 'ev_' + seed + '_' + i
    const line1 = '{"turn":' + i + ',"seed":' + seed + '}'
    const line2 = '  indented line ' + i
    expected.push({ data: line1 + '\n' + line2, event, id })
    raw +=
      'id: ' + id + sep + 'event: ' + event + sep + 'data: ' + line1 + sep + 'data: ' + line2 + sep
    if (i < count - 1) raw += sep
  }

  const bytes = new TextEncoder().encode(raw)
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      let offset = 0
      while (offset < bytes.length) {
        const step = 1 + Math.floor(rng() * 9)
        controller.enqueue(bytes.slice(offset, Math.min(bytes.length, offset + step)))
        offset += step
      }
      controller.close()
    },
  })

  const parsed: { data: string; event: string; id?: string }[] = []
  for await (const ev of ServerEvents.parse(stream)) {
    ops++
    parsed.push(ev)
  }
  assert.deepEqual(parsed, expected)

  ops++
  const fakeAccount = {
    async inject() {
      const err = new Error('not signed in')
      err.name = 'NotSignedInError'
      throw err
    },
    async signedIn() {
      return true
    },
  } as unknown as Plans.Account
  const resolver = VercelEgress.subscription(() => fakeAccount)
  const sub = await resolver({ account: 'acc_' + seed, provider: 'claude' })
  assert.ok(sub)
  const badDest = await sub.dispatch(
    {
      body: new Uint8Array(),
      endpoint: 'https://evil.example.com/v1/messages',
      headers: [],
      method: 'POST',
    },
    new AbortController().signal,
  )
  assert.equal(badDest.status, 403)

  const notSignedIn = await sub.dispatch(
    {
      body: new Uint8Array(),
      endpoint: 'https://api.anthropic.com/v1/messages?beta=true',
      headers: [],
      method: 'POST',
    },
    new AbortController().signal,
  )
  assert.equal(notSignedIn.status, 401)

  ops++
  const repoRoot = Path.resolve(import.meta.dirname, '..', '..')
  const wasmSrc = Fs.readFileSync(Path.join(repoRoot, 'src', 'wasm.rs'), 'utf8')
  const contractsSrc = Fs.readFileSync(Path.join(repoRoot, 'src', 'Contracts.ts'), 'utf8')
  const codexBlockIdx = wasmSrc.indexOf('fn codex_harness(')
  assert.ok(codexBlockIdx >= 0, 'codex_harness must exist in src/wasm.rs')
  const nextFnIdx = wasmSrc.indexOf('\nfn ', codexBlockIdx + 1)
  const codexBlock = wasmSrc.slice(codexBlockIdx, nextFnIdx === -1 ? wasmSrc.length : nextFnIdx)
  assert.ok(
    codexBlock.includes('.per_session_prompt_cache_key()'),
    'codex_harness in src/wasm.rs must enable .per_session_prompt_cache_key() to avoid cross-session prefix cache collisions',
  )
  assert.ok(
    wasmSrc.includes('environment = environment.git_status(status.as_str())') &&
      contractsSrc.includes('git_status?: string'),
    'AgentEnvironment/HandEnvironment git_status must propagate into ClaudeEnvironment in src/wasm.rs',
  )
  const gatewaySrc = Fs.readFileSync(Path.join(repoRoot, 'src', 'cloudflare', 'Gateway.ts'), 'utf8')
  assert.ok(
    gatewaySrc.includes('x-codex-exclude|x-codex-exclude-stream-fields') &&
      !gatewaySrc.includes('x-openai-exclude') &&
      gatewaySrc.includes('retry-after-ms'),
    'Cloudflare Gateway.ts must allow x-codex-exclude, x-codex-exclude-stream-fields, and retry-after-ms',
  )
  const transportSrc = Fs.readFileSync(Path.join(repoRoot, 'src', 'wasm', 'transport.rs'), 'utf8')
  assert.ok(
    transportSrc.includes('network connection lost') &&
      transportSrc.includes('.retryable(transient)') &&
      transportSrc.includes('.with_reconnectable(transient)'),
    'WorkerTransport must mark transient host network/DO/container errors retryable and reconnectable',
  )
  assert.ok(
    wasmSrc.includes('Model::Sol62 | Model::Sol | Model::Terra => 500_000'),
    'WASM model catalog must expose 500_000 default context window for Sol models',
  )
  const appRunnerSrc = Fs.readFileSync(
    Path.join(repoRoot, 'src', 'cloudflare', 'internal', 'AppRunner.ts'),
    'utf8',
  )
  assert.ok(
    appRunnerSrc.includes(
      "run.started.catch((error: unknown) => {\n      settle({ detail: failure(error), status: 'failed' })",
    ),
    'AppRunner startChild catch must settle run.done with failed status before deleting childRuns',
  )
  const sessionOptsSrc = Fs.readFileSync(
    Path.join(repoRoot, 'src', 'cloudflare', 'internal', 'SessionOptions.ts'),
    'utf8',
  )
  assert.ok(
    sessionOptsSrc.includes("!child && descriptor.provider === 'codex'") &&
      sessionOptsSrc.includes('max_concurrent_subagents: 3'),
    'SessionOptions must default Codex root max_concurrent_subagents to 3 (matching upstream 4-thread cap)',
  )

  // Seeded SessionOptions.config thinking propagation across providers, levels, root & child
  const providers: readonly Contracts.ModelProvider[] = ['codex', 'claude', 'antigravity', 'pi']
  const thinkings: readonly (Contracts.Thinking | undefined)[] = [
    undefined,
    'none',
    'low',
    'medium',
    'high',
    'xhigh',
    'max',
  ]
  for (let i = 0; i < 12; i++) {
    ops++
    const provider = providers[Math.floor(rng() * providers.length)]!
    const thinking = thinkings[Math.floor(rng() * thinkings.length)]
    const model =
      provider === 'codex'
        ? rng() < 0.5
          ? 'gpt-6.2-astra'
          : 'gpt-6.2-sol'
        : provider === 'claude'
          ? 'claude-opus-5-5'
          : 'gemini-4-neon'
    const descriptor: App.SessionDescriptor = {
      account_id: 'acc_' + seed,
      model,
      provider,
      session_id: 'sess_' + seed + '_' + i,
      session_name: 'name_' + i,
      subscription: rng() < 0.5,
      ...(thinking === undefined ? {} : { thinking }),
    }
    const cfg = SessionOptions.config(descriptor, {
      app: { instructions: undefined } as unknown as App.create.Options<App.Env>,
      attached: [],
      both: false,
      child: undefined,
      codexEndpoint: 'https://api.openai.com/v1',
      date: () => '2026-12-05',
      enabled: false,
      env: {} as App.Env,
      hands: false,
      limits: undefined,
      mcpServers: [],
      model,
      other: provider === 'codex' ? 'claude' : 'codex',
      otherLimits: undefined,
      provider,
      scope: 'root',
      sessionId: descriptor.session_id,
      shell: undefined,
    })
    assert.equal(
      cfg.thinking,
      thinking,
      `SessionOptions.config dropped thinking=${String(thinking)} for ${provider}/${model}`,
    )
  }
  assert.ok(
    (appRunnerSrc.match(/setThinking\(/g) ?? []).length >= 4,
    'AppRunner must apply setThinking across both warm reuse branches and queued turns',
  )

  return {
    invariants: [
      'ServerEvents.parse handles CRLF, multi-line data, leading whitespace, chunk splits, and EOF flush',
      'Vercel plan egress maps DestinationError to 403 and NotSignedInError to 401',
      'WASM codex_harness enables per_session_prompt_cache_key and forwards git_status into ClaudeEnvironment',
      'Cloudflare Gateway allows x-codex-exclude headers and retry-after-ms; WorkerTransport retries transient network/DO drops; Sol models expose 500k context window',
      'SessionOptions.config forwards descriptor.thinking on cold opens and AppRunner updates thinking on warm reuse and queued turns',
    ],
    ops,
  }
}
