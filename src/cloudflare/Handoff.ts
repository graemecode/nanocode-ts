import type * as App from './App.ts'

export type Head = { headers: [string, string][]; status: number; statusText: string }

export type Message = {
  attempt: number
  body: Uint8Array | null
  dispatch: string
  header: string
  object: string
  ticket: Ticket
  watched: boolean
}

export type Ticket = {
  at: number
  digest: string
  key: string
  length: number
  note: string | null
  scope: string
}

export type Part = {
  attempt: number
  bytes: Uint8Array
  dispatch: string
  failure: string | null
  final: boolean
  head: Head | null
  offset: number
  ticket: Ticket | null
}

export type Producer = {
  send(message: Message, options?: { contentType?: 'v8' }): Promise<unknown>
}

export type Receipt = 'accepted' | 'applied' | 'dropped' | 'restart'

export type Session = {
  handoffBody(dispatch: string): Promise<Uint8Array | null>
  handoffDeliver(part: Part): Promise<Receipt>
}

export type State =
  | { phase: 'recorded'; attempt: number }
  | { phase: 'sent'; at: number; attempt: number }
  | { phase: 'delivering'; at: number; attempt: number; delivered: number }
  | { phase: 'delivered'; attempt: number }
  | { phase: 'applied' }
  | { phase: 'abandoned' }

export type Admission =
  | { kind: 'append'; bytes: Uint8Array; final: boolean; start: boolean }
  | { kind: 'drop' }
  | { kind: 'duplicate' }
  | { kind: 'restart' }

export const queueMessageBytes = 65_536

export function admit(state: State, options: admit.Options): Admission {
  const part = options.part
  if (state.phase === 'applied' || state.phase === 'abandoned') return { kind: 'drop' }
  if (state.phase === 'delivered')
    return part.attempt === state.attempt ? { kind: 'duplicate' } : { kind: 'drop' }
  if (state.phase === 'recorded' || state.phase === 'sent') {
    if (part.offset !== 0 || (part.head === null && part.failure === null))
      return { kind: 'restart' }
    return { kind: 'append', bytes: part.bytes, final: part.final, start: true }
  }
  if (part.attempt !== state.attempt) return { kind: 'drop' }
  if (part.offset > state.delivered) return { kind: 'restart' }
  const bytes = part.bytes.subarray(state.delivered - part.offset)
  if (!bytes.byteLength && !part.final) return { kind: 'duplicate' }
  return { kind: 'append', bytes, final: part.final, start: false }
}

export declare namespace admit {
  type Options = { part: Part }
}

export function inline(options: inline.Options): boolean {
  return (
    new TextEncoder().encode(options.header).byteLength +
      options.dispatch.length +
      options.object.length +
      options.body.byteLength <=
    queueMessageBytes
  )
}

export declare namespace inline {
  type Options = { body: Uint8Array; dispatch: string; header: string; object: string }
}

export async function consume(
  message: Message,
  options: consume.Options,
): Promise<consume.ReturnType> {
  const session = options.session
  const body =
    message.body !== null && !options.redelivered
      ? message.body
      : await session.handoffBody(message.dispatch)
  if (body === null) return 'dropped'

  const part = (offset: number, bytes: Uint8Array, final: boolean, head: Head | null): Part => ({
    attempt: message.attempt,
    bytes,
    dispatch: message.dispatch,
    failure: null,
    final,
    head,
    offset,
    ticket: offset === 0 ? message.ticket : null,
  })
  const response = await options.egress
    .fetch(
      new Request('https://egress.internal/model', {
        method: 'POST',
        headers: {
          'content-type': 'application/octet-stream',
          'x-nanocode-model': message.header,
        },
        body: body as Uint8Array<ArrayBuffer>,
      }),
    )
    .catch((error: unknown) => (error instanceof Error ? error : new Error(String(error))))
  if (response instanceof Error) {
    const receipt = await session.handoffDeliver({
      ...part(0, new Uint8Array(0), true, null),
      failure: response.message,
    })
    return receipt === 'applied' ? 'applied' : 'dropped'
  }

  const head: Head = {
    headers: [...response.headers],
    status: response.status,
    statusText: response.statusText,
  }
  const kept: Uint8Array[] = []
  let total = 0
  let sent = 0
  let flushed = Date.now()
  let restart = false
  const reader = response.body?.getReader()
  for (;;) {
    const chunk = reader ? await reader.read() : { done: true as const, value: undefined }
    if (chunk.done) break
    kept.push(chunk.value)
    total += chunk.value.byteLength
    while (
      !restart &&
      total > sent &&
      (total - sent >= options.partBytes ||
        (message.watched && Date.now() - flushed >= options.partMs))
    ) {
      const end = Math.min(total, sent + options.partBytes)
      const receipt = await session
        .handoffDeliver(
          part(sent, join(kept, { end, start: sent }), false, sent === 0 ? head : null),
        )
        .catch(() => 'restart' as const)
      flushed = Date.now()
      if (receipt === 'dropped' || receipt === 'applied') {
        await reader?.cancel().catch(() => {})
        return receipt
      }
      if (receipt === 'restart') restart = true
      else sent = end
    }
  }

  if (restart) sent = 0
  for (;;) {
    const end = Math.min(total, sent + options.partBytes)
    const final = end === total
    const receipt = await session.handoffDeliver(
      part(sent, join(kept, { end, start: sent }), final, sent === 0 ? head : null),
    )
    if (receipt === 'restart') throw new DeliveryError(message.dispatch)
    if (receipt === 'dropped' || receipt === 'applied') return receipt
    if (final) return 'dropped'
    sent = end
  }
}

export declare namespace consume {
  type Options = {
    egress: App.PrivateBinding
    partBytes: number
    partMs: number
    redelivered?: boolean | undefined
    session: Session
  }
  type ReturnType = 'applied' | 'dropped'
}

export function create<E>(options: create.Options<E>): create.ReturnType<E> {
  return {
    async queue(batch, env) {
      const sessions = options.sessions(env)
      const egress = options.egress(env)
      const partBytes = options.partBytes(env)
      const partMs = options.partMs(env)
      await Promise.all(
        batch.messages.map(async (entry) => {
          const message = entry.body
          try {
            await consume(message, {
              egress,
              partBytes,
              partMs,
              redelivered: entry.attempts > 1,
              session: sessions.get(sessions.idFromString(message.object)) as unknown as Session,
            })
            entry.ack()
          } catch (error) {
            console.error('Model handoff delivery failed', {
              attempt: message.attempt,
              dispatch: message.dispatch,
              error: error instanceof Error ? error.message : String(error),
            })
            entry.retry()
          }
        }),
      )
    },
  }
}

export declare namespace create {
  type Options<E> = {
    egress(env: E): App.PrivateBinding
    partBytes(env: E): number
    partMs(env: E): number
    sessions(env: E): DurableObjectNamespace
  }
  type QueueMessage = { ack(): void; attempts: number; body: Message; retry(): void }
  type ReturnType<E> = {
    queue(batch: { messages: readonly QueueMessage[] }, env: E): Promise<void>
  }
}

function join(chunks: readonly Uint8Array[], options: { end: number; start: number }): Uint8Array {
  const end = options.end
  const start = options.start
  const out = new Uint8Array(end - start)
  let at = 0
  let written = 0
  for (const chunk of chunks) {
    const from = Math.max(start - at, 0)
    const to = Math.min(end - at, chunk.byteLength)
    if (to > from) {
      out.set(chunk.subarray(from, to), written)
      written += to - from
    }
    at += chunk.byteLength
    if (at >= end) break
  }
  return out
}

export class DeliveryError extends Error {
  override name = 'Handoff.DeliveryError'

  constructor(dispatch: string) {
    super('model handoff ' + dispatch + ' was asked to restart a delivery that began at its start')
  }
}

export type Stored = { at: number; attempt: number; digest: string; id: string }

export type Counts = {
  claims: number
  deliveries: number
  drops: number
  resends: number
  restarts: number
  sends: number
}

export type Expiry = { kind: 'deferred' } | { kind: 'idle' } | { kind: 'resume' }

export type Host = {
  body(dispatch: string): Uint8Array | null
  counts: Counts
  deliver(part: Part): Promise<Receipt>
  dispatch(options: host.Dispatch): Promise<Response>
  doze(): void
  drop(scope: string): void
  expire(options: { running: boolean }): Promise<Expiry>
  rouse(): void
  sleep(milliseconds: number, signal: AbortSignal): Promise<void>
  unclaimed(): readonly string[]
}

type Flight = {
  body: Uint8Array<ArrayBuffer> | undefined
  chunks: Uint8Array[]
  claimed: boolean
  closed: boolean
  consumed: Promise<Receipt>
  failure: Error | undefined
  header: string
  key: string
  length: number
  note: string | null
  pulled: (() => void) | undefined
  reject: (error: Error) => void
  resolve: (response: Response) => void
  response: Promise<Response>
  scope: string
  source: string | undefined
  settle: (receipt: Receipt) => void
  state: State
  stored: Stored
}

type Sleep = {
  milliseconds: number
  resolve: () => void
  timer: ReturnType<typeof setTimeout> | undefined
}

export function host(options: host.Options): Host {
  const storage = options.storage
  const flights = new Map<string, Flight>()
  const aliases = new Map<string, Flight>()
  const sleeps = new Set<Sleep>()
  const counts: Counts = { claims: 0, deliveries: 0, drops: 0, resends: 0, restarts: 0, sends: 0 }
  let dozing = false

  const create = (fields: {
    claimed: boolean
    header: string
    key: string
    length: number
    note: string | null
    scope: string
    state: State
    stored: Stored
  }): Flight => {
    let resolve!: (response: Response) => void
    let reject!: (error: Error) => void
    let settle!: (receipt: Receipt) => void
    const response = new Promise<Response>((resolved, rejected) => {
      resolve = resolved
      reject = rejected
    })
    response.catch(() => undefined)
    const flight: Flight = {
      ...fields,
      body: undefined,
      chunks: [],
      closed: false,
      consumed: new Promise<Receipt>((resolved) => {
        settle = resolved
      }),
      failure: undefined,
      pulled: undefined,
      reject,
      resolve,
      response,
      settle,
      source: undefined,
    }
    flights.set(flight.stored.id, flight)
    return flight
  }

  const settled = (flight: Flight, receipt: Receipt): void => {
    if (flight.state.phase === 'applied' || flight.state.phase === 'abandoned') return
    flight.state = receipt === 'applied' ? { phase: 'applied' } : { phase: 'abandoned' }
    if (flights.get(flight.stored.id) === flight) flights.delete(flight.stored.id)
    for (const [dispatch, aliased] of aliases) if (aliased === flight) aliases.delete(dispatch)
    flight.reject(new Error('model handoff ' + flight.stored.id + ' was abandoned'))
    flight.closed = true
    flight.pulled?.()
    flight.pulled = undefined
    flight.body = undefined
    flight.settle(receipt)
  }

  const due = (flight: Flight): number => {
    const state = flight.state
    if (state.phase === 'sent' || state.phase === 'delivering')
      return state.at + options.deadlineMs()
    if (state.phase === 'recorded') return flight.stored.at + options.deadlineMs()
    return Infinity
  }

  const send = async (flight: Flight): Promise<void> => {
    const body = flight.body
    if (!body) throw new Error('model handoff ' + flight.stored.id + ' has no request body to send')
    const object = options.object()
    const attempt = flight.state.phase === 'recorded' ? flight.state.attempt : flight.stored.attempt
    const ticket: Ticket = {
      at: flight.stored.at,
      digest: flight.stored.digest,
      key: flight.key,
      length: flight.length,
      note: flight.note,
      scope: flight.scope,
    }
    await options.producer().send(
      {
        attempt,
        body: inline({
          body,
          dispatch: flight.stored.id,
          header: flight.header + JSON.stringify(ticket),
          object,
        })
          ? body
          : null,
        dispatch: flight.stored.id,
        header: flight.header,
        object,
        ticket,
        watched: options.watched(),
      },
      { contentType: 'v8' },
    )
    counts.sends++
    if (flight.state.phase === 'recorded') flight.state = { phase: 'sent', at: Date.now(), attempt }
    if ((await storage.getAlarm()) === null) await storage.setAlarm(due(flight))
  }

  const resend = async (flight: Flight): Promise<void> => {
    if (flight.state.phase !== 'sent') return
    const stored = { ...flight.stored, at: Date.now(), attempt: flight.state.attempt + 1 }
    flight.stored = stored
    flight.state = { phase: 'recorded', attempt: stored.attempt }
    counts.resends++
    await send(flight)
  }

  const doze = (): void => {
    dozing = true
    for (const entry of sleeps) {
      if (entry.timer !== undefined) clearTimeout(entry.timer)
      entry.timer = undefined
    }
  }

  const rouse = (): void => {
    if (!dozing) return
    dozing = false
    for (const entry of sleeps) entry.timer ??= setTimeout(entry.resolve, entry.milliseconds)
  }

  const drop = (scope: string): void => {
    for (const flight of [...flights.values()])
      if (flight.scope === scope && !flight.claimed) settled(flight, 'dropped')
  }

  return {
    counts,
    doze,
    drop,
    rouse,

    body(dispatch) {
      return flights.get(dispatch)?.body ?? null
    },

    async deliver(part) {
      const ticket = part.ticket
      const flight =
        flights.get(part.dispatch) ??
        aliases.get(part.dispatch) ??
        (() => {
          if (ticket === null || part.offset !== 0) return undefined
          const waiting = [...flights.values()].find(
            (other) =>
              other.claimed &&
              other.source === undefined &&
              other.scope === ticket.scope &&
              other.key === ticket.key &&
              other.length === ticket.length &&
              other.stored.digest === ticket.digest,
          )
          if (waiting) {
            aliases.set(part.dispatch, waiting)
            return waiting
          }
          return create({
            claimed: false,
            header: '',
            key: ticket.key,
            length: ticket.length,
            note: ticket.note,
            scope: ticket.scope,
            state: { phase: 'sent', at: ticket.at, attempt: part.attempt },
            stored: {
              at: ticket.at,
              attempt: part.attempt,
              digest: ticket.digest,
              id: part.dispatch,
            },
          })
        })()
      if (!flight && part.offset !== 0) {
        counts.restarts++
        return 'restart'
      }
      if (!flight || (flight.source !== undefined && flight.source !== part.dispatch)) {
        counts.drops++
        return 'dropped'
      }
      const admission = admit(flight.state, { part })
      if (admission.kind === 'drop') {
        counts.drops++
        return 'dropped'
      }
      if (admission.kind === 'restart') {
        counts.restarts++
        return 'restart'
      }
      if (admission.kind === 'duplicate')
        return flight.state.phase === 'delivered' ? await flight.consumed : 'accepted'
      counts.deliveries++
      flight.source = part.dispatch
      options.awake()
      rouse()
      if (admission.start && part.failure !== null) {
        flight.reject(new Error(part.failure))
        flight.state = { phase: 'delivered', attempt: part.attempt }
      } else if (admission.start) {
        const head = part.head!
        flight.state = { phase: 'delivering', at: Date.now(), attempt: part.attempt, delivered: 0 }
        flight.resolve(
          new Response(
            new ReadableStream<Uint8Array>(
              {
                async pull(controller) {
                  for (;;) {
                    const chunk = flight.chunks.shift()
                    if (chunk) {
                      controller.enqueue(chunk)
                      return
                    }
                    if (flight.failure) {
                      controller.error(flight.failure)
                      return
                    }
                    if (flight.closed) {
                      controller.close()
                      return
                    }
                    await new Promise<void>((resolve) => {
                      flight.pulled = resolve
                      options.idle()
                    })
                  }
                },
              },
              { highWaterMark: 0 },
            ),
            { headers: head.headers, status: head.status, statusText: head.statusText },
          ),
        )
      }
      if (flight.state.phase === 'delivering') {
        if (admission.bytes.byteLength) flight.chunks.push(admission.bytes)
        flight.state = {
          ...flight.state,
          at: Date.now(),
          delivered: flight.state.delivered + admission.bytes.byteLength,
        }
        if (admission.final) {
          flight.closed = true
          flight.state = { phase: 'delivered', attempt: part.attempt }
        }
        flight.pulled?.()
        flight.pulled = undefined
      }
      if (!flight.claimed) options.start({ note: flight.note, scope: flight.scope })
      return admission.final ? await flight.consumed : 'accepted'
    },

    async dispatch(request) {
      const body = request.body.slice()
      const digest = await sha256(body)
      const matching = [...flights.values()].find(
        (flight) =>
          flight.scope === request.scope &&
          !flight.claimed &&
          flight.key === request.key &&
          flight.length === body.byteLength &&
          flight.stored.digest === digest,
      )
      if (matching) matching.claimed = true
      drop(request.scope)
      const flight =
        matching ??
        create({
          claimed: false,
          header: request.header,
          key: request.key,
          length: body.byteLength,
          note: request.note ?? null,
          scope: request.scope,
          state: { phase: 'recorded', attempt: 1 },
          stored: { at: Date.now(), attempt: 1, digest, id: crypto.randomUUID() },
        })
      if (matching) counts.claims++
      flight.claimed = true
      flight.body = body
      flight.header = request.header
      const signal = request.signal
      if (signal.aborted) settled(flight, 'dropped')
      else signal.addEventListener('abort', () => settled(flight, 'dropped'), { once: true })
      let response: Response
      try {
        if (flight.state.phase === 'recorded') await send(flight)
        else if (due(flight) <= Date.now()) await resend(flight)
        if (flight.state.phase === 'sent') options.idle()
        response = await flight.response
      } catch (error) {
        settled(flight, 'dropped')
        throw error
      }
      if (!response.body) {
        settled(flight, 'applied')
        return response
      }
      const reader = response.body.getReader()
      return new Response(
        new ReadableStream<Uint8Array>({
          async pull(controller) {
            try {
              const chunk = await reader.read()
              if (chunk.done) {
                settled(flight, 'applied')
                controller.close()
              } else controller.enqueue(chunk.value)
            } catch (error) {
              settled(flight, 'dropped')
              controller.error(error)
            }
          },
          cancel(reason) {
            settled(flight, 'dropped')
            return reader.cancel(reason)
          },
        }),
        { status: response.status, statusText: response.statusText, headers: response.headers },
      )
    },

    async expire(state) {
      if (!flights.size) return { kind: 'idle' }
      if (!state.running || [...flights.values()].some((flight) => !flight.claimed))
        return { kind: 'resume' }
      const now = Date.now()
      let earliest = Infinity
      for (const flight of [...flights.values()]) {
        const at = due(flight)
        if (at > now) {
          earliest = Math.min(earliest, at)
          continue
        }
        if (flight.state.phase === 'sent') {
          await resend(flight)
          earliest = Math.min(earliest, due(flight))
          continue
        }
        flight.failure = new Error('model handoff ' + flight.stored.id + ' stopped delivering')
        flight.closed = true
        flight.pulled?.()
        flight.pulled = undefined
      }
      if (earliest !== Infinity) await storage.setAlarm(earliest)
      return { kind: 'deferred' }
    },

    sleep(milliseconds, signal) {
      rouse()
      return new Promise<void>((resolve) => {
        const entry: Sleep = {
          milliseconds,
          resolve: () => {
            sleeps.delete(entry)
            if (entry.timer !== undefined) clearTimeout(entry.timer)
            resolve()
          },
          timer: undefined,
        }
        sleeps.add(entry)
        if (signal.aborted) entry.resolve()
        else signal.addEventListener('abort', entry.resolve, { once: true })
        if (sleeps.has(entry)) entry.timer = setTimeout(entry.resolve, milliseconds)
      })
    },

    unclaimed() {
      return [...flights.values()].filter((flight) => !flight.claimed).map((flight) => flight.scope)
    },
  }
}

export declare namespace host {
  type Dispatch = {
    body: Uint8Array<ArrayBuffer>
    header: string
    key: string
    note?: string | undefined
    scope: string
    signal: AbortSignal
  }
  type Options = {
    awake(): void
    deadlineMs(): number
    idle(): void
    key(dispatch: unknown): string
    object(): string
    producer(): Producer
    start(flight: { note: string | null; scope: string }): void
    storage: Storage
    watched(): boolean
  }
  type Storage = {
    getAlarm(): Promise<number | null>
    setAlarm(at: number): Promise<void>
  }
}

async function sha256(body: Uint8Array<ArrayBuffer>): Promise<string> {
  return [...new Uint8Array(await crypto.subtle.digest('SHA-256', body))]
    .map((byte) => byte.toString(16).padStart(2, '0'))
    .join('')
}
