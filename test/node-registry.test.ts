import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { makeNodeRegistry, type NodeHealth, type NodeRegistryShape } from '../src/node/node-registry.js'
import { ResultCode } from '@that-sky/qwd-protocol'

const OPTIONS = {
  staleMs: 1_000,
  backpressureLimitBytes: 1_000,
  circuitOpenMs: 500,
  failureThreshold: 3,
}

const withRegistry = <A>(use: (registry: NodeRegistryShape) => Effect.Effect<A>): Promise<A> =>
  Effect.runPromise(Effect.flatMap(makeNodeRegistry(OPTIONS), use))

const register = (registry: NodeRegistryShape, nodeId = 'n1', connectedAt = 100) =>
  registry.register({ nodeId, connectedAt, remoteAddress: '127.0.0.1', protocolVersion: 1 })

describe('registration', () => {
  it('registers a connected node', async () => {
    const health = await withRegistry((registry) => register(registry))
    expect(health.connected).toBe(true)
    expect(health.consecutiveFailures).toBe(0)
  })

  it('unregisters and reports what was removed', async () => {
    const result = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        const removed = yield* registry.unregister('n1')
        const missing = yield* registry.unregister('n1')
        return { removed, missing }
      }),
    )
    expect(result.removed?.nodeId).toBe('n1')
    expect(result.missing).toBeUndefined()
  })

  it('clears every failure marker on reconnect', async () => {
    const health = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteFailure('n1', Date.now())
        yield* registry.noteFailure('n1', Date.now())
        yield* registry.noteFailure('n1', Date.now())
        yield* registry.noteBackpressure('n1', 5_000)
        yield* register(registry, 'n1', 200)
        return (yield* registry.node('n1')) as NodeHealth
      }),
    )
    expect(health.consecutiveFailures).toBe(0)
    expect(health.backpressureBytes).toBe(0)
    expect(health.circuitOpenUntil).toBe(0)
    expect(health.connectedAt).toBe(200)
  })

  it('keeps the known room count across a reconnect', async () => {
    const count = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.setRoomCount('n1', 3)
        yield* register(registry, 'n1', 200)
        return (yield* registry.node('n1'))?.roomCount
      }),
    )
    expect(count).toBe(3)
  })
})

describe('admission', () => {
  it('admits a healthy node', async () => {
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        return yield* registry.admission('n1', Date.now())
      }),
    )
    expect(verdict.allowed).toBe(true)
  })

  it('refuses an unknown node', async () => {
    const verdict = await withRegistry((registry) => registry.admission('ghost', Date.now()))
    expect(verdict).toEqual({ allowed: false, reason: 'not_connected' })
  })

  it('refuses a draining node', async () => {
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteEvent('n1', { draining: true })
        return yield* registry.admission('n1', Date.now())
      }),
    )
    expect(verdict.reason).toBe('draining')
  })

  it('refuses a node whose heartbeat lapsed', async () => {
    const now = Date.now()
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        return yield* registry.admission('n1', now + 5_000)
      }),
    )
    expect(verdict.reason).toBe('stale')
  })

  it('refuses a node under backpressure', async () => {
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteBackpressure('n1', 5_000)
        return yield* registry.admission('n1', Date.now())
      }),
    )
    expect(verdict.reason).toBe('circuit_open')
  })

  it('reports backpressure separately when the circuit is already closed', async () => {
    const now = Date.now()
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteBackpressure('n1', 5_000)
        // After the cooldown the circuit is closed but the buffer is still full.
        return yield* registry.admission('n1', now + OPTIONS.circuitOpenMs + 1)
      }),
    )
    expect(verdict.reason).toBe('backpressure')
  })

  it('opens the circuit after the configured number of failures', async () => {
    const now = Date.now()
    const result = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteFailure('n1', now)
        yield* registry.noteFailure('n1', now)
        const beforeThreshold = yield* registry.admission('n1', now)
        yield* registry.noteFailure('n1', now)
        const afterThreshold = yield* registry.admission('n1', now)
        return { beforeThreshold, afterThreshold }
      }),
    )
    expect(result.beforeThreshold.allowed).toBe(true)
    expect(result.afterThreshold.reason).toBe('circuit_open')
  })

  it('closes the circuit after a success', async () => {
    const now = Date.now()
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        for (let index = 0; index < 3; index += 1) yield* registry.noteFailure('n1', now)
        yield* registry.noteSuccess('n1')
        return yield* registry.admission('n1', now)
      }),
    )
    expect(verdict.allowed).toBe(true)
  })

  it('closes the circuit once the cooldown elapses', async () => {
    const now = Date.now()
    const verdict = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        for (let index = 0; index < 3; index += 1) yield* registry.noteFailure('n1', now)
        return yield* registry.admission('n1', now + OPTIONS.circuitOpenMs + 1)
      }),
    )
    expect(verdict.allowed).toBe(true)
  })

  it('turns a refusal into a typed error', async () => {
    const result = await withRegistry((registry) =>
      registry.requireCommand('ghost', Date.now()).pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NODE_UNAVAILABLE)
  })

  it('lists only admittable nodes', async () => {
    const now = Date.now()
    const ids = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry, 'good', 1)
        yield* register(registry, 'draining', 2)
        yield* registry.noteEvent('draining', { draining: true })
        return (yield* registry.admittable(now)).map((entry) => entry.nodeId)
      }),
    )
    expect(ids).toEqual(['good'])
  })
})

describe('liveness reporting', () => {
  it('reports a node that has gone silent', async () => {
    const now = Date.now()
    const lapsed = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        return yield* registry.lapsed(now + 5_000)
      }),
    )
    expect(lapsed).toEqual(['n1'])
  })

  it('does not report a recently active node', async () => {
    const lapsed = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        return yield* registry.lapsed(Date.now())
      }),
    )
    expect(lapsed).toEqual([])
  })

  it('records domain-node status from an event', async () => {
    const health = await withRegistry((registry) =>
      Effect.gen(function* () {
        yield* register(registry)
        yield* registry.noteEvent('n1', { isDomainNode: true, load: 0.5 })
        return yield* registry.node('n1')
      }),
    )
    expect(health?.isDomainNode).toBe(true)
    expect(health?.load).toBe(0.5)
  })
})
