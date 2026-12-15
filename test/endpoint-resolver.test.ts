import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { makeEndpointResolver, type EndpointResolverShape } from '../src/allocation/endpoint-resolver.js'

const withResolver = <A, E>(
  options: { timeoutMs?: number; maxConcurrent?: number; dns?: (hostname: string) => Promise<ReadonlyArray<string>> },
  use: (resolver: EndpointResolverShape) => Effect.Effect<A, E>,
): Promise<A> =>
  Effect.runPromise(
    Effect.flatMap(
      makeEndpointResolver({
        timeoutMs: options.timeoutMs ?? 200,
        maxConcurrent: options.maxConcurrent ?? 4,
        ...(options.dns === undefined ? {} : { resolveIpv4: options.dns }),
      }),
      use,
    ),
  )

const resolveOne = (resolver: EndpointResolverShape, udpHost: string, udpPort = 7777) =>
  Effect.gen(function* () {
    const scope = yield* resolver.scope
    return yield* scope.resolve({ udpHost, udpPort })
  })

describe('literal addresses', () => {
  it('passes through an IPv4 literal without a lookup', async () => {
    let lookups = 0
    const endpoint = await withResolver(
      {
        dns: async () => {
          lookups += 1
          return []
        },
      },
      (resolver) => resolveOne(resolver, '1.2.3.4'),
    )
    expect(endpoint.udpHost).toBe('1.2.3.4')
    expect(endpoint.udpPort).toBe(7777)
    expect(lookups).toBe(0)
  })

  it('refuses an IPv6 literal because clients cannot use one', async () => {
    const result = await withResolver({}, (resolver) =>
      resolveOne(resolver, '::1').pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NODE_UNAVAILABLE)
  })

  it('refuses an invalid port', async () => {
    const result = await withResolver({}, (resolver) =>
      resolveOne(resolver, '1.2.3.4', 0).pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
  })

  it('refuses a host carrying a scheme', async () => {
    const result = await withResolver({}, (resolver) =>
      resolveOne(resolver, 'http://1.2.3.4').pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
  })
})

describe('hostname resolution', () => {
  it('resolves a name to an IPv4 literal', async () => {
    const endpoint = await withResolver(
      { dns: async () => ['9.9.9.9'] },
      (resolver) => resolveOne(resolver, 'play.example.com'),
    )
    expect(endpoint.udpHost).toBe('9.9.9.9')
  })

  it('refuses a name with no A record', async () => {
    const result = await withResolver(
      { dns: async () => ['::1'] },
      (resolver) => resolveOne(resolver, 'v6.example.com').pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.message).toContain('IPv4')
  })

  it('reports a lookup failure as unavailable', async () => {
    const result = await withResolver(
      {
        dns: async () => {
          throw Object.assign(new Error('nxdomain'), { code: 'ENOTFOUND' })
        },
      },
      (resolver) => resolveOne(resolver, 'missing.example.com').pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NODE_UNAVAILABLE)
  })

  it('times out a lookup that never answers', async () => {
    const result = await withResolver(
      {
        timeoutMs: 30,
        dns: () => new Promise<ReadonlyArray<string>>(() => {}),
      },
      (resolver) => resolveOne(resolver, 'slow.example.com').pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NODE_TIMEOUT)
  })

  it('caches one hostname inside a single scope', async () => {
    let lookups = 0
    const endpoints = await withResolver(
      {
        dns: async () => {
          lookups += 1
          return ['9.9.9.9']
        },
      },
      (resolver) =>
        Effect.gen(function* () {
          const scope = yield* resolver.scope
          const first = yield* scope.resolve({ udpHost: 'play.example.com', udpPort: 1 })
          const second = yield* scope.resolve({ udpHost: 'play.example.com', udpPort: 2 })
          return [first, second]
        }),
    )
    expect(lookups).toBe(1)
    expect(endpoints.map((endpoint) => endpoint.udpPort)).toEqual([1, 2])
  })

  it('does not cache across scopes', async () => {
    let lookups = 0
    await withResolver(
      {
        dns: async () => {
          lookups += 1
          return ['9.9.9.9']
        },
      },
      (resolver) =>
        Effect.gen(function* () {
          yield* resolveOne(resolver, 'play.example.com')
          yield* resolveOne(resolver, 'play.example.com')
        }),
    )
    expect(lookups).toBe(2)
  })
})

describe('lifecycle', () => {
  it('refuses a lookup after stop', async () => {
    const result = await withResolver({ dns: async () => ['9.9.9.9'] }, (resolver) =>
      Effect.gen(function* () {
        yield* resolver.stop()
        return yield* resolveOne(resolver, 'play.example.com').pipe(Effect.result)
      }),
    )
    expect(result._tag).toBe('Failure')
  })

  it('releases the concurrency counter when a lookup fails', async () => {
    const inFlight = await withResolver(
      {
        dns: async () => {
          throw new Error('boom')
        },
      },
      (resolver) =>
        Effect.gen(function* () {
          yield* resolveOne(resolver, 'a.example.com').pipe(Effect.result)
          return yield* resolver.inFlight()
        }),
    )
    expect(inFlight).toBe(0)
  })

  it('bounds concurrent lookups to the configured maximum', async () => {
    let concurrent = 0
    let peak = 0
    const inFlight = await withResolver(
      {
        maxConcurrent: 2,
        dns: async () => {
          concurrent += 1
          peak = Math.max(peak, concurrent)
          await new Promise((resolve) => setTimeout(resolve, 10))
          concurrent -= 1
          return ['9.9.9.9']
        },
      },
      (resolver) =>
        Effect.gen(function* () {
          const scope = yield* resolver.scope
          yield* Effect.all(
            Array.from({ length: 8 }, (_, index) =>
              scope.resolve({ udpHost: `host${index}.example.com`, udpPort: 1 }),
            ),
            { concurrency: 'unbounded' },
          )
          return yield* resolver.inFlight()
        }),
    )
    expect(peak).toBeLessThanOrEqual(2)
    expect(inFlight).toBe(0)
  })
})
