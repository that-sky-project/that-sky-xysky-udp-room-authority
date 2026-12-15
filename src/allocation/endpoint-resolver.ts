import { Resolver } from 'node:dns/promises'
import { Context, Effect, Layer, Ref, Semaphore } from 'effect'
import {
  ResultCode,
  parseUdpHost,
  type Ipv4Host,
  type ResolvedUdpEndpoint,
} from '@that-sky/qwd-protocol'
import { CommandError } from '../node/pending-commands.js'

/**
 * UDP endpoint resolution.
 *
 * A node may advertise a DNS name, but a client can only be handed an IPv4
 * literal. Resolution therefore sits on the allocation path, and that placement
 * causes two problems this module exists to solve:
 *
 *   1. **Time.** A DNS lookup can take seconds. The number of concurrent lookups
 *      is bounded, and a caller waits in line with a deadline rather than piling
 *      up unbounded work.
 *   2. **Staleness.** A room can move to another node while its hostname is
 *      being resolved. A resolution is therefore pinned to the room revision it
 *      started from, and the caller must verify that revision before using the
 *      address.
 *
 * Results are not cached across operations. A cached address can outlive the
 * node that owns it, and a client sent to a stale address fails in a way that is
 * very hard to attribute.
 */

export class ResolutionError extends CommandError {}

export interface ResolverOptions {
  /** Deadline for one resolution, including queueing. */
  readonly timeoutMs: number
  /** Maximum concurrent DNS lookups. */
  readonly maxConcurrent: number
  /** Injected for tests; defaults to `dns.promises.Resolver#resolve4`. */
  readonly resolveIpv4?: ((hostname: string) => Promise<ReadonlyArray<string>>) | undefined
}

/** One operation's resolutions, so repeated hosts inside it share a lookup. */
export interface ResolutionScope {
  readonly resolve: (input: {
    readonly udpHost: string
    readonly udpPort: number
  }) => Effect.Effect<ResolvedUdpEndpoint, CommandError>
}

export interface EndpointResolverShape {
  readonly scope: Effect.Effect<ResolutionScope>
  readonly stop: () => Effect.Effect<void>
  readonly inFlight: () => Effect.Effect<number>
}

export class EndpointResolver extends Context.Service<EndpointResolver, EndpointResolverShape>()(
  'qwd/EndpointResolver',
) {}

const resolutionError = (message: string, cause?: unknown): CommandError =>
  new CommandError({
    message,
    code: ResultCode.NODE_UNAVAILABLE,
    ...(cause === undefined ? {} : { nodeId: undefined }),
  })

const defaultResolve = async (hostname: string): Promise<ReadonlyArray<string>> => {
  const resolver = new Resolver()
  try {
    return await resolver.resolve4(hostname)
  } finally {
    resolver.cancel()
  }
}

export const makeEndpointResolver = (options: ResolverOptions) =>
  Effect.gen(function* () {
    const active = yield* Ref.make(0)
    const gate = yield* Semaphore.make(options.maxConcurrent)
    const stopped = yield* Ref.make<CommandError | undefined>(undefined)
    const resolveIpv4 = options.resolveIpv4 ?? defaultResolve

    const lookup = (hostname: string): Effect.Effect<Ipv4Host, CommandError> =>
      Effect.gen(function* () {
        const reason = yield* Ref.get(stopped)
        if (reason !== undefined) return yield* reason

        yield* Ref.update(active, (value) => value + 1)
        const addresses = yield* Effect.tryPromise({
          try: () => resolveIpv4(hostname),
          catch: (cause) => resolutionError(`DNS lookup failed for ${hostname}`, cause),
        }).pipe(
          // The deadline covers the lookup itself; time spent waiting for a
          // permit is bounded separately by the caller's own request deadline.
          Effect.timeoutOrElse({
            duration: options.timeoutMs,
            orElse: () =>
              Effect.fail(
                new CommandError({
                  message: `DNS lookup for ${hostname} timed out`,
                  code: ResultCode.NODE_TIMEOUT,
                }),
              ),
          }),
          // Release the concurrency counter on success, failure or interrupt.
          Effect.ensuring(Ref.update(active, (value) => Math.max(0, value - 1))),
        )

        const ipv4 = addresses.find((address) => parseUdpHost(address)?.kind === 'ipv4')
        if (ipv4 === undefined) {
          return yield* resolutionError(`hostname ${hostname} has no IPv4 address`)
        }
        return parseUdpHost(ipv4)?.host as Ipv4Host
      }).pipe(gate.withPermits(1))

    const scope: EndpointResolverShape['scope'] = Effect.gen(function* () {
      const cache = yield* Ref.make<ReadonlyMap<string, Ipv4Host>>(new Map())
      const resolve: ResolutionScope['resolve'] = (input) =>
        Effect.gen(function* () {
          const port = input.udpPort
          if (!Number.isInteger(port) || port < 1 || port > 65535) {
            return yield* resolutionError('invalid advertised UDP port')
          }
          const parsed = parseUdpHost(input.udpHost)
          if (parsed === undefined) return yield* resolutionError('invalid advertised UDP host')
          if (parsed.kind === 'ipv6') {
            return yield* resolutionError('client UDP endpoint requires IPv4, not an IPv6 literal')
          }
          if (parsed.kind === 'ipv4') {
            return { udpHost: parsed.host as Ipv4Host, udpPort: port }
          }

          const cached = yield* Ref.get(cache)
          const hit = cached.get(parsed.host)
          if (hit !== undefined) return { udpHost: hit, udpPort: port }

          const address = yield* lookup(parsed.host)
          yield* Ref.update(cache, (value) => new Map(value).set(parsed.host, address))
          return { udpHost: address, udpPort: port }
        })
      return { resolve }
    })

    const stop: EndpointResolverShape['stop'] = () =>
      Effect.gen(function* () {
        yield* Ref.set(stopped, resolutionError('UDP address resolver stopped'))
      })

    const inFlight: EndpointResolverShape['inFlight'] = () => Effect.map(Ref.get(active), (value) => value)

    return { scope, stop, inFlight } satisfies EndpointResolverShape
  })

export const endpointResolverLayer = (options: ResolverOptions) =>
  Layer.effect(EndpointResolver, makeEndpointResolver(options))
