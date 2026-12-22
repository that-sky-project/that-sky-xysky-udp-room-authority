import { Context, Effect, Layer, Ref, Semaphore } from 'effect'
import { PROTOCOL_VERSION, ResultCode, NODE_ID_PATTERN, type AckFrame, type NodeFrame } from '@that-sky/qwd-protocol'
import { CommandError, type NodeConnection } from './pending-commands.js'
import { NodeRegistry, type NodeRegistryShape } from '../node/node-registry.js'
import { NodeWriters, type NodeWritersShape, type NodeWriter } from '../node/node-commands.js'
import { Auth, type AuthShape } from '../http/auth.js'
import { TOKEN_HEADER } from '../http/auth.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'

/**
 * Node admission over WebSocket.
 *
 * A node connects, authenticates, and identifies itself on the upgrade URL. The
 * three checks happen in this order and none of them can be skipped:
 *
 *   1. **Token.** An unauthenticated upgrade is refused with 401 before any
 *      socket state is allocated. The previous implementation accepted any
 *      connection, which let anyone claim an existing node id and receive that
 *      node's commands.
 *   2. **Identity.** A supplied node id must match the allowed pattern; a
 *      connection that supplies none gets a generated id. Reusing an id is how a
 *      node survives a reconnect, so it is permitted *only* with a valid token,
 *      and the newer socket wins.
 *   3. **Grace.** A reconnecting id within the grace window keeps its rooms; a
 *      new id starts empty.
 *
 * Everything after admission is translation: a WebSocket frame becomes either an
 * ack or an event, and the dispatcher above decides what it means.
 */

export interface NodeSession extends NodeConnection {
  readonly remoteAddress: string
  readonly protocolVersion: number
}

export interface NodeGatewayHandlers {
  /** An ack frame, already parsed and shape-checked. */
  readonly onAck: (input: {
    readonly session: NodeSession
    readonly ack: AckFrame
  }) => Effect.Effect<void>
  /** A node frame that failed its schema check; the caller reports the reason. */
  readonly onInvalid: (input: {
    readonly session: NodeSession
    readonly reason: string
    readonly raw: unknown
  }) => Effect.Effect<void>
  /** A node frame that passed its schema check. */
  readonly onFrame: (input: {
    readonly session: NodeSession
    readonly frame: NodeFrame
  }) => Effect.Effect<void>
  readonly onConnect: (session: NodeSession) => Effect.Effect<void>
  readonly onDisconnect: (input: {
    readonly session: NodeSession
    readonly reason: string
  }) => Effect.Effect<void>
}

export interface UpgradeDecision {
  readonly allowed: boolean
  readonly status?: number | undefined
  readonly message?: string | undefined
  readonly session?: NodeSession | undefined
}

export interface NodeGatewayShape {
  /** Decide whether an upgrade may proceed, before a socket exists. */
  readonly authorize: (input: {
    readonly url: string
    readonly authorization: string | undefined
    readonly tokenHeader: string | undefined
    readonly remoteAddress: string
  }) => Effect.Effect<UpgradeDecision>
  /** Register an accepted socket and begin translating its frames. */
  readonly open: (input: {
    readonly session: NodeSession
    readonly writer: NodeWriter
    readonly handlers: NodeGatewayHandlers
    readonly onSuperseded?: () => void
  }) => Effect.Effect<boolean>
  readonly close: (session: NodeSession, reason: string) => Effect.Effect<boolean>
  readonly isCurrent: (session: NodeSession) => boolean
  /** Apply local mirror mutations only while the socket still owns the node. */
  readonly whileCurrent: <A>(session: NodeSession, job: Effect.Effect<A>) => Effect.Effect<A | undefined>
  /** Reclaim local room state without racing the next registration. */
  readonly whileOffline: (nodeId: string, job: Effect.Effect<void>) => Effect.Effect<void>
  readonly sessions: () => Effect.Effect<ReadonlyArray<NodeSession>>
}

export class NodeGateway extends Context.Service<NodeGateway, NodeGatewayShape>()('qwd/NodeGateway') {}

/**
 * Parse the `node` query parameter.
 *
 * Returns `undefined` when absent so the caller can generate an id, and `null`
 * when present but invalid so the caller can refuse the connection: silently
 * replacing an invalid id hides a misconfigured node.
 */
export const parseNodeId = (url: URL): string | null | undefined => {
  const raw = url.searchParams.get('node')
  if (raw === null || raw === '') return undefined
  return NODE_ID_PATTERN.test(raw) ? raw : null
}

/**
 * Parse the protocol version, defaulting to the current one.
 *
 * The upgrade is the version negotiation point: a node that speaks another
 * protocol version is refused before a socket exists, because it would send
 * frames this manager cannot decode.
 */
export const parseProtocolVersion = (url: URL): number | undefined => {
  const raw = url.searchParams.get('v')
  if (raw === null || raw === '') return PROTOCOL_VERSION
  const value = Number(raw)
  return Number.isInteger(value) && value === PROTOCOL_VERSION ? value : undefined
}

export interface GatewayDeps {
  readonly nodes: NodeRegistryShape
  readonly writers: NodeWritersShape
  readonly auth: AuthShape
  readonly debugLog: DebugLogShape
}

export const makeNodeGateway = (deps: GatewayDeps) =>
  Effect.gen(function* () {
    const { nodes, writers, auth, debugLog } = deps
    const active = new Map<string, { session: NodeSession; onSuperseded?: () => void }>()
    const lifecycle = yield* Semaphore.make(1)
    const counter = yield* Ref.make(0)
    const lastEpoch = yield* Ref.make(0)
    const isCurrent = (session: NodeSession): boolean =>
      active.get(session.nodeId)?.session.connectedAt === session.connectedAt

    const authorize: NodeGatewayShape['authorize'] = (input) =>
      Effect.gen(function* () {
        // 1. Authentication first: nothing is allocated for a refused upgrade.
        const verdict = yield* Effect.result(
          auth.verify({
            authorization: input.authorization,
            tokenHeader: input.tokenHeader,
          }),
        )
        if (verdict._tag === 'Failure') {
          return { allowed: false, status: 401, message: verdict.failure.message } as const
        }

        let url: URL
        try {
          url = new URL(input.url, 'http://manager.local')
        } catch {
          return { allowed: false, status: 400, message: 'invalid request URL' } as const
        }
        if (url.pathname !== '/' && url.pathname !== '') {
          return { allowed: false, status: 404, message: 'route not found' } as const
        }

        // 2. Identity, refused rather than repaired when malformed.
        const requested = parseNodeId(url)
        if (requested === null) {
          return { allowed: false, status: 400, message: 'invalid node id' } as const
        }
        const protocolVersion = parseProtocolVersion(url)
        if (protocolVersion === undefined) {
          return { allowed: false, status: 400, message: 'invalid protocol version' } as const
        }

        const nodeId = requested ?? (yield* Effect.map(
          Ref.updateAndGet(counter, (value) => value + 1),
          (value) => `connection-${value}`,
        ))

        const connectedAt = yield* Ref.updateAndGet(lastEpoch, (previous) => Math.max(Date.now(), previous + 1))
        return {
          allowed: true,
          session: {
            nodeId,
            connectedAt,
            remoteAddress: input.remoteAddress,
            protocolVersion,
          },
        } as const
      })

    const open: NodeGatewayShape['open'] = (input) =>
      Effect.gen(function* () {
        const { session } = input
        const result = yield* lifecycle.withPermit(Effect.gen(function* () {
          const previous = active.get(session.nodeId)
          if (previous !== undefined && previous.session.connectedAt >= session.connectedAt) return { accepted: false } as const
          active.set(session.nodeId, input)
          yield* nodes.register(session)
          yield* writers.install(session, input.writer)
          yield* debugLog.record({
            category: 'node',
            event: 'node.connected',
            message: `node ${session.nodeId} connected`,
            nodeId: session.nodeId,
            data: {
              connectedAt: session.connectedAt,
              protocolVersion: session.protocolVersion,
              remoteAddress: session.remoteAddress,
              superseded: previous?.session.connectedAt ?? null,
            },
          })
          if (previous !== undefined) {
            yield* debugLog.record({
              category: 'node',
              event: 'node.superseded',
              message: `node ${session.nodeId} reconnected; closing the older socket`,
              nodeId: session.nodeId,
              data: { previousConnectedAt: previous.session.connectedAt, connectedAt: session.connectedAt },
            })
          }
          return { accepted: true, retire: previous?.onSuperseded } as const
        }))
        if (!result.accepted) return false
        if (result.retire !== undefined) yield* Effect.sync(result.retire)
        if (isCurrent(session)) yield* input.handlers.onConnect(session)
        return isCurrent(session)
      })

    const close: NodeGatewayShape['close'] = (session, reason) =>
      lifecycle.withPermit(Effect.gen(function* () {
        if (!isCurrent(session)) return false
        active.delete(session.nodeId)
        yield* writers.remove(session)
        yield* nodes.unregister(session.nodeId, session.connectedAt)
        yield* debugLog.record({
          category: 'node',
          event: 'node.disconnected',
          message: `node ${session.nodeId} disconnected (${reason})`,
          nodeId: session.nodeId,
          data: { reason, connectedAt: session.connectedAt },
        })
        return true
      }))

    const whileCurrent: NodeGatewayShape['whileCurrent'] = (session, job) =>
      lifecycle.withPermit(Effect.suspend(() => isCurrent(session) ? job : Effect.succeed(undefined)))
    const whileOffline: NodeGatewayShape['whileOffline'] = (nodeId, job) =>
      lifecycle.withPermit(Effect.suspend(() => active.has(nodeId) ? Effect.void : job))
    const sessions: NodeGatewayShape['sessions'] = () =>
      Effect.sync(() => [...active.values()].map(({ session }) => session))

    return { authorize, open, close, isCurrent, whileCurrent, whileOffline, sessions } satisfies NodeGatewayShape
  })

export const nodeGatewayLayer = () =>
  Layer.effect(
    NodeGateway,
    Effect.flatMap(
      Effect.all({ nodes: NodeRegistry, writers: NodeWriters, auth: Auth, debugLog: DebugLog }),
      (deps) => makeNodeGateway(deps),
    ),
  )

export { CommandError, ResultCode }
export { CommandError as GatewayError }
export { TOKEN_HEADER }
