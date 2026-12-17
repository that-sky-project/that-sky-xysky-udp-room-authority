import { Context, Effect, Layer, Ref } from 'effect'
import { PROTOCOL_VERSION, ResultCode, NODE_ID_PATTERN, type AckFrame, type NodeFrame } from '@that-sky/qwd-protocol'
import { CommandError } from '../node/pending-commands.js'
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

export interface NodeSession {
  readonly nodeId: string
  readonly connectedAt: number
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
  }) => Effect.Effect<void>
  readonly close: (nodeId: string, reason: string) => Effect.Effect<void>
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
    const active = yield* Ref.make<ReadonlyMap<string, NodeSession>>(new Map())
    const counter = yield* Ref.make(0)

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

        return {
          allowed: true,
          session: {
            nodeId,
            connectedAt: Date.now(),
            remoteAddress: input.remoteAddress,
            protocolVersion,
          },
        } as const
      })

    const open: NodeGatewayShape['open'] = (input) =>
      Effect.gen(function* () {
        const { session } = input
        const superseded = yield* Ref.modify(
          active,
          (value: ReadonlyMap<string, NodeSession>): readonly [NodeSession | undefined, ReadonlyMap<string, NodeSession>] => {
            const previous = value.get(session.nodeId)
            return [previous, new Map(value).set(session.nodeId, session)]
          },
        )

        yield* nodes.register({
          nodeId: session.nodeId,
          connectedAt: session.connectedAt,
          remoteAddress: session.remoteAddress,
          protocolVersion: session.protocolVersion,
        })
        yield* writers.install(session.nodeId, input.writer)
        yield* debugLog.record({
          category: 'node',
          event: 'node.connected',
          message: `node ${session.nodeId} connected`,
          nodeId: session.nodeId,
          data: {
            connectedAt: session.connectedAt,
            protocolVersion: session.protocolVersion,
            remoteAddress: session.remoteAddress,
            superseded: superseded?.connectedAt ?? null,
          },
        })
        if (superseded !== undefined) {
          yield* debugLog.record({
            category: 'node',
            event: 'node.superseded',
            message: `node ${session.nodeId} reconnected; the newer socket owns the id`,
            nodeId: session.nodeId,
            data: { previousConnectedAt: superseded.connectedAt },
          })
        }
        yield* input.handlers.onConnect(session)
      })

    const close: NodeGatewayShape['close'] = (nodeId, reason) =>
      Effect.gen(function* () {
        const removed = yield* Ref.modify(
          active,
          (value: ReadonlyMap<string, NodeSession>): readonly [NodeSession | undefined, ReadonlyMap<string, NodeSession>] => {
            const current = value.get(nodeId)
            if (current === undefined) return [undefined, value]
            const next = new Map(value)
            next.delete(nodeId)
            return [current, next]
          },
        )
        if (removed === undefined) return
        yield* writers.remove(nodeId)
        yield* nodes.unregister(nodeId)
        yield* debugLog.record({
          category: 'node',
          event: 'node.disconnected',
          message: `node ${nodeId} disconnected (${reason})`,
          nodeId,
          data: { reason, connectedAt: removed.connectedAt },
        })
      })

    const sessions: NodeGatewayShape['sessions'] = () =>
      Effect.map(Ref.get(active), (value) => [...value.values()])

    return { authorize, open, close, sessions } satisfies NodeGatewayShape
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
