import { createServer, type Server } from 'node:http'
import { getRequestListener } from '@hono/node-server'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type WebSocket } from 'ws'
import { Effect } from 'effect'
import {
  ResultCode,
  commandFrame,
  encodeFrame,
  parseNodeFrame,
  pingFrame,
  type NodeFrame,
  type RoomId,
} from '@that-sky/qwd-protocol'
import type { Config } from '../config/config.js'
import { Auth } from '../http/auth.js'
import { createHttpApp, type HttpDeps } from '../http/routes.js'
import { NodeGateway, type NodeGatewayShape, type NodeSession } from '../node/node-gateway.js'
import { EventApplier, type EventApplierShape } from '../node/event-applier.js'
import { Moves, type MovesShape } from '../move/moves.js'
import type { MoveSchedulerShape } from '../move/scheduler.js'
import { CommandError, type PendingCommandsShape } from '../node/pending-commands.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'
import { NodeRegistry, type NodeRegistryShape } from '../node/node-registry.js'
import { Metrics, type MetricsShape } from '../metrics/metrics.js'

/**
 * The process boundary.
 *
 * Everything below this file is an Effect workflow; here it is run. One HTTP
 * server owns both the JSON surface and the WebSocket upgrade, because a node
 * and a caller must share a port and a shutdown sequence.
 *
 * The upgrade is handled on the raw socket rather than through a framework hook,
 * for one reason: authentication has to happen *before* a WebSocket exists. A
 * socket that is accepted and then closed has already allocated state for a peer
 * that should never have been admitted.
 *
 * Control plane v2 adds three transport-level behaviours here:
 *
 *   - **ping/pong**: the manager probes every live socket and measures its
 *     round-trip time. A node that stops answering is dropped, so a half-open
 *     TCP connection cannot keep a dead room visible.
 *   - **resync**: when a mirror frame breaks the sequence chain, the manager
 *     sends `room.resync` once (with a small backoff) instead of spamming it per
 *     offending frame.
 *   - **instant failure**: when a socket closes, every pending command addressed
 *     to that node fails at once rather than waiting out its timeout.
 */

export interface RuntimeDeps {
  readonly config: Config
  readonly gateway: NodeGatewayShape
  readonly applier: EventApplierShape
  readonly scheduler?: Pick<MoveSchedulerShape, 'runProtectedRoom'>
  readonly moves: MovesShape
  readonly pending: PendingCommandsShape
  readonly debugLog: DebugLogShape
  readonly nodes?: NodeRegistryShape | undefined
  readonly metrics?: MetricsShape | undefined
  readonly http: Omit<HttpDeps, 'config' | 'auth' | 'isShuttingDown'>
  readonly auth: HttpDeps['auth']
}

export interface Runtime {
  readonly start: Effect.Effect<void, CommandError>
  readonly stop: Effect.Effect<void>
  readonly address: Effect.Effect<{ host: string; port: number }>
}

/** Answer a refused upgrade with a raw HTTP response, before any WebSocket exists. */
export const rejectUpgrade = (socket: Duplex, status: number, message: string): void => {
  const body = `${JSON.stringify({ code: ResultCode.UNAUTHORIZED, data: { message } })}\n`
  socket.write(
    `HTTP/1.1 ${status} ${message}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
  )
  socket.destroy()
}

/** How long a node may stay silent before its socket is dropped. */
const NODE_SILENCE_LIMIT_MS = 20_000
/** How often a live node is probed. */
const PING_INTERVAL_MS = 4_000
/** Minimum spacing between two resync requests for the same room. */
const RESYNC_BACKOFF_MS = 1_000
/**
 * Ids used by manager-initiated control commands and pings that nobody waits on.
 *
 * Live commands are allocated from 1 upward, so these values are never handed
 * to a correlated command. A counter is used instead of a fixed constant so
 * every frame carries a distinct id — the node caches command results by id
 * and rejects a reused id whose content differs (e.g. a later resync for a
 * different room, or a later ping with a new timestamp).
 */
const UNCORRELATED_ID_BASE = Number.MAX_SAFE_INTEGER - 1_000_000
let uncorrelatedSequence = UNCORRELATED_ID_BASE
const nextUncorrelatedId = (): number => {
  uncorrelatedSequence = uncorrelatedSequence >= Number.MAX_SAFE_INTEGER
    ? UNCORRELATED_ID_BASE
    : uncorrelatedSequence + 1
  return uncorrelatedSequence
}

const nowMs = (): number => Date.now()

export const makeRuntime = (deps: RuntimeDeps) =>
  Effect.sync(() => {
    const { config } = deps
    let shuttingDown = false
    const sockets = new Set<Duplex>()
    const nodeSockets = new Set<WebSocket>()
    const reclaims = new Map<string, { connectedAt: number; timer: ReturnType<typeof setTimeout> }>()
    const cancelReclaim = (nodeId: string) => {
      const pendingReclaim = reclaims.get(nodeId)
      if (pendingReclaim !== undefined) clearTimeout(pendingReclaim.timer)
      reclaims.delete(nodeId)
    }
    /** Last time any frame (including pong) arrived on each socket. */
    const lastActivity = new WeakMap<WebSocket, number>()
    /** Per-socket: rooms for which a resync was recently requested. */
    const resyncRequestedAt = new WeakMap<WebSocket, Map<string, number>>()

    const app = createHttpApp({
      config,
      auth: deps.auth,
      isShuttingDown: () => shuttingDown,
      ...deps.http,
    })

    // The adapter is what turns a node request into the Web `Request` Hono
    // expects; calling `app.fetch` with a node request directly hangs.
    const server: Server = createServer(getRequestListener(app.fetch))

    const nodeServer = new WebSocketServer({
      noServer: true,
      maxPayload: 512 * 1024,
      perMessageDeflate: false,
    })

    server.on('connection', (socket) => {
      sockets.add(socket)
      socket.once('close', () => sockets.delete(socket))
    })

    server.on('upgrade', (request, socket, head) => {
      if (shuttingDown) {
        rejectUpgrade(socket, 503, 'shutting down')
        return
      }

      void Effect.runPromise(
        deps.gateway.authorize({
          url: request.url ?? '/',
          authorization: request.headers.authorization,
          tokenHeader:
            typeof request.headers['x-api-token'] === 'string'
              ? request.headers['x-api-token']
              : undefined,
          remoteAddress: request.socket.remoteAddress ?? '',
        }),
      )
        .then((decision) => {
          if (!decision.allowed || decision.session === undefined) {
            rejectUpgrade(socket, decision.status ?? 401, decision.message ?? 'unauthorized')
            return
          }
          accept(socket, request, head, decision.session)
        })
        .catch(() => rejectUpgrade(socket, 500, 'upgrade failed'))
    })

    /** Complete the handshake and start translating frames. */
    const accept = (
      socket: Duplex,
      request: Parameters<WebSocketServer['handleUpgrade']>[0],
      head: Buffer,
      session: NodeSession,
    ): void => {
      nodeServer.handleUpgrade(request, socket, head, (ws) => {
        nodeSockets.add(ws)
        lastActivity.set(ws, nowMs())
        ws.once('close', () => nodeSockets.delete(ws))

        let closed = false
        const retire = () => {
          closed = true
          ws.terminate()
        }
        const writer = {
          write: (text: string): Effect.Effect<void, CommandError> =>
            Effect.tryPromise({
              try: () =>
                new Promise<void>((resolve, reject) => {
                  if (closed || ws.readyState !== ws.OPEN || !deps.gateway.isCurrent(session)) {
                    reject(
                      new CommandError({
                        message: 'node socket is closed',
                        code: ResultCode.NODE_UNAVAILABLE,
                        nodeId: session.nodeId,
                      }),
                    )
                    return
                  }
                  // ws reports success with `null`, not `undefined`.
                  ws.send(text, (error) => (error == null ? resolve() : reject(error)))
                }),
              catch: (cause) =>
                new CommandError({
                  message: `node write failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                  code: ResultCode.NODE_UNAVAILABLE,
                  nodeId: session.nodeId,
                }),
            }),
          bufferedBytes: () => ws.bufferedAmount,
        }

        const opened = Effect.runPromise(
          deps.gateway.open({
            session,
            writer,
            onSuperseded: retire,
            handlers: {
              onAck: () => Effect.void,
              onInvalid: () => Effect.void,
              onFrame: () => Effect.void,
              onConnect: () => Effect.sync(() => cancelReclaim(session.nodeId)),
              onDisconnect: () => Effect.void,
            },
          }),
        ).then((accepted) => {
          if (!accepted) retire()
          return accepted
        })

        ws.on('message', (data, isBinary) => {
          if (closed || shuttingDown) return
          lastActivity.set(ws, nowMs())
          void Effect.runPromise(
            Effect.gen(function* () {
              if (!(yield* Effect.promise(() => opened)) || closed || shuttingDown || !deps.gateway.isCurrent(session)) return
              yield* handleFrame(data, isBinary, session, ws)
            }).pipe(
              // A frame that cannot be processed is a fact worth keeping: it is
              // the difference between "the node sent nonsense" and "the manager
              // threw it away".
              Effect.catch((error: CommandError) =>
                deps.debugLog.record({
                  category: 'node',
                  event: 'node.frame_failed',
                  message: `frame processing failed: ${error.message}`,
                  nodeId: session.nodeId,
                }),
              ),
            ),
          )
        })

        ws.on('pong', () => {
          lastActivity.set(ws, nowMs())
        })

        ws.on('close', () => {
          closed = true
          void Effect.runPromise(
            Effect.gen(function* () {
              yield* Effect.promise(() => opened)
              const removed = yield* deps.gateway.close(session, 'socket closed')
              yield* deps.pending.failConnection(
                session,
                new CommandError({
                  message: `node ${session.nodeId} connection closed`,
                  code: ResultCode.NODE_UNAVAILABLE,
                  nodeId: session.nodeId,
                }),
              )
              if (removed && !shuttingDown) scheduleReclaim(session)
            }),
          )
        })
        ws.on('error', retire)
      })
    }

    const scheduleReclaim = ({ nodeId, connectedAt }: NodeSession) => {
      const previous = reclaims.get(nodeId)
      if (previous !== undefined && previous.connectedAt >= connectedAt) return
      cancelReclaim(nodeId)
      const timer = setTimeout(() => {
        const reclaim = deps.gateway.whileOffline(nodeId, Effect.gen(function* () {
          if (shuttingDown || reclaims.get(nodeId)?.timer !== timer) return
          const rooms = yield* deps.http.rooms.roomsOfNode(nodeId)
          const orphaned = rooms.filter((room) => room.epoch <= connectedAt)
          for (const room of orphaned) {
            yield* deps.http.rooms.removeRoom(room.roomId)
            yield* deps.http.telemetry.forget(room.roomId)
          }
          if (orphaned.length > 0) {
            yield* deps.debugLog.record({
              category: 'room',
              event: 'room.reclaimed',
              message: `reclaimed ${orphaned.length} room(s) from disconnected node ${nodeId}`,
              nodeId,
              data: { connectedAt },
            })
          }
        }))
        void Effect.runPromise(reclaim).finally(() => {
          if (reclaims.get(nodeId)?.timer === timer) reclaims.delete(nodeId)
        }).catch(() => undefined)
      }, config.nodes.graceMs).unref()
      reclaims.set(nodeId, { connectedAt, timer })
    }

    /** Ask a node for a fresh snapshot; rate-limited per room. */
    const requestResync = (ws: WebSocket, session: NodeSession, roomId: RoomId): Effect.Effect<void> =>
      Effect.gen(function* () {
        let requested = resyncRequestedAt.get(ws)
        if (requested === undefined) {
          requested = new Map()
          resyncRequestedAt.set(ws, requested)
        }
        const now = nowMs()
        if (now - (requested.get(roomId) ?? 0) < RESYNC_BACKOFF_MS) return
        requested.set(roomId, now)
        if (ws.readyState !== ws.OPEN) return
        // A resync is an uncorrelated side-channel command: it is sent with a
        // reserved id that is never tracked as a pending command.
        ws.send(
          encodeFrame(commandFrame(nextUncorrelatedId(), { _tag: 'room.resync', roomId, reason: 'sequence_gap' })),
          () => undefined,
        )
        if (deps.metrics !== undefined) yield* deps.metrics.increment('mirrorResyncs')
        yield* deps.debugLog.record({
          category: 'telemetry',
          event: 'mirror.resync_requested',
          message: `requested a full snapshot for ${roomId}`,
          roomId,
          nodeId: session.nodeId,
        })
      })

    /** Parse one frame and route it to the fact it carries. */
    const handleFrame = (
      data: unknown,
      isBinary: boolean,
      session: NodeSession,
      ws: WebSocket,
    ): Effect.Effect<void, CommandError> =>
      Effect.gen(function* () {
        if (isBinary) {
          yield* deps.debugLog.record({
            category: 'node',
            event: 'node.frame_rejected',
            message: 'binary frame rejected',
            nodeId: session.nodeId,
          })
          return
        }
        const text = Buffer.isBuffer(data)
          ? data.toString('utf8')
          : Buffer.from(data as ArrayBuffer).toString('utf8')

        const parsed = parseNodeFrame(text)
        if (!parsed.ok) {
          yield* deps.debugLog.record({
            category: 'node',
            event: 'node.frame_invalid',
            message: `invalid frame: ${parsed.message}`,
            nodeId: session.nodeId,
            data: { sample: text.slice(0, 256) },
          })
          return
        }

        const frame: NodeFrame = parsed.frame
        if (frame._tag === 'ack') {
          const matched = yield* deps.gateway.whileCurrent(session, deps.pending.resolve(frame, session))
          if (matched === undefined) return
          // Acks for manager-initiated uncorrelated commands (room.resync,
          // room.id_conflict, pings) are expected and were never tracked as
          // pending; recording them as unmatched would only spam the log.
          if (!matched && frame.id < UNCORRELATED_ID_BASE) {
            yield* deps.debugLog.record({
              category: 'node',
              event: 'node.ack_unmatched',
              message: `ack ${frame.id} did not match an outstanding command`,
              nodeId: session.nodeId,
            })
          }
          return
        }

        if (frame._tag === 'pong') {
          const rtt = Math.max(0, nowMs() - frame.echo)
          yield* deps.gateway.whileCurrent(session, Effect.gen(function* () {
            if (deps.nodes !== undefined) yield* deps.nodes.noteRtt(session.nodeId, rtt, session.connectedAt)
            if (deps.metrics !== undefined) yield* deps.metrics.setLabeledGauge('nodeRttMs', [session.nodeId], rtt)
          }))
          return
        }

        const outcome = yield* deps.gateway.whileCurrent(session, deps.applier.apply({ frame, context: session }))
        if (outcome === undefined) return
        if (outcome.conflict) {
          // Tell the node its room id is taken; it regenerates and re-announces.
          if (frame._tag === 'hello') {
            ws.send(
              encodeFrame(commandFrame(nextUncorrelatedId(), { _tag: 'room.id_conflict', roomId: frame.roomId })),
              () => undefined,
            )
          }
          return
        }
        if (!outcome.applied) {
          if (outcome.resync && frame._tag !== 'hello') {
            const roomId =
              frame._tag === 'snapshot'
                ? frame.state.roomId
                : frame._tag === 'delta'
                  ? frame.roomId
                  : undefined
            if (roomId !== undefined) yield* requestResync(ws, session, roomId)
          }
          if (outcome.reason !== undefined && config.debug.verbose) {
            yield* deps.debugLog.record({
              category: 'node',
              event: 'node.frame_ignored',
              message: `frame ignored: ${outcome.reason}`,
              nodeId: session.nodeId,
              data: { connectedAt: session.connectedAt, frameType: frame._tag },
            })
          }
          return
        }

        // Movement facts live in the transaction, not the room view.
        if (frame._tag === 'notify') {
          switch (frame.event._tag) {
            case 'move.result':
              yield* deps.moves.noteMoveResult(frame.event)
              break
            case 'move.completed':
              yield* deps.moves.noteCompleted({
                moveId: frame.event.moveId,
                admittedPlayerIds: frame.event.admittedPlayerIds,
              })
              break
            default:
              break
          }
        }
        if (frame._tag === 'delta') {
          const removed = frame.remove
          if (removed.length > 0) {
            // The source of a move is told when its players left through the
            // mirror's removals; report each one to the move layer.
            for (const playerId of removed) {
              yield* deps.moves.noteDeparted({ roomId: frame.roomId, playerId })
            }
          }
          for (const player of frame.upsert) {
            if (player.status === 'MOVING') {
              // A MOVING status means the node handed this player over to the
              // migration flow; it has left this room's active roster even if
              // the source ENet session has not disconnected yet.
              yield* deps.moves.noteDeparted({ roomId: frame.roomId, playerId: player.playerId })
            }
          }
        }
        if (frame._tag === 'snapshot') {
          for (const player of frame.state.players) {
            if (player.status === 'MOVING') {
              yield* deps.moves.noteDeparted({ roomId: frame.state.roomId, playerId: player.playerId })
            }
          }
        }
        if (frame._tag === 'delta' || frame._tag === 'snapshot') {
          // Target arrivals and source departures can land in either order;
          // re-check active transactions after the mirror has been updated.
          yield* (deps.moves.reconcile?.() ?? Effect.void)
          if (!shuttingDown && deps.scheduler !== undefined) {
            yield* deps.scheduler.runProtectedRoom(frame._tag === 'delta' ? frame.roomId : frame.state.roomId)
          }
        }
      })

    const start: Effect.Effect<void, CommandError> = Effect.callback<void, CommandError>((resume) => {
      const onError = (error: Error): void => {
        resume(
          Effect.fail(
            new CommandError({
              message: `listen on ${config.http.host}:${config.http.port} failed: ${error.message}`,
              code: ResultCode.INTERNAL,
            }),
          ),
        )
      }
      server.once('error', onError)
      server.listen(config.http.port, config.http.host, () => {
        server.off('error', onError)
        resume(Effect.void)
      })
      return Effect.sync(() => {
        server.off('error', onError)
      })
    })

    const stop = Effect.promise(
      () =>
        new Promise<void>((resolve) => {
          shuttingDown = true
          for (const nodeId of reclaims.keys()) cancelReclaim(nodeId)
          for (const ws of nodeSockets) ws.close(1001, 'manager shutting down')
          // A peer that ignores the close frame is terminated, so shutdown does
          // not depend on a remote node behaving correctly.
          const force = setTimeout(() => {
            for (const ws of nodeSockets) ws.terminate()
            for (const socket of sockets) socket.destroy()
          }, 2_000)
          force.unref()
          server.closeIdleConnections()
          server.close(() => {
            clearTimeout(force)
            resolve()
          })
        }),
    )

    const address = Effect.sync(() => {
      const bound = server.address()
      return typeof bound === 'object' && bound !== null
        ? { host: bound.address, port: bound.port }
        : { host: config.http.host, port: config.http.port }
    })

    /** Probe every node socket and drop one that has been silent too long. */
    const heartbeat = setInterval(() => {
      if (shuttingDown) return
      const now = nowMs()
      for (const ws of nodeSockets) {
        if (ws.readyState !== ws.OPEN) continue
        if (now - (lastActivity.get(ws) ?? now) > NODE_SILENCE_LIMIT_MS) {
          // Half-open socket: terminate so the node list stops advertising it.
          ws.terminate()
          continue
        }
        try {
          ws.ping()
          ws.send(encodeFrame(pingFrame({ id: nextUncorrelatedId(), at: now })), () => undefined)
        } catch {
          ws.terminate()
        }
      }
    }, PING_INTERVAL_MS)
    heartbeat.unref()

    return {
      start,
      stop: Effect.ensuring(stop, Effect.sync(() => clearInterval(heartbeat))),
      address,
    } satisfies Runtime
  })

export type { Auth, DebugLog, Moves, EventApplier, NodeGateway }
