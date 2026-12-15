import { createServer, type Server } from 'node:http'
import { getRequestListener } from '@hono/node-server'
import type { Duplex } from 'node:stream'
import { WebSocketServer, type WebSocket } from 'ws'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import type { Config } from '../config/config.js'
import { Auth } from '../http/auth.js'
import { createHttpApp, type HttpDeps } from '../http/routes.js'
import { NodeGateway, type NodeGatewayShape, type NodeSession } from '../node/node-gateway.js'
import { EventApplier, type EventApplierShape } from '../node/event-applier.js'
import { Moves, type MovesShape } from '../move/moves.js'
import { CommandError, type PendingCommandsShape } from '../node/pending-commands.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'
import { nodeWire } from './wire.js'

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
 */

export interface RuntimeDeps {
  readonly config: Config
  readonly gateway: NodeGatewayShape
  readonly applier: EventApplierShape
  readonly moves: MovesShape
  readonly pending: PendingCommandsShape
  readonly debugLog: DebugLogShape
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

export const makeRuntime = (deps: RuntimeDeps) =>
  Effect.sync(() => {
    const { config } = deps
    let shuttingDown = false
    const sockets = new Set<Duplex>()
    const nodeSockets = new Set<WebSocket>()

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
        ws.once('close', () => nodeSockets.delete(ws))

        let closed = false
        const writer = {
          write: (text: string): Effect.Effect<void, CommandError> =>
            Effect.tryPromise({
              try: () =>
                new Promise<void>((resolve, reject) => {
                  if (closed || ws.readyState !== ws.OPEN) {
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

        void Effect.runPromise(
          deps.gateway.open({
            session,
            writer,
            handlers: {
              onAck: () => Effect.void,
              onInvalid: () => Effect.void,
              onEvent: () => Effect.void,
              onConnect: () => Effect.void,
              onDisconnect: () => Effect.void,
            },
          }),
        )

        ws.on('message', (data, isBinary) => {
          if (closed || shuttingDown) return
          void Effect.runPromise(
            handleFrame(data, isBinary, session).pipe(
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

        ws.on('close', () => {
          closed = true
          void Effect.runPromise(deps.gateway.close(session.nodeId, 'socket closed'))
        })
        ws.on('error', () => {
          closed = true
        })
      })
    }

    /** Parse one frame and route it to the fact it carries. */
    const handleFrame = (
      data: unknown,
      isBinary: boolean,
      session: NodeSession,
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

        const parsed = nodeWire.parse(text)
        if (parsed.kind === 'invalid') {
          yield* deps.debugLog.record({
            category: 'node',
            event: 'node.frame_invalid',
            message: `invalid frame: ${parsed.reason}`,
            nodeId: session.nodeId,
            data: { sample: text.slice(0, 256) },
          })
          return
        }

        if (parsed.kind === 'ack') {
          const matched = yield* deps.pending.resolve(parsed.ack, session.nodeId)
          if (!matched) {
            yield* deps.debugLog.record({
              category: 'node',
              event: 'node.ack_unmatched',
              message: `ack ${parsed.ack.id} did not match an outstanding command`,
              nodeId: session.nodeId,
            })
          }
          return
        }

        const outcome = yield* deps.applier.apply({
          event: parsed.event,
          context: { nodeId: session.nodeId, connectedAt: session.connectedAt },
        })
        if (!outcome.applied && outcome.reason !== undefined && config.debug.verbose) {
          yield* deps.debugLog.record({
            category: 'node',
            event: 'node.event_ignored',
            message: `event ignored: ${outcome.reason}`,
            nodeId: session.nodeId,
          })
        }

        // Movement facts live in the transaction, not the room view.
        switch (parsed.event._tag) {
          case 'move.result':
            yield* deps.moves.noteMoveResult({
              moveId: parsed.event.moveId,
              accepted: parsed.event.accepted,
              movedPlayerIds: parsed.event.movedPlayerIds,
              failedPlayerIds: parsed.event.failedPlayerIds,
            })
            break
          case 'move.completed':
            yield* deps.moves.noteCompleted({
              moveId: parsed.event.moveId,
              admittedPlayerIds: parsed.event.admittedPlayerIds,
            })
            break
          case 'player.leave':
            yield* deps.moves.noteDeparted({
              roomId: parsed.event.roomId,
              playerId: parsed.event.player,
            })
            break
          default:
            break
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

    return { start, stop, address } satisfies Runtime
  })

export type { Auth, DebugLog, Moves, EventApplier, NodeGateway }
