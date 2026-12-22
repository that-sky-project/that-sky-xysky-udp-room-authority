import { Hono } from 'hono'
import { Effect, Result, Schema } from 'effect'
import {
  ResultCode,
  ROOM_CAPACITY,
  httpStatusForCode,
  wirePlayerId,
  wireRoomId,
  type LevelId,
} from '@that-sky/qwd-protocol'
import type { Config } from '../config/config.js'
import { reader } from '../config/decode.js'
import type { AuthShape } from './auth.js'
import { TOKEN_HEADER } from './auth.js'
import type { AllocationShape } from '../allocation/allocation.js'
import type { RoomStoreShape } from '../domain/room-store.js'
import type { TelemetryStoreShape } from '../domain/telemetry-store.js'
import type { NodeRegistryShape } from '../node/node-registry.js'
import type { MetricsShape } from '../metrics/metrics.js'
import type { EndpointResolverShape } from '../allocation/endpoint-resolver.js'
import type { DebugLogShape } from './debug-log.js'
import type { MovesShape } from '../move/moves.js'

/**
 * HTTP surface.
 *
 * Every route is authenticated, including health and metrics. That is a
 * deliberate choice: an open health endpoint tells an attacker whether the
 * service exists, and an open metrics endpoint leaks the whole cluster shape.
 * A monitor that needs to scrape gets the token like any other client.
 *
 * Responses have one shape: `{ code, data }`. The `code` is the shared result
 * code, and the HTTP status is derived from it so a caller can choose either.
 * Allocation is the one exception and always answers 200 with the code in the
 * body, because that is the contract the game backend already speaks.
 */

export interface HttpDeps {
  readonly config: Config
  readonly auth: AuthShape
  readonly allocation: AllocationShape
  readonly rooms: RoomStoreShape
  readonly telemetry: TelemetryStoreShape
  readonly nodes: NodeRegistryShape
  readonly metrics: MetricsShape
  readonly endpoints: EndpointResolverShape
  readonly debugLog: DebugLogShape
  readonly moves: MovesShape
  readonly isShuttingDown: () => boolean
}

/** JSON body limits come from configuration, not from the framework default. */
const readJson = async (request: Request, limit: number): Promise<unknown> => {
  const text = await request.text()
  if (Buffer.byteLength(text, 'utf8') > limit) {
    throw new BodyTooLarge()
  }
  if (text.trim() === '') return undefined
  return JSON.parse(text) as unknown
}

class BodyTooLarge extends Error {
  public constructor() {
    super('request body too large')
  }
}

const AllocationRequest = Schema.Struct({
  playerId: wirePlayerId,
  region: Schema.optional(Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(32))),
  level: Schema.optional(
    Schema.Number.check(
      Schema.isInt(),
      Schema.isGreaterThan(0),
      Schema.isLessThanOrEqualTo(0xffffffff),
    ),
  ),
})

const BatchLookup = Schema.Struct({
  playerIds: Schema.Array(wirePlayerId).check(Schema.isMinLength(1), Schema.isMaxLength(1_000)),
})

const DebugMoveRequest = Schema.Struct({
  sourceRoomId: wireRoomId,
  targetRoomId: wireRoomId,
  // An operator may move a whole room. The native move packet carries at most
  // seven players, so the manager batches anything larger.
  playerIds: Schema.Array(wirePlayerId).check(
    Schema.isMinLength(1),
    Schema.isMaxLength(ROOM_CAPACITY),
  ),
  reason: Schema.optional(Schema.String.check(Schema.isMaxLength(64))),
})

type AllocationBody = typeof AllocationRequest.Type
type BatchLookupBody = typeof BatchLookup.Type
type DebugMoveBody = typeof DebugMoveRequest.Type

const readAllocation = reader<AllocationBody>(AllocationRequest, { strictKeys: true })
const readBatch = reader<BatchLookupBody>(BatchLookup, { strictKeys: true })
const readDebugMove = reader<DebugMoveBody>(DebugMoveRequest, { strictKeys: true })

/** Run an Effect and turn its typed failure into a response code. */
const respond = async (
  effect: Effect.Effect<unknown, { code: number; message: string }>,
): Promise<{ code: number; data?: unknown }> => {
  const result = await Effect.runPromise(Effect.result(effect))
  return Result.isSuccess(result)
    ? { code: ResultCode.OK, data: result.success }
    : { code: result.failure.code, data: { message: result.failure.message } }
}

export const createHttpApp = (deps: HttpDeps): Hono => {
  const app = new Hono()

  /** Authentication runs before routing, so no route can accidentally skip it. */
  app.use('*', async (context, next): Promise<Response | void> => {
    if (deps.isShuttingDown()) {
      return context.json({ code: ResultCode.NODE_UNAVAILABLE, data: { message: 'shutting down' } }, 503)
    }
    const outcome = await Effect.runPromise(
      Effect.result(
        deps.auth.verify({
          authorization: context.req.header('authorization'),
          tokenHeader: context.req.header(TOKEN_HEADER),
        }),
      ),
    )
    if (Result.isFailure(outcome)) {
      return context.json(
        { code: ResultCode.UNAUTHORIZED, data: { message: outcome.failure.message } },
        401,
      )
    }
    await next()
    return undefined
  })

  const fail = (
    context: { json: (body: unknown, status: 400 | 401 | 403 | 404 | 409 | 413 | 500 | 503 | 504) => Response },
    code: number,
    message: string,
  ): Response => {
    const status = httpStatusForCode(code)
    const safe = status === 200 ? 400 : status
    return context.json({ code, data: { message } }, safe as 400)
  }

  /** Allocation keeps its historical 200-with-code contract. */
  app.post(deps.config.http.allocatePath, async (context): Promise<Response> => {
    let payload: unknown
    try {
      payload = await readJson(context.req.raw, deps.config.http.maxBodyBytes)
    } catch (error) {
      if (error instanceof BodyTooLarge) return fail(context, ResultCode.PAYLOAD_TOO_LARGE, error.message)
      return fail(context, ResultCode.BAD_REQUEST, 'invalid JSON body')
    }
    const decoded = readAllocation(payload)
    if (Result.isFailure(decoded)) {
      return context.json({
        code: ResultCode.BAD_REQUEST,
        data: { message: decoded.failure },
      })
    }
    const reply = await respond(
      deps.allocation.allocate({
        playerId: decoded.success.playerId,
        ...(decoded.success.region === undefined ? {} : { region: decoded.success.region }),
        ...(decoded.success.level === undefined ? {} : { level: decoded.success.level }),
      }),
    )
    return context.json(reply)
  })

  app.get('/players/:playerId/room', async (context): Promise<Response> => {
    const playerId = context.req.param('playerId')
    const outcome = await Effect.runPromise(
      Effect.result(
        Effect.gen(function* () {
          const location = yield* deps.rooms.location(playerId)
          if (location === undefined || location.leavingAt !== undefined) {
            return yield* Effect.fail({ code: ResultCode.NOT_FOUND, message: 'player is not in a room' })
          }
          const room = yield* deps.rooms.room(location.roomId)
          if (room === undefined) {
            return yield* Effect.fail({ code: ResultCode.NOT_FOUND, message: 'room is no longer known' })
          }
          const scope = yield* deps.endpoints.scope
          const endpoint = yield* scope.resolve({
            udpHost: room.advertisedHost,
            udpPort: room.udpPort,
          })
          const occupancy = yield* deps.rooms.occupancy(room.roomId, [], Date.now())
          return {
            playerId: location.playerId,
            roomId: room.roomId,
            udp: { host: endpoint.udpHost, port: endpoint.udpPort },
            players: occupancy?.physical ?? room.physicalPlayers,
            capacity: ROOM_CAPACITY,
            level: location.level ?? null,
            updatedAt: location.updatedAt,
          }
        }),
      ),
    )
    return Result.isSuccess(outcome)
      ? context.json({ code: ResultCode.OK, data: outcome.success })
      : context.json(
          { code: outcome.failure.code, data: { message: outcome.failure.message } },
          outcome.failure.code === ResultCode.NOT_FOUND ? 404 : 400,
        )
  })

  app.post('/players/rooms', async (context): Promise<Response> => {
    let payload: unknown
    try {
      payload = await readJson(context.req.raw, deps.config.http.maxBodyBytes)
    } catch (error) {
      if (error instanceof BodyTooLarge) return fail(context, ResultCode.PAYLOAD_TOO_LARGE, error.message)
      return fail(context, ResultCode.BAD_REQUEST, 'invalid JSON body')
    }
    const decoded = readBatch(payload)
    if (Result.isFailure(decoded)) return fail(context, ResultCode.BAD_REQUEST, decoded.failure)

    const rooms: Record<string, unknown> = Object.create(null) as Record<string, unknown>
    const unique: ReadonlyArray<string> = [...new Set<string>(decoded.success.playerIds)]
    for (const playerId of unique) {
      const location = await Effect.runPromise(deps.rooms.location(playerId))
      if (location === undefined || location.leavingAt !== undefined) {
        rooms[playerId] = null
        continue
      }
      const room = await Effect.runPromise(deps.rooms.room(location.roomId))
      rooms[playerId] = room === undefined ? null : {
        playerId: location.playerId,
        roomId: room.roomId,
        players: room.physicalPlayers,
        capacity: ROOM_CAPACITY,
        level: location.level ?? null,
        updatedAt: location.updatedAt,
      }
    }
    return context.json({ code: ResultCode.OK, data: { rooms } })
  })

  app.get('/healthz', async (context): Promise<Response> => {
    const now = Date.now()
    const nodes = await Effect.runPromise(deps.nodes.nodes())
    const rooms = await Effect.runPromise(deps.rooms.rooms())
    const healthy = nodes.filter((node) => {
      const verdict = node.connected && !node.draining
      return verdict && now - node.lastSeenAt <= deps.config.nodes.staleMs
    }).length
    const status = nodes.length === 0 || healthy > 0 ? 'ok' : 'degraded'
    return context.json(
      {
        code: ResultCode.OK,
        data: {
          status,
          nodes: { total: nodes.length, healthy },
          rooms: rooms.length,
          uptimeMs: Math.round(process.uptime() * 1_000),
        },
      },
      status === 'ok' ? 200 : 503,
    )
  })

  app.get('/metrics', async (context): Promise<Response> => {
    // Scrape-time gauges: computed from live state so they cannot drift.
    const rooms = await Effect.runPromise(deps.rooms.rooms())
    const gaps = await Effect.runPromise(deps.telemetry.gapRooms())
    await Effect.runPromise(deps.metrics.setGauge('rooms', rooms.length))
    await Effect.runPromise(
      deps.metrics.setGauge('players', rooms.reduce((sum, room) => sum + room.physicalPlayers, 0)),
    )
    await Effect.runPromise(deps.metrics.setGauge('telemetryGapRooms', gaps.length))
    let mixed = 0
    for (const room of rooms) {
      const levels = await Effect.runPromise(deps.rooms.levelsOf(room.roomId))
      if (levels.levels.size > 1) mixed += 1
    }
    await Effect.runPromise(deps.metrics.setGauge('levelMixViolations', mixed))
    const body = await Effect.runPromise(deps.metrics.render)
    return context.text(body, 200, { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' })
  })

  app.get('/debug/logs', async (context): Promise<Response> => {
    const limit = Number.parseInt(context.req.query('limit') ?? '', 10)
    const since = Number.parseInt(context.req.query('since') ?? '', 10)
    const page = await Effect.runPromise(
      deps.debugLog.list({
        limit: Number.isFinite(limit) && limit > 0 ? limit : undefined,
        since: Number.isFinite(since) && since > 0 ? since : undefined,
        category: context.req.query('category'),
        roomId: context.req.query('roomId'),
        playerId: context.req.query('playerId'),
      }),
    )
    return context.json({ code: ResultCode.OK, data: page })
  })

  app.get('/debug/cluster', async (context): Promise<Response> => {
    const summary = context.req.query('summary') === '1'
    const rooms = await Effect.runPromise(deps.rooms.rooms())
    const nodes = await Effect.runPromise(deps.nodes.nodes())
    const now = Date.now()
    const totals = {
      totalRooms: rooms.length,
      occupiedRooms: rooms.filter((room) => room.physicalPlayers > 0).length,
      totalPlayers: rooms.reduce((sum, room) => sum + room.physicalPlayers, 0),
    }
    if (summary) return context.json({ code: ResultCode.OK, data: { summary: totals } })

    const detail = []
    for (const node of nodes) {
      const owned = rooms.filter((room) => room.nodeId === node.nodeId)
      const roomDetails = []
      for (const room of owned) {
        const players = await Effect.runPromise(deps.rooms.playersIn(room.roomId))
        const roster = await Effect.runPromise(deps.telemetry.roster(room.roomId))
        const settled = await Effect.runPromise(deps.telemetry.timestamps(room.roomId))
        const levels = await Effect.runPromise(deps.rooms.levelsOf(room.roomId))
        roomDetails.push({
          roomId: room.roomId,
          udpHost: room.advertisedHost,
          udpPort: room.udpPort,
          capacity: ROOM_CAPACITY,
          physicalPlayers: room.physicalPlayers,
          version: room.version,
          updatedAt: room.updatedAt,
          lastChangedAt: room.updatedAt,
          draining: room.draining,
          levels: [...levels.levels],
          unknownLevels: levels.unknown,
          players: players.map((player) => {
            const observation = roster.get(player.playerId)
            const stamps = settled.get(player.playerId)
            return {
              playerId: player.playerId,
              level: player.level ?? null,
              sessionId: player.sessionId ?? null,
              lvSeq: player.lvSeq ?? null,
              isHost: player.isHost === true,
              updatedAt: player.updatedAt,
              telemetry: observation === undefined
                ? null
                : {
                    roomId: room.roomId,
                    levelId: observation.levelId ?? null,
                    roomJoinedAt: stamps?.roomJoinedAt ?? null,
                    levelChangedAt: stamps?.levelChangedAt ?? null,
                    receivedAt: observation.stateAt ?? player.updatedAt,
                    position: observation.position ?? null,
                    velocity: observation.velocity ?? null,
                    status: observation.status,
                  },
            }
          }),
        })
      }
      detail.push({
        nodeId: node.nodeId,
        connectedAt: node.connectedAt,
        connected: node.connected,
        draining: node.draining,
        load: node.load,
        faulted: node.consecutiveFailures >= deps.config.nodes.circuitFailureThreshold,
        lastSeenAt: node.lastSeenAt,
        lastSeenAgoMs: Math.max(0, now - node.lastSeenAt),
        backpressureBytes: node.backpressureBytes,
        rooms: roomDetails,
      })
    }
    return context.json({ code: ResultCode.OK, data: { summary: totals, nodes: detail } })
  })

  /** Operator-initiated move. It bypasses planning and uses the same transaction. */
  app.post('/debug/move', async (context): Promise<Response> => {
    let payload: unknown
    try {
      payload = await readJson(context.req.raw, deps.config.http.maxBodyBytes)
    } catch (error) {
      if (error instanceof BodyTooLarge) return fail(context, ResultCode.PAYLOAD_TOO_LARGE, error.message)
      return fail(context, ResultCode.BAD_REQUEST, 'invalid JSON body')
    }
    const decoded = readDebugMove(payload)
    if (Result.isFailure(decoded)) return fail(context, ResultCode.BAD_REQUEST, decoded.failure)

    const outcome = await Effect.runPromise(
      Effect.result(
        deps.moves.executeManual({
          sourceRoomId: decoded.success.sourceRoomId,
          targetRoomId: decoded.success.targetRoomId,
          playerIds: decoded.success.playerIds,
        }),
      ),
    )
    if (Result.isFailure(outcome)) {
      return fail(context, outcome.failure.code, outcome.failure.message)
    }
    return context.json({ code: ResultCode.OK, data: outcome.success })
  })

  app.notFound((context) =>
    context.json({ code: ResultCode.NOT_FOUND, data: { message: 'route not found' } }, 404),
  )

  app.onError((error, context) => {
    if (error instanceof SyntaxError) {
      return context.json({ code: ResultCode.BAD_REQUEST, data: { message: 'invalid JSON body' } }, 400)
    }
    return context.json(
      { code: ResultCode.INTERNAL, data: { message: 'internal error' } },
      500,
    )
  })

  return app as unknown as Hono
}

export type { LevelId, TelemetryStoreShape }
