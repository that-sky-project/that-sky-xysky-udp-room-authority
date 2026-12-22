import { Context, Effect, Layer, Ref } from 'effect'
import { ResultCode, type Ipv4Host, type UdpPort } from '@that-sky/qwd-protocol'
import type { Occupancy } from '../domain/occupancy.js'
import type { RoomSnapshot } from '../domain/room.js'
import { RoomStore, type RoomStoreShape } from '../domain/room-store.js'
import { NodeRegistry, type NodeRegistryShape } from '../node/node-registry.js'
import { NodeCommands, type NodeCommandsShape } from '../node/node-commands.js'
import { CommandError } from '../node/pending-commands.js'
import { AllocationHolds, type AllocationHoldsShape } from './holds.js'
import { EndpointResolver, type EndpointResolverShape } from './endpoint-resolver.js'
import {
  DEFAULT_WEIGHTS,
  hasProtectedLevel,
  occupancyAllowsLevel,
  selectRoom,
  type PolicyWeights,
  type SelectionCandidate,
  type SelectionContext,
} from './selection.js'

/**
 * Allocation.
 *
 * One request becomes one ordered sequence, and every step can discover that the
 * world moved:
 *
 *   1. a player already in a room keeps that room (no hold, no node call)
 *   2. a confirmed hold is reused, because the node is already holding the seat
 *   3. otherwise the candidate rooms are ranked and the best gets a shadow hold
 *   4. the endpoint is resolved to IPv4
 *   5. the node's lease replaces the shadow hold
 *   6. the resolved address is returned with the node's deadline
 *
 * Steps 4 and 5 await, so between them the room may move or its node may
 * reconnect. The room revision and the node connection epoch captured before the
 * await are compared afterwards; a mismatch means the answer is stale and the
 * attempt is abandoned rather than served.
 *
 * Requests for one player are coalesced by a per-player lock, because a client
 * that retries while its first request is in flight must not consume two seats.
 */

export interface AllocationRequest {
  readonly playerId: string
  readonly region?: string | undefined
  readonly level?: number | undefined
}

export interface Assignment {
  readonly roomId: string
  readonly nodeId: string
  readonly udpHost: Ipv4Host
  readonly udpPort: UdpPort
  readonly expiresAt: number
}

export class AllocationError extends CommandError {}

export interface AllocationOptions {
  readonly weights?: PolicyWeights | undefined
  /** Rooms examined per attempt. */
  readonly candidateRoomLimit: number
  /** How long a returned assignment is valid when no node lease exists. */
  readonly assignmentTtlMs: number
  /** Candidate rooms tried before giving up. */
  readonly maxAttempts: number
  /** Total deadline for one request across every attempt. */
  readonly requestTimeoutMs: number
  /** First backoff after a room refuses an attempt. */
  readonly retryBaseMs: number
  readonly retryMaxMs: number
  /** Levels that quarantine whatever room they occupy. */
  readonly protectedLevels: ReadonlySet<number>
}

export interface AllocationShape {
  readonly allocate: (request: AllocationRequest) => Effect.Effect<Assignment, CommandError>
}

export class Allocation extends Context.Service<Allocation, AllocationShape>()('qwd/Allocation') {}

const fail = (message: string, code: number): CommandError => new CommandError({ message, code })

/** Exponential backoff state for a room that refused an attempt. */
interface Deferral {
  readonly until: number
  readonly attempts: number
}

export interface AllocationDeps {
  readonly rooms: RoomStoreShape
  readonly nodes: NodeRegistryShape
  readonly holds: AllocationHoldsShape
  readonly endpoints: EndpointResolverShape
  readonly commands: NodeCommandsShape
  readonly protectedDestinations?: () => Effect.Effect<ReadonlySet<string>>
}

const RETRYABLE = new Set<number>([
  ResultCode.NODE_UNAVAILABLE,
  ResultCode.NODE_TIMEOUT,
  ResultCode.NO_CAPACITY,
  ResultCode.STALE_PLAN,
])

const readLease = (data: Readonly<Record<string, unknown>> | undefined): number | undefined => {
  const value = data?.['expiresAt']
  return typeof value === 'number' && Number.isSafeInteger(value) && value > Date.now() ? value : undefined
}

export const makeAllocation = (options: AllocationOptions, deps: AllocationDeps) =>
  Effect.gen(function* () {
    const weights = options.weights ?? DEFAULT_WEIGHTS
    const deferrals = yield* Ref.make<ReadonlyMap<string, Deferral>>(new Map())
    /** One in-flight effect per player, so retries coalesce. */
    const flights = yield* Ref.make<ReadonlyMap<string, Effect.Effect<Assignment, CommandError>>>(new Map())

    const deferred = (now: number): Effect.Effect<ReadonlySet<string>> =>
      Effect.map(Ref.get(deferrals), (value) => {
        const live = new Set<string>()
        for (const [roomId, entry] of value) if (entry.until > now) live.add(roomId)
        return live
      })

    const deferTarget = (roomId: string, now: number): Effect.Effect<void> =>
      Ref.update(deferrals, (value) => {
        const attempts = Math.min(16, (value.get(roomId)?.attempts ?? 0) + 1)
        const delay = Math.min(options.retryMaxMs, options.retryBaseMs * 2 ** (attempts - 1))
        const next = new Map(value)
        next.delete(roomId)
        next.set(roomId, { until: now + delay, attempts })
        // Bound retained history even across a very large fleet.
        if (next.size > 4_096) {
          const oldest = next.keys().next().value
          if (oldest !== undefined) next.delete(oldest)
        }
        return next
      })

    const protectedDestinations = deps.protectedDestinations ?? (() => Effect.succeed(new Set<string>()))
    const roomProtected = (roomId: string, knownOccupancy?: Occupancy): Effect.Effect<boolean> =>
      Effect.gen(function* () {
        if (options.protectedLevels.size === 0) return false
        if ((yield* protectedDestinations()).has(roomId)) return true
        const occupancy = knownOccupancy ?? (yield* deps.rooms.occupancy(roomId, [], Date.now()))
        return occupancy !== undefined && hasProtectedLevel(occupancy.levels, options.protectedLevels)
      })

    /** Collect and rank every room that could accept this player right now. */
    const rankCandidates = (
      request: AllocationRequest,
      now: number,
    ): Effect.Effect<{ candidates: ReadonlyArray<SelectionCandidate>; reason: string }> =>
      Effect.gen(function* () {
        const allRooms = yield* deps.rooms.rooms()
        const liveHolds = yield* deps.holds.outstanding(now)
        const deferredRooms = yield* deferred(now)
        const protectedTargets = yield* protectedDestinations()
        const context: SelectionContext = {
          level: request.level,
          protectedLevels: options.protectedLevels,
        }

        // Rooms are filtered as they are examined and the limit applies to the
        // number *examined*, never to an unfiltered prefix: slicing first would
        // let a handful of full or draining rooms hide every usable one behind
        // them.
        const candidates: SelectionCandidate[] = []
        let examined = 0
        for (const room of allRooms) {
          if (examined >= options.candidateRoomLimit) break
          examined += 1
          if (protectedTargets.has(room.roomId)) continue
          const admitted = yield* deps.nodes.admission(room.nodeId, now)
          if (!admitted.allowed) continue
          const occupancy: Occupancy | undefined = yield* deps.rooms.occupancy(
            room.roomId,
            liveHolds,
            now,
          )
          if (occupancy === undefined || occupancy.available <= 0) continue
          const node = yield* deps.nodes.node(room.nodeId)
          candidates.push({
            roomId: room.roomId,
            nodeId: room.nodeId,
            occupancy,
            levels: occupancy.levels,
            unknownLevels: occupancy.unknownLevels,
            nodeLoad: node?.load ?? 0,
            sameRegion: request.region !== undefined && room.region === request.region,
            deferred: deferredRooms.has(room.roomId),
          })
        }

        const decision = selectRoom(candidates, context, weights)
        return decision.kind === 'selected'
          ? { candidates, reason: '' }
          : { candidates, reason: decision.reason }
      })

    /** Resolve a room's endpoint and verify the room did not move meanwhile. */
    const resolveStable = (
      room: RoomSnapshot,
    ): Effect.Effect<{ udpHost: Ipv4Host; udpPort: UdpPort }, CommandError> =>
      Effect.gen(function* () {
        const scope = yield* deps.endpoints.scope
        const endpoint = yield* scope.resolve({
          udpHost: room.advertisedHost,
          udpPort: room.udpPort,
        })
        const current = yield* deps.rooms.room(room.roomId)
        if (
          current === undefined ||
          current.nodeId !== room.nodeId ||
          current.epoch !== room.epoch ||
          current.advertisedHost !== room.advertisedHost ||
          current.udpPort !== room.udpPort
        ) {
          return yield* fail('room changed while its address was resolved', ResultCode.STALE_PLAN)
        }
        return endpoint
      })

    const attempt = (
      request: AllocationRequest,
      attemptNumber: number,
      startedAt: number,
    ): Effect.Effect<Assignment, CommandError> =>
      Effect.gen(function* () {
        const now = Date.now()
        if (now - startedAt >= options.requestTimeoutMs) {
          return yield* fail('allocation deadline exceeded', ResultCode.NODE_TIMEOUT)
        }

        if (request.level !== undefined && options.protectedLevels.has(request.level)) {
          return yield* fail('protected level is not available through allocation', ResultCode.NO_CAPACITY)
        }

        // 1. An already-placed player keeps their room.
        const known = yield* deps.rooms.location(request.playerId)
        if (known !== undefined && known.leavingAt === undefined) {
          const room = yield* deps.rooms.room(known.roomId)
          if (room !== undefined) {
            const endpoint = yield* resolveStable(room)
            if (yield* roomProtected(room.roomId)) {
              return yield* fail('protected room is not available through allocation', ResultCode.NO_CAPACITY)
            }
            return {
              roomId: room.roomId,
              nodeId: room.nodeId,
              ...endpoint,
              expiresAt: now + options.assignmentTtlMs,
            }
          }
        }

        // 2. A confirmed hold means a node already holds the seat.
        const confirmed = yield* deps.holds.confirmed(request.playerId, now)
        if (confirmed !== undefined) {
          const room = yield* deps.rooms.room(confirmed.roomId)
          if (room !== undefined) {
            const endpoint = yield* resolveStable(room)
            if (yield* roomProtected(room.roomId)) {
              return yield* fail('protected room is not available through allocation', ResultCode.NO_CAPACITY)
            }
            return {
              roomId: room.roomId,
              nodeId: room.nodeId,
              ...endpoint,
              expiresAt: confirmed.expiresAt,
            }
          }
          yield* deps.holds.release(request.playerId)
        }

        // 3. Rank and choose.
        const ranked = yield* rankCandidates(request, now)
        const decision = selectRoom(ranked.candidates, {
          level: request.level,
          protectedLevels: options.protectedLevels,
        }, weights)
        if (decision.kind === 'none') {
          return yield* fail(
            `no room capacity available (${ranked.reason})`,
            ResultCode.NO_CAPACITY,
          )
        }
        const room = yield* deps.rooms.room(decision.roomId)
        const node = room === undefined ? undefined : yield* deps.nodes.node(room.nodeId)
        if (room === undefined || node === undefined) {
          return yield* fail('selected room disappeared', ResultCode.STALE_PLAN)
        }
        const epoch = node.connectedAt

        // 4. Take the shadow hold before any await.
        const acquired = yield* deps.holds.acquire({
          playerId: request.playerId,
          roomId: room.roomId,
          nodeId: room.nodeId,
          ...(request.level !== undefined ? { levelId: request.level } : {}),
          now,
        })
        if (!acquired) {
          return yield* fail('another allocation holds this player', ResultCode.CONFLICT)
        }

        const body = Effect.gen(function* () {
          const endpoint = yield* resolveStable(room)
          const health = yield* deps.nodes.node(room.nodeId)
          if (health === undefined || health.connectedAt !== epoch) {
            return yield* fail('node reconnected while its address was resolved', ResultCode.STALE_PLAN)
          }
          // A room can fill while DNS is resolved (or while another request
          // reserves it). Re-check real availability instead of comparing the
          // telemetry-bumped revision, which rejected valid attempts every
          // time a routine frame landed in the middle.
          const currentRoom = yield* deps.rooms.room(room.roomId)
          if (
            currentRoom === undefined ||
            currentRoom.nodeId !== room.nodeId ||
            currentRoom.epoch !== room.epoch ||
            currentRoom.advertisedHost !== room.advertisedHost ||
            currentRoom.udpPort !== room.udpPort
          ) {
            return yield* fail('room changed while its address was resolved', ResultCode.STALE_PLAN)
          }
          const liveHolds = yield* deps.holds.outstanding(Date.now())
          const otherHolds = liveHolds.filter((hold) => hold.playerId !== request.playerId)
          const currentOccupancy = yield* deps.rooms.occupancy(room.roomId, otherHolds, Date.now())
          if (
            currentOccupancy === undefined ||
            currentOccupancy.available < 1 ||
            !occupancyAllowsLevel(currentOccupancy, request.level) ||
            (yield* roomProtected(room.roomId, currentOccupancy))
          ) {
            return yield* fail('selected room is no longer available', ResultCode.NO_CAPACITY)
          }

          const ack = yield* deps.commands.send({
            nodeId: room.nodeId,
            command: 'room.reserve',
            payload: {
              roomId: room.roomId,
              playerId: request.playerId,
              expectedVersion: room.version,
              ttlMs: options.assignmentTtlMs,
            },
          })
          if (ack.code !== ResultCode.OK) {
            return yield* fail(ack.message ?? 'node refused the reservation', ack.code)
          }
          if (yield* roomProtected(room.roomId)) {
            return yield* fail('room became protected while reserving', ResultCode.NO_CAPACITY)
          }
          const lease = readLease(ack.data)
          if (lease === undefined) {
            return yield* fail('node reservation has no usable lease', ResultCode.PROTOCOL_ERROR)
          }
          const taken = yield* deps.holds.confirm({
            playerId: request.playerId,
            roomId: room.roomId,
            expiresAt: lease,
            now: Date.now(),
          })
          if (!taken) return yield* fail('allocated lease is no longer usable', ResultCode.STALE_PLAN)

          // A successful round trip clears any earlier backoff for this room.
          yield* Ref.update(deferrals, (value) => {
            if (!value.has(room.roomId)) return value
            const next = new Map(value)
            next.delete(room.roomId)
            return next
          })
          return {
            roomId: room.roomId,
            nodeId: room.nodeId,
            udpHost: endpoint.udpHost,
            udpPort: endpoint.udpPort,
            expiresAt: lease,
          }
        })

        return yield* body.pipe(
          Effect.catch((error: CommandError) =>
            Effect.gen(function* () {
              // A failed attempt must not leave a shadow hold behind.
              yield* deps.holds.release(request.playerId)
              if (!RETRYABLE.has(error.code)) return yield* error
              yield* deferTarget(room.roomId, Date.now())
              if (attemptNumber + 1 >= options.maxAttempts) return yield* error
              return yield* attempt(request, attemptNumber + 1, startedAt)
            }),
          ),
        )
      })

    const runOnce = (request: AllocationRequest): Effect.Effect<Assignment, CommandError> =>
      attempt(request, 0, Date.now()).pipe(
        Effect.timeoutOrElse({
          duration: options.requestTimeoutMs,
          orElse: () => Effect.fail(fail('allocation timed out', ResultCode.NODE_TIMEOUT)),
        }),
      )

    const allocate: AllocationShape['allocate'] = (request) =>
      Effect.gen(function* () {
        if (request.playerId === '') {
          return yield* fail('playerId is required', ResultCode.BAD_REQUEST)
        }

        const inFlight = (yield* Ref.get(flights)).get(request.playerId)
        if (inFlight !== undefined) return yield* inFlight

        const work = runOnce(request)
        yield* Ref.update(flights, (value) => new Map(value).set(request.playerId, work))
        return yield* work.pipe(
          Effect.ensuring(
            Ref.update(flights, (value) => {
              const next = new Map(value)
              next.delete(request.playerId)
              return next
            }),
          ),
        )
      })

    return { allocate } satisfies AllocationShape
  })

export const allocationLayer = (options: AllocationOptions) => {
  const deps = Effect.all({
    rooms: RoomStore,
    nodes: NodeRegistry,
    holds: AllocationHolds,
    endpoints: EndpointResolver,
    commands: NodeCommands,
  })
  return Layer.effect(Allocation, Effect.flatMap(deps, (resolved) => makeAllocation(options, resolved)))
}
