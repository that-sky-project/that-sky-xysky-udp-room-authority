import { Context, Effect, Layer } from 'effect'
import {
  ResultCode,
  isDomainUdpHost,
  levelSequenceDelta,
  type NodeEvent,
} from '@that-sky/qwd-protocol'
import { RoomStore, type RoomStoreShape } from '../domain/room-store.js'
import { TelemetryStore, type TelemetryStoreShape } from '../domain/telemetry-store.js'
import { NodeRegistry, type NodeRegistryShape } from './node-registry.js'
import { AllocationHolds, type AllocationHoldsShape } from '../allocation/holds.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'
import { Metrics, type MetricsShape } from '../metrics/metrics.js'

/**
 * Applying node events.
 *
 * This is the only place an inbound event becomes manager state. The rules look
 * repetitive on purpose, because each one corresponds to a way a stale or
 * misplaced frame can corrupt the cluster view:
 *
 *   - an event naming a room must come from the node that owns it, or it is
 *     ignored entirely
 *   - an event carrying a connection epoch must match the live socket, so a
 *     frame from a dropped connection cannot resurrect it
 *   - a room destroyed by one node does not delete a room another node took over
 *   - a rejected business payload still proves the node is alive, because
 *     liveness and truth are separate questions
 *
 * Every branch records what it did and why, so a cluster view that looks wrong
 * can be traced to the frame that caused it.
 */

export interface ApplyOutcome {
  readonly applied: boolean
  readonly reason?: string | undefined
}

export interface EventContext {
  readonly nodeId: string
  /** Epoch of the socket the frame arrived on. */
  readonly connectedAt: number
}

export interface EventApplierShape {
  readonly apply: (input: {
    readonly event: NodeEvent
    readonly context: EventContext
  }) => Effect.Effect<ApplyOutcome>
}

export class EventApplier extends Context.Service<EventApplier, EventApplierShape>()('qwd/EventApplier') {}

const ignored = (reason: string): ApplyOutcome => ({ applied: false, reason })

export interface EventDeps {
  readonly rooms: RoomStoreShape
  readonly telemetry: TelemetryStoreShape
  readonly nodes: NodeRegistryShape
  readonly holds: AllocationHoldsShape
  readonly debugLog: DebugLogShape
  readonly metrics: MetricsShape
}

export const makeEventApplier = (deps: EventDeps) =>
  Effect.gen(function* () {
    const { rooms, telemetry, nodes, holds, debugLog, metrics } = deps

    /** Shared guard: the node must own the room and the socket must still be current. */
    const ownership = (event: NodeEvent, context: EventContext) =>
      Effect.gen(function* () {
        const health = yield* nodes.node(context.nodeId)
        if (health === undefined || health.connectedAt !== context.connectedAt) {
          return ignored('event from a superseded connection')
        }
        const roomId = roomIdOf(event)
        if (roomId === undefined || event._tag === 'room.created') return undefined
        const owner = yield* rooms.room(roomId)
        if (owner !== undefined && owner.nodeId !== context.nodeId) {
          return ignored('room is owned by another node')
        }
        return undefined
      })

    const applyRoomCreated = (
      event: Extract<NodeEvent, { _tag: 'room.created' }>,
      context: EventContext,
    ) =>
      Effect.gen(function* () {
        const existing = yield* rooms.room(event.roomId)
        if (
          existing !== undefined &&
          (existing.nodeId !== context.nodeId ||
            existing.advertisedHost !== event.udpHost ||
            existing.udpPort !== event.udpPort)
        ) {
          // Two endpoints claiming one room id would send clients somewhere the
          // manager does not control. The newer claim loses and is told why.
          yield* debugLog.record({
            category: 'room',
            event: 'room.id_conflict',
            message: `room ${event.roomId} already belongs to another endpoint`,
            roomId: event.roomId,
            nodeId: context.nodeId,
            data: {
              existingNodeId: existing.nodeId,
              existingHost: existing.advertisedHost,
              existingPort: existing.udpPort,
              host: event.udpHost,
              port: event.udpPort,
            },
          })
          return ignored('room id owned by another endpoint')
        }
        yield* rooms.putRoom({
          roomId: event.roomId,
          nodeId: context.nodeId,
          advertisedHost: event.udpHost,
          udpPort: event.udpPort,
          isDomainHost: isDomainUdpHost(event.udpHost),
          physicalPlayers: event.players,
          version: event.version,
        })
        yield* debugLog.record({
          category: 'room',
          event: 'room.created',
          message: `room ${event.roomId} created on ${context.nodeId}`,
          roomId: event.roomId,
          nodeId: context.nodeId,
          data: { udpHost: event.udpHost, udpPort: event.udpPort, version: event.version },
        })
        return { applied: true } as ApplyOutcome
      })

    const applyTelemetry = (
      event: Extract<NodeEvent, { _tag: 'room.telemetry' }>,
      context: EventContext,
    ) =>
      Effect.gen(function* () {
        const frame = event.telemetry
        const acceptance = yield* telemetry.apply({
          telemetry: frame,
          nodeId: context.nodeId,
          connectedAt: context.connectedAt,
          rooms,
          now: Date.now(),
        })
        if (!acceptance.accepted) {
          const reason = acceptance.rejection?.reason ?? 'rejected'
          yield* metrics.increment('telemetryRejected', [reason])
          yield* debugLog.record({
            category: 'telemetry',
            event: 'telemetry.rejected',
            message: `telemetry for ${frame.roomId} rejected: ${reason}`,
            roomId: frame.roomId,
            nodeId: context.nodeId,
            data: { rejection: acceptance.rejection ?? null },
          })
          return ignored(reason)
        }

        // The roster is authoritative for who is inside the room.
        const roster = acceptance.roster ?? new Map()
        for (const observation of roster.values()) {
          yield* rooms.putPlayer({
            playerId: observation.playerId,
            roomId: frame.roomId,
            nodeId: context.nodeId,
            ...(observation.sessionId === undefined ? {} : { sessionId: observation.sessionId }),
            ...(observation.lvSeq === undefined ? {} : { lvSeq: observation.lvSeq }),
            ...(observation.levelId === undefined || observation.levelId === 0
              ? {}
              : { level: observation.levelId }),
          })
        }
        // A player who is no longer in the roster has left this room.
        for (const location of yield* rooms.playersIn(frame.roomId)) {
          if (!roster.has(location.playerId)) {
            yield* rooms.markLeaving(location.playerId, frame.roomId)
          }
        }

        // Occupancy only: the advertised endpoint is unchanged by telemetry.
        const room = yield* rooms.room(frame.roomId)
        if (room !== undefined) {
          yield* rooms.putRoom({
            roomId: room.roomId,
            nodeId: context.nodeId,
            advertisedHost: room.advertisedHost,
            udpPort: room.udpPort,
            isDomainHost: room.isDomainHost,
            physicalPlayers: frame.physicalPlayers,
            version: frame.version,
          })
        }
        yield* nodes.noteEvent(context.nodeId, { load: frame.physicalPlayers / 8 })
        return { applied: true } as ApplyOutcome
      })

    const applyJoin = (
      event: Extract<NodeEvent, { _tag: 'player.join' }>,
      context: EventContext,
    ) =>
      Effect.gen(function* () {
        yield* rooms.putPlayer({
          playerId: event.player,
          roomId: event.roomId,
          nodeId: context.nodeId,
          sessionId: event.sessionId,
          lvSeq: event.lvSeq,
          ...(event.levelId === undefined || event.levelId === 0 ? {} : { level: event.levelId }),
        })
        // A join consumes an allocation hold for this player, if one exists.
        const held = yield* holds.get(event.player, Date.now())
        if (held !== undefined && held.roomId === event.roomId) {
          yield* holds.release(event.player)
        }
        yield* debugLog.record({
          category: 'player',
          event: 'player.join',
          message: `player ${event.player} joined ${event.roomId}`,
          roomId: event.roomId,
          nodeId: context.nodeId,
          playerIds: [event.player],
        })
        return { applied: true } as ApplyOutcome
      })

    const applyLeave = (
      event: Extract<NodeEvent, { _tag: 'player.leave' }>,
      context: EventContext,
    ) =>
      Effect.gen(function* () {
        yield* rooms.markLeaving(
          event.player,
          event.roomId,
          event.sessionId,
        )
        yield* debugLog.record({
          category: 'player',
          event: 'player.leave',
          message: `player ${event.player} left ${event.roomId}`,
          roomId: event.roomId,
          nodeId: context.nodeId,
          playerIds: [event.player],
        })
        return { applied: true } as ApplyOutcome
      })

    const applyDestroy = (event: Extract<NodeEvent, { _tag: 'room.destroyed' }>) =>
      Effect.gen(function* () {
        yield* rooms.removeRoom(event.roomId)
        yield* telemetry.forget(event.roomId)
        yield* debugLog.record({
          category: 'room',
          event: 'room.destroyed',
          message: `room ${event.roomId} destroyed`,
          roomId: event.roomId,
        })
        return { applied: true } as ApplyOutcome
      })

    const applyReservationExpired = (
      event: Extract<NodeEvent, { _tag: 'reservation.expired' }>,
    ) =>
      Effect.gen(function* () {
        // Whoever the node already admitted stays; only the promise lapses.
        for (const playerId of event.admittedPlayerIds) {
          yield* holds.release(playerId)
        }
        for (const playerId of event.playerIds) {
          const hold = yield* holds.get(playerId, Date.now())
          if (hold !== undefined && hold.roomId === event.roomId) yield* holds.release(playerId)
        }
        yield* debugLog.record({
          category: 'move',
          event: 'reservation.expired',
          message: `reservation ${event.moveId} expired on ${event.roomId}`,
          roomId: event.roomId,
          playerIds: [...event.playerIds],
          data: { admittedPlayerIds: [...event.admittedPlayerIds] },
        })
        return { applied: true } as ApplyOutcome
      })

    const apply: EventApplierShape['apply'] = (input) =>
      Effect.gen(function* () {
        const { event, context } = input

        const guarded = yield* ownership(event, context)
        if (guarded !== undefined) return guarded

        switch (event._tag) {
          case 'node.ready':
            yield* nodes.noteEvent(context.nodeId, { load: 0 })
            return { applied: true }
          case 'room.created':
            return yield* applyRoomCreated(event, context)
          case 'room.telemetry':
            return yield* applyTelemetry(event, context)
          case 'player.join':
            return yield* applyJoin(event, context)
          case 'player.leave':
            return yield* applyLeave(event, context)
          case 'room.destroyed':
            return yield* applyDestroy(event)
          case 'node.draining':
            yield* nodes.noteEvent(context.nodeId, { draining: true })
            return { applied: true }
          case 'move.result':
          case 'move.completed':
            // Migration transactions consume these in the move layer; the room
            // view needs nothing from them.
            return { applied: true }
          case 'reservation.expired':
            return yield* applyReservationExpired(event)
          default: {
            const exhaustive: never = event
            return ignored(`unhandled event ${String(exhaustive)}`)
          }
        }
      })

    return { apply } satisfies EventApplierShape
  })

/** The room an event concerns, when it names one. */
const roomIdOf = (event: NodeEvent): string | undefined => {
  switch (event._tag) {
    case 'room.telemetry':
      return event.telemetry.roomId
    case 'node.ready':
    case 'room.created':
    case 'player.join':
    case 'player.leave':
    case 'room.destroyed':
    case 'node.draining':
    case 'move.result':
    case 'move.completed':
    case 'reservation.expired':
      return event.roomId
    default:
      return undefined
  }
}

export const eventApplierLayer = () =>
  Layer.effect(
    EventApplier,
    Effect.flatMap(
      Effect.all({
        rooms: RoomStore,
        telemetry: TelemetryStore,
        nodes: NodeRegistry,
        holds: AllocationHolds,
        debugLog: DebugLog,
        metrics: Metrics,
      }),
      (deps) => makeEventApplier(deps),
    ),
  )

export { levelSequenceDelta, ResultCode }
