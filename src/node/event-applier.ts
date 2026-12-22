import { Context, Effect, Layer } from 'effect'
import {
  ROOM_CAPACITY,
  isDomainUdpHost,
  type DeltaFrame,
  type HelloFrame,
  type NodeFrame,
  type RoomNotice,
  type SnapshotFrame,
} from '@that-sky/qwd-protocol'
import { RoomStore, type RoomStoreShape } from '../domain/room-store.js'
import { TelemetryStore, type TelemetryStoreShape } from '../domain/telemetry-store.js'
import { NodeRegistry, type NodeRegistryShape } from './node-registry.js'
import { AllocationHolds, type AllocationHoldsShape } from '../allocation/holds.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'
import { Metrics, type MetricsShape } from '../metrics/metrics.js'

/**
 * Applying node frames.
 *
 * This is the only place an inbound frame becomes manager state. The rules look
 * repetitive on purpose, because each one corresponds to a way a stale or
 * misplaced frame can corrupt the cluster view:
 *
 *   - a frame naming a room must come from the node that owns it, or it is
 *     ignored entirely
 *   - a frame from a superseded connection is ignored, so a late frame cannot
 *     resurrect it
 *   - a snapshot replaces the mirror whole; a delta only extends the exact
 *     baseline it names; a broken chain asks the node for a fresh snapshot
 *   - a rejected business payload still proves the node is alive, because
 *     liveness and truth are separate questions
 *
 * Every branch records what it did and why, so a cluster view that looks wrong
 * can be traced to the frame that caused it.
 */

export interface ApplyOutcome {
  readonly applied: boolean
  readonly reason?: string | undefined
  /** The mirror chain is broken: the node must send a fresh snapshot. */
  readonly resync?: boolean | undefined
  /** Another node already owns the announced room id. */
  readonly conflict?: boolean | undefined
}

export interface EventContext {
  readonly nodeId: string
  /** Epoch of the socket the frame arrived on. */
  readonly connectedAt: number
}

export interface EventApplierShape {
  readonly apply: (input: {
    readonly frame: NodeFrame
    readonly context: EventContext
  }) => Effect.Effect<ApplyOutcome>
}

export class EventApplier extends Context.Service<EventApplier, EventApplierShape>()('qwd/EventApplier') {}

const ignored = (reason: string, extra: { resync?: boolean; conflict?: boolean } = {}): ApplyOutcome => ({
  applied: false,
  reason,
  ...extra,
})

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

    /** The socket must still be the current one for this node. */
    const liveConnection = (context: EventContext) =>
      Effect.gen(function* () {
        const health = yield* nodes.node(context.nodeId)
        if (health === undefined) return ignored('frame from an unregistered connection')
        if (health.connectedAt !== context.connectedAt) return ignored('frame from a superseded connection')
        return undefined
      })

    const applyHello = (hello: HelloFrame, context: EventContext) =>
      Effect.gen(function* () {
        const live = yield* liveConnection(context)
        if (live !== undefined) return live
        const existing = yield* rooms.room(hello.roomId)
        if (existing !== undefined && existing.nodeId !== context.nodeId) {
          yield* debugLog.record({
            category: 'room',
            event: 'room.id_conflict',
            message: `room ${hello.roomId} already belongs to another endpoint`,
            roomId: hello.roomId,
            nodeId: context.nodeId,
          })
          return ignored('room id owned by another endpoint', { conflict: true })
        }
        // A hello is (re)announcement: the endpoint may change and the snapshot
        // that follows will replace the mirror. Existing occupancy is kept
        // until that snapshot arrives.
        yield* rooms.putRoom({
          roomId: hello.roomId,
          nodeId: context.nodeId,
          advertisedHost: hello.udpHost,
          udpPort: hello.udpPort,
          isDomainHost: isDomainUdpHost(hello.udpHost),
          physicalPlayers: existing?.physicalPlayers ?? 0,
          version: existing?.version ?? 0,
          epoch: context.connectedAt,
          ...(hello.region === undefined ? {} : { region: hello.region }),
        })
        yield* debugLog.record({
          category: 'room',
          event: 'room.hello',
          message: `room ${hello.roomId} announced by ${context.nodeId}`,
          roomId: hello.roomId,
          nodeId: context.nodeId,
          data: { udpHost: hello.udpHost, udpPort: hello.udpPort },
        })
        return { applied: true } as ApplyOutcome
      })

    /**
     * Make the room store and the player index agree with an accepted mirror
     * revision. The mirror is authoritative for who is inside the room.
     *
     * `changed` and `removed` bound the work to the players that actually moved
     * in this revision: a delta touches only its upserts and removals, while a
     * snapshot reconciles the whole roster.
     */
    const materialise = (
      roomId: string,
      nodeId: string,
      epoch: number,
      seq: number,
      roster: ReadonlyMap<
        string,
        {
          readonly playerId: string
          readonly sessionId?: string | undefined
          readonly lvSeq?: number | undefined
          readonly levelId?: number | undefined
          readonly isHost?: boolean | undefined
          readonly status?: 'ACTIVE' | 'MOVING' | undefined
        }
      >,
      occupancy: { readonly physicalPlayers: number; readonly reservedSlots?: number | undefined },
      changed: ReadonlyArray<string>,
      removed: ReadonlyArray<string>,
    ): Effect.Effect<void> =>
      Effect.gen(function* () {
        for (const playerId of changed) {
          const observation = roster.get(playerId)
          if (observation === undefined) continue
          yield* rooms.putPlayer({
            playerId: observation.playerId,
            roomId,
            nodeId,
            ...(observation.sessionId === undefined ? {} : { sessionId: observation.sessionId }),
            ...(observation.lvSeq === undefined ? {} : { lvSeq: observation.lvSeq }),
            ...(observation.levelId === undefined || observation.levelId === 0
              ? {}
              : { level: observation.levelId }),
            ...(observation.isHost === undefined ? {} : { isHost: observation.isHost }),
            ...(observation.status === undefined ? {} : { status: observation.status }),
          })
          const held = yield* holds.get(observation.playerId, Date.now())
          if (held !== undefined && held.roomId === roomId) {
            yield* holds.release(observation.playerId)
          }
        }
        // A player who is no longer in the roster has left this room.
        for (const playerId of removed) {
          if (!roster.has(playerId)) yield* rooms.markLeaving(playerId, roomId)
        }
        const room = yield* rooms.room(roomId)
        if (room !== undefined) {
          yield* rooms.putRoom({
            roomId: room.roomId,
            nodeId,
            advertisedHost: room.advertisedHost,
            udpPort: room.udpPort,
            isDomainHost: room.isDomainHost,
            physicalPlayers: occupancy.physicalPlayers,
            reservedSlots: Math.min(ROOM_CAPACITY, Math.max(0, Math.trunc(occupancy.reservedSlots ?? 0))),
            version: seq,
            epoch,
          })
        }
        yield* nodes.noteEvent(nodeId, { load: occupancy.physicalPlayers / ROOM_CAPACITY })
      })

    const applySnapshot = (snapshot: SnapshotFrame, context: EventContext) =>
      Effect.gen(function* () {
        const live = yield* liveConnection(context)
        if (live !== undefined) return live
        const outcome = yield* telemetry.applySnapshot({
          snapshot,
          nodeId: context.nodeId,
          connectedAt: context.connectedAt,
          rooms,
          now: Date.now(),
        })
        if (!outcome.accepted) {
          const reason = outcome.rejection.reason
          yield* metrics.increment('telemetryRejected', [reason])
          yield* debugLog.record({
            category: 'telemetry',
            event: 'mirror.rejected',
            message: `snapshot for ${snapshot.state.roomId} rejected: ${reason}`,
            roomId: snapshot.state.roomId,
            nodeId: context.nodeId,
            data: { rejection: outcome.rejection },
          })
          return ignored(reason, { resync: outcome.resync })
        }
        yield* materialise(
          outcome.state.roomId,
          context.nodeId,
          context.connectedAt,
          outcome.state.seq,
          outcome.state.roster,
          outcome.state.occupancy,
          [...outcome.state.roster.keys()],
          // Every player the store knew and the snapshot no longer lists has gone.
          (yield* rooms.playersIn(outcome.state.roomId))
            .map((location) => location.playerId)
            .filter((playerId) => !outcome.state.roster.has(playerId)),
        )
        return { applied: true } as ApplyOutcome
      })

    const applyDelta = (delta: DeltaFrame, context: EventContext) =>
      Effect.gen(function* () {
        const live = yield* liveConnection(context)
        if (live !== undefined) return live
        const outcome = yield* telemetry.applyDelta({
          delta,
          nodeId: context.nodeId,
          connectedAt: context.connectedAt,
          rooms,
          now: Date.now(),
        })
        if (!outcome.accepted) {
          const reason = outcome.rejection.reason
          yield* metrics.increment('telemetryRejected', [reason])
          yield* debugLog.record({
            category: 'telemetry',
            event: 'mirror.rejected',
            message: `delta for ${delta.roomId} rejected: ${reason}`,
            roomId: delta.roomId,
            nodeId: context.nodeId,
            data: { rejection: outcome.rejection },
          })
          return ignored(reason, { resync: outcome.resync })
        }
        yield* materialise(
          outcome.state.roomId,
          context.nodeId,
          context.connectedAt,
          outcome.state.seq,
          outcome.state.roster,
          outcome.state.occupancy,
          delta.upsert.map((player) => player.playerId),
          delta.remove,
        )
        return { applied: true } as ApplyOutcome
      })

    const applyReservationExpired = (event: Extract<RoomNotice, { _tag: 'reservation.expired' }>) =>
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

    const applyNotice = (event: RoomNotice, context: EventContext) =>
      Effect.gen(function* () {
        const live = yield* liveConnection(context)
        if (live !== undefined) return live
        switch (event._tag) {
          case 'room.destroyed':
            yield* rooms.removeRoom(event.roomId)
            yield* telemetry.forget(event.roomId)
            yield* debugLog.record({
              category: 'room',
              event: 'room.destroyed',
              message: `room ${event.roomId} destroyed`,
              roomId: event.roomId,
              nodeId: context.nodeId,
            })
            return { applied: true } as ApplyOutcome
          case 'node.draining':
            yield* nodes.noteEvent(context.nodeId, { draining: true })
            return { applied: true } as ApplyOutcome
          case 'move.result':
          case 'move.completed':
            // Migration transactions consume these in the move layer; the room
            // view needs nothing from them.
            return { applied: true } as ApplyOutcome
          case 'reservation.expired':
            return yield* applyReservationExpired(event)
          default: {
            const exhaustive: never = event
            return ignored(`unhandled notice ${String(exhaustive)}`)
          }
        }
      })

    const apply: EventApplierShape['apply'] = (input) =>
      Effect.gen(function* () {
        const { frame, context } = input
        switch (frame._tag) {
          case 'hello':
            return yield* applyHello(frame, context)
          case 'snapshot':
            return yield* applySnapshot(frame, context)
          case 'delta':
            return yield* applyDelta(frame, context)
          case 'notify':
            return yield* applyNotice(frame.event, context)
          case 'ack':
          case 'pong':
            // Control frames are routed by the runtime, not the applier.
            return ignored(`frame ${frame._tag} is handled by the runtime`)
          default: {
            const exhaustive: never = frame
            return ignored(`unhandled frame ${String(exhaustive)}`)
          }
        }
      })

    return { apply } satisfies EventApplierShape
  })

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
