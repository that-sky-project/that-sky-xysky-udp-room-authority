import { Context, Effect, Layer, Ref } from 'effect'
import { MAX_MOVE_GROUP, ROOM_CAPACITY, ResultCode } from '@that-sky/qwd-protocol'
import { Moves, type MovesShape } from './moves.js'
import {
  activityOf,
  planIsolation,
  planMerge,
  type MovePlan,
  type PlannerOptions,
  type PlanRoom,
  type PlannablePlayer,
  type TargetRoom,
} from './planner.js'
import { RoomStore, type RoomStoreShape } from '../domain/room-store.js'
import { TelemetryStore, type TelemetryStoreShape } from '../domain/telemetry-store.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'

/**
 * Periodic migration scheduling.
 *
 * Each cycle turns the current cluster view into at most a handful of moves:
 *
 *   1. build a planning view of every room from the room store and the roster
 *      the telemetry store currently trusts
 *   2. run mandatory level isolation on every healthy room
 *   3. run optional merge only for rooms whose settled roster has held still
 *      for the confirmation window
 *   4. execute plans in order, claiming rooms and players so two plans in one
 *      cycle can never fight over the same participant
 *
 * Overlapping triggers are coalesced: a cycle that is still running makes the
 * next one a no-op. That is what keeps a burst of node events from starting
 * several planners at once.
 */

export interface MoveSchedulerOptions {
  readonly planner: PlannerOptions
  /**
   * A room must keep the same roster signature for this many observed cycles
   * before an optional merge may use it. Isolation ignores this: cleaning a
   * mixed room is mandatory regardless of how recently it changed.
   */
  readonly confirmationCycles: number
  /** Successful players per cycle. */
  readonly budgetPerCycle: number
  /** Upper bound on plans attempted per cycle. */
  readonly maxAttemptsPerCycle: number
  /** Stop launching further plans once a cycle has run this long. */
  readonly maxCycleMs: number
}

export interface SchedulerDeps {
  readonly rooms: RoomStoreShape
  readonly telemetry: TelemetryStoreShape
  readonly moves: MovesShape
  readonly debugLog: DebugLogShape
}

export interface StabilityEntry {
  readonly roomId: string
  readonly cycles: number
  readonly stable: boolean
}

export interface MoveSchedulerShape {
  /** Run one planning cycle now. Returns the number of plans attempted. */
  readonly runCycle: (now?: number) => Effect.Effect<number>
  readonly stability: () => Effect.Effect<ReadonlyArray<StabilityEntry>>
}

export class MoveScheduler extends Context.Service<MoveScheduler, MoveSchedulerShape>()(
  'qwd/MoveScheduler',
) {}

interface StabilityRecord {
  readonly signature: string
  readonly cycles: number
  readonly seq: number
}

interface PlanningView {
  readonly rooms: ReadonlyArray<PlanRoom>
  readonly targets: ReadonlyArray<TargetRoom>
  readonly activityByRoom: ReadonlyMap<string, ReturnType<typeof activityOf>>
}

const rosterSignature = (
  roster: ReadonlyMap<
    string,
    {
      readonly playerId: string
      readonly sessionId?: string | undefined
      readonly levelId?: number | undefined
      readonly lvSeq?: number | undefined
    }
  >,
): string =>
  [...roster.values()]
    .map((player) => `${player.playerId}:${player.sessionId ?? ''}:${player.levelId ?? ''}:${player.lvSeq ?? ''}`)
    .sort()
    .join(',')

export const makeMoveScheduler = (options: MoveSchedulerOptions, deps: SchedulerDeps) =>
  Effect.gen(function* () {
    const { rooms, telemetry, moves, debugLog } = deps
    const stability = yield* Ref.make<ReadonlyMap<string, StabilityRecord>>(new Map())
    const running = yield* Ref.make(false)

    /** Build the planning view for every known room. */
    const buildView = (now: number): Effect.Effect<PlanningView> =>
      Effect.gen(function* () {
        const listed = yield* rooms.rooms()
        const gapped = new Set(yield* telemetry.gapRooms())
        const planRooms: PlanRoom[] = []
        for (const room of listed) {
          // A room whose mirror lost the sequence chain is an approximation:
          // its roster may be stale, so planning must not act on it until a
          // snapshot restores the thread.
          if (gapped.has(room.roomId)) continue
          const locations = yield* rooms.playersIn(room.roomId)
          const roster = yield* telemetry.roster(room.roomId)
          const settled = yield* telemetry.timestamps(room.roomId)
          const players: PlannablePlayer[] = locations
            .filter((location) => location.leavingAt === undefined)
            .map((location) => {
              const observation = roster.get(location.playerId)
              const stamps = settled.get(location.playerId)
              const level =
                location.level ??
                (observation?.levelId !== undefined && observation.levelId > 0
                  ? observation.levelId
                  : undefined)
              const sessionId = location.sessionId ?? observation?.sessionId
              const lvSeq = location.lvSeq ?? observation?.lvSeq
              return {
                playerId: location.playerId,
                receivedAt: location.updatedAt,
                stateAt: observation?.stateAt ?? location.updatedAt,
                ...(observation?.velocity === undefined ? {} : { velocity: observation.velocity }),
                ...(observation?.position === undefined ? {} : { position: observation.position }),
                ...(observation?.affinity === undefined ? {} : { affinity: observation.affinity }),
                ...(sessionId === undefined ? {} : { sessionId }),
                ...(lvSeq === undefined ? {} : { lvSeq }),
                ...(level === undefined ? {} : { levelId: level }),
                ...(stamps === undefined ? {} : { roomJoinedAt: stamps.roomJoinedAt }),
                ...(stamps?.levelChangedAt === undefined ? {} : { levelChangedAt: stamps.levelChangedAt }),
                status: observation?.status ?? 'ACTIVE',
              } satisfies PlannablePlayer
            })
          planRooms.push({
            roomId: room.roomId,
            occupancy: room.physicalPlayers,
            capacity: ROOM_CAPACITY,
            draining: room.draining,
            players,
            physical: players,
          })
        }

        const targets: TargetRoom[] = planRooms.map((room) => ({
          room,
          activity: activityOf(room, now, options.planner.distanceRadius),
          freeSlots: Math.max(0, ROOM_CAPACITY - room.occupancy),
        }))
        const activityByRoom = new Map(targets.map((target) => [target.room.roomId, target.activity]))
        return { rooms: planRooms, targets, activityByRoom }
      })

    /**
     * Refresh the confirmation state and report which rooms are stable.
     *
     * The signature is the settled roster. A new sequence number with the same
     * signature advances the cycle count; any change resets it.
     */
    const refreshStability = (): Effect.Effect<ReadonlySet<string>> =>
      Effect.gen(function* () {
        const current = yield* Ref.get(stability)
        const next = new Map<string, StabilityRecord>()
        const stable = new Set<string>()
        for (const [roomId, record] of current) next.set(roomId, record)

        const roomIds = (yield* rooms.rooms()).map((room) => room.roomId)
        const known = new Set(roomIds)
        for (const stale of [...next.keys()]) {
          if (!known.has(stale)) next.delete(stale)
        }

        for (const roomId of roomIds) {
          const state = yield* telemetry.state(roomId)
          if (state === undefined) {
            next.delete(roomId)
            continue
          }
          const signature = rosterSignature(state.roster)
          const previous = next.get(roomId)
          if (previous !== undefined && previous.seq === state.seq) {
            if (previous.cycles >= options.confirmationCycles) stable.add(roomId)
            continue
          }
          const cycles = previous !== undefined && previous.signature === signature ? previous.cycles + 1 : 1
          next.set(roomId, { signature, cycles, seq: state.seq })
          if (cycles >= options.confirmationCycles) stable.add(roomId)
        }

        yield* Ref.set(stability, next)
        return stable
      })

    const cycle = (now: number): Effect.Effect<number> =>
      Effect.gen(function* () {
        const view = yield* buildView(now)
        const stableRooms = yield* refreshStability()

        // 1. Mandatory isolation for every room; a mixed room must converge.
        const plans: MovePlan[] = []
        for (const source of view.rooms) {
          if (source.draining) continue
          const targets = view.targets.filter((target) => target.room.roomId !== source.roomId)
          plans.push(...planIsolation(source, targets, options.planner, now))
        }

        // 2. Optional merge, only for rooms whose roster has held still.
        for (const source of view.rooms) {
          if (!stableRooms.has(source.roomId)) continue
          const activity = view.activityByRoom.get(source.roomId)
          if (activity === undefined) continue
          const outcome = planMerge(source, activity, view.targets, options.planner, now)
          if (outcome.kind === 'plan') plans.push(outcome.plan)
        }

        // 3. Execute, claiming participants so plans cannot overlap.
        const active = yield* moves.active()
        const busyRooms = new Set<string>()
        const busyPlayers = new Set<string>()
        for (const transaction of active) {
          busyRooms.add(transaction.sourceRoomId)
          busyRooms.add(transaction.targetRoomId)
          for (const playerId of transaction.playerIds) busyPlayers.add(playerId)
        }

        const claimedRooms = new Set<string>()
        const claimedPlayers = new Set<string>()
        let budget = options.budgetPerCycle
        let attempts = 0
        const started = Date.now()

        for (const plan of plans) {
          if (attempts >= options.maxAttemptsPerCycle) break
          if (Date.now() - started >= options.maxCycleMs) break
          if (plan.playerIds.length === 0 || plan.playerIds.length > MAX_MOVE_GROUP) continue
          if (plan.playerIds.length > budget) continue
          if (claimedRooms.has(plan.sourceRoomId) || claimedRooms.has(plan.targetRoomId)) continue
          if (busyRooms.has(plan.sourceRoomId) || busyRooms.has(plan.targetRoomId)) continue
          if (plan.playerIds.some((playerId) => claimedPlayers.has(playerId) || busyPlayers.has(playerId))) {
            continue
          }

          claimedRooms.add(plan.sourceRoomId)
          claimedRooms.add(plan.targetRoomId)
          for (const playerId of plan.playerIds) claimedPlayers.add(playerId)
          attempts += 1

          const outcome = yield* moves
            .execute({
              sourceRoomId: plan.sourceRoomId,
              targetRoomId: plan.targetRoomId,
              playerIds: plan.playerIds,
              reason: plan.reason,
              ...(plan.levelId === undefined ? {} : { levelId: plan.levelId }),
            })
            .pipe(Effect.result)

          if (outcome._tag === 'Failure') {
            yield* debugLog.record({
              category: 'move',
              event: 'move.rejected',
              message: `plan rejected: ${outcome.failure.message}`,
              roomId: plan.sourceRoomId,
              playerIds: [...plan.playerIds],
              data: { reason: plan.reason, error: outcome.failure.message },
            })
            continue
          }

          if (outcome.success.kind === 'complete') budget -= plan.playerIds.length
          yield* debugLog.record({
            category: plan.reason.startsWith('level') ? 'level' : 'move',
            event: outcome.success.kind === 'complete' ? 'plan.completed' : 'plan.failed',
            message: `${plan.reason}: ${plan.sourceRoomId} -> ${plan.targetRoomId}`,
            roomId: plan.sourceRoomId,
            playerIds: [...plan.playerIds],
            data: {
              moveId: outcome.success.transaction.moveId,
              reason: plan.reason,
              status: outcome.success.kind,
            },
          })
        }
        return attempts
      })

    const runCycle: MoveSchedulerShape['runCycle'] = (now = Date.now()) =>
      Effect.gen(function* () {
        // Coalesce overlapping triggers: the second caller gets nothing to do.
        const busy = yield* Ref.modify(running, (value: boolean): readonly [boolean, boolean] => [value, true])
        if (busy) return 0
        return yield* cycle(now).pipe(Effect.ensuring(Ref.set(running, false)))
      })

    const stabilityView: MoveSchedulerShape['stability'] = () =>
      Effect.map(Ref.get(stability), (state) =>
        [...state.entries()].map(([roomId, record]) => ({
          roomId,
          cycles: record.cycles,
          stable: record.cycles >= options.confirmationCycles,
        })),
      )

    return { runCycle, stability: stabilityView } satisfies MoveSchedulerShape
  })

export const moveSchedulerLayer = (options: MoveSchedulerOptions) =>
  Layer.effect(
    MoveScheduler,
    Effect.flatMap(
      Effect.all({
        rooms: RoomStore,
        telemetry: TelemetryStore,
        moves: Moves,
        debugLog: DebugLog,
      }),
      (deps) => makeMoveScheduler(options, deps),
    ),
  )

export { ResultCode }
