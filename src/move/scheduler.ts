import { Context, Effect, Layer, Ref } from 'effect'
import { MAX_MOVE_GROUP, ROOM_CAPACITY, ResultCode } from '@that-sky/qwd-protocol'
import { Moves, moveLogContext, type MovesShape } from './moves.js'
import {
  activityOf,
  availableSlots,
  hasProtectedLevel,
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
  /** Optional liveness source; when present rooms on disconnected nodes are not planned. */
  readonly nodes?: { readonly node: (nodeId: string) => Effect.Effect<{ readonly nodeId: string; readonly connected: boolean; readonly connectedAt: number } | undefined> }
}

export interface StabilityEntry {
  readonly roomId: string
  readonly cycles: number
  readonly stable: boolean
}

export interface MoveSchedulerShape {
  /** Run one planning cycle now. Returns the number of plans attempted. */
  readonly runCycle: (now?: number) => Effect.Effect<number>
  readonly runProtectedRoom: (roomId: string) => Effect.Effect<void>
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

/** Where the scheduler last completed a move for one player. */
interface MoveMemory {
  readonly movedAt: number
  readonly sourceRoomId: string
  readonly targetRoomId: string
}

/** Error codes where another destination may still accept the same group. */
const TARGET_RETRYABLE = new Set<number>([
  ResultCode.NO_CAPACITY,
  ResultCode.STALE_PLAN,
  ResultCode.NODE_UNAVAILABLE,
  ResultCode.NODE_TIMEOUT,
  ResultCode.NOT_FOUND,
])

/** Cool-down for a rejected plan (for example a bonded-peer conflict). */
const REJECTED_PLAN_COOLDOWN_MS = 15_000

interface RejectedPlan {
  readonly at: number
  readonly errors: number
}

const planKey = (plan: MovePlan): string =>
  `${plan.sourceRoomId}:${[...plan.playerIds].sort().join(',')}:${plan.levelId ?? ''}:${plan.reason}`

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
    const memory = yield* Ref.make<ReadonlyMap<string, MoveMemory>>(new Map())
    const rejectedPlans = yield* Ref.make<ReadonlyMap<string, RejectedPlan>>(new Map())
    const running = yield* Ref.make(false)
    const protectedRunning = new Set<string>()

    /** Build the planning view for every known room. */
    const buildView = (now: number): Effect.Effect<PlanningView> =>
      Effect.gen(function* () {
        const listed = yield* rooms.rooms()
        const gapped = new Set(yield* telemetry.gapRooms())
        const moved = yield* Ref.get(memory)
        const planRooms: PlanRoom[] = []
        for (const room of listed) {
          // A room whose mirror lost the sequence chain is an approximation:
          // its roster may be stale, so planning must not act on it until a
          // snapshot restores the thread.
          if (gapped.has(room.roomId)) continue
          // Rooms on a disconnected node cannot execute a move; planning one
          // would only produce a dead transaction and noise.
          if (deps.nodes !== undefined) {
            const health = yield* deps.nodes.node(room.nodeId)
            if (health === undefined || !health.connected) continue
          }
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
                ...(stamps === undefined ? {} : { roomJoinedAt: stamps.roomJoinedAt, pendingLevelSplit: stamps.pendingLevelSplit }),
                ...(stamps?.levelChangedAt === undefined ? {} : { levelChangedAt: stamps.levelChangedAt }),
                ...(moved.get(location.playerId) === undefined
                  ? {}
                  : { movedAt: moved.get(location.playerId)?.movedAt }),
                status: observation?.status ?? 'ACTIVE',
              } satisfies PlannablePlayer
            })
          planRooms.push({
            roomId: room.roomId,
            occupancy: room.physicalPlayers,
            reservedSlots: room.reservedSlots,
            capacity: ROOM_CAPACITY,
            draining: room.draining,
            players,
            physical: players,
          })
        }

        const targets: TargetRoom[] = planRooms.map((room) => ({
          room,
          activity: activityOf(room, now, options.planner.distanceRadius),
          freeSlots: availableSlots(room),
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

    const cycle = (now: number, protectedSource?: string): Effect.Effect<number> =>
      Effect.gen(function* () {
        const view = yield* buildView(now)
        const protectedRooms = new Set(view.rooms.filter((room) => hasProtectedLevel(room, options.planner.protectedLevels))
          .map(({ roomId }) => roomId))

        const plans: MovePlan[] = []
        for (const source of view.rooms) {
          if (source.draining) continue
          if (protectedSource !== undefined && (source.roomId !== protectedSource || !protectedRooms.has(source.roomId))) continue
          const targets = view.targets.filter((target) => target.room.roomId !== source.roomId)
          plans.push(...planIsolation(source, targets, options.planner, now))
        }
        plans.sort((a, b) => Number(protectedRooms.has(b.sourceRoomId)) - Number(protectedRooms.has(a.sourceRoomId)))

        if (protectedSource === undefined) {
          const stableRooms = yield* refreshStability()
          for (const source of view.rooms) {
            if (!stableRooms.has(source.roomId)) continue
            const activity = view.activityByRoom.get(source.roomId)
            if (activity === undefined) continue
            const outcome = planMerge(source, activity, view.targets, options.planner, now)
            if (outcome.kind === 'plan') plans.push(outcome.plan)
          }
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
        const unavailableRooms = new Set<string>()
        const claimedPlayers = new Set<string>()
        const moved = yield* Ref.get(memory)
        const reverseWindow = Math.max(60_000, (options.planner.remigrateCooldownMs ?? 0) * 3)
        let budget = options.budgetPerCycle
        let attempts = 0
        const started = Date.now()
        const rejected = yield* Ref.get(rejectedPlans)

        const targetBlockedFor = (plan: MovePlan, targetRoomId: string): boolean =>
          plan.playerIds.some((playerId) => {
            const previous = moved.get(playerId)
            if (previous === undefined) return false
            if (now - previous.movedAt > reverseWindow) return false
            // Returning a player to the room it just left is the oscillation
            // users see as "being moved back and forth". Stay out of it.
            return previous.sourceRoomId === targetRoomId
          })

        for (const plan of plans) {
          if (attempts >= options.maxAttemptsPerCycle) break
          if (Date.now() - started >= options.maxCycleMs) break
          if (plan.playerIds.length === 0 || plan.playerIds.length > MAX_MOVE_GROUP) continue
          if (plan.playerIds.length > budget) continue
          // A mixed source room may have several disjoint minority groups to
          // isolate in the same cycle; do not skip the second plan merely
          // because its source room is already claimed. Player/target overlap
          // is prevented by claimedPlayers and claimedRooms below.
          if (busyRooms.has(plan.sourceRoomId)) continue
          const protectedSplit = plan.reason === 'level_isolation' && protectedRooms.has(plan.sourceRoomId)
          const sourceView = protectedSplit ? view.rooms.find(({ roomId }) => roomId === plan.sourceRoomId) : undefined
          const generations = sourceView?.players.filter(({ playerId }) => plan.playerIds.includes(playerId))
            .map(({ playerId, sessionId, lvSeq }) => `${playerId}:${sessionId}:${lvSeq}`).sort().join(',')
          const rejectionKey = generations === undefined ? planKey(plan) : `${planKey(plan)}:${generations}`
          const lastRejection = rejected.get(rejectionKey)
          if (
            lastRejection !== undefined &&
            now - lastRejection.at < REJECTED_PLAN_COOLDOWN_MS * Math.min(4, lastRejection.errors)
          ) {
            continue
          }
          if (plan.playerIds.some((playerId) => claimedPlayers.has(playerId) || busyPlayers.has(playerId))) {
            continue
          }

          const candidates = [plan.targetRoomId, ...(plan.alternativeTargets ?? [])].filter(
            (roomId, index, list) =>
              roomId !== plan.sourceRoomId &&
              list.indexOf(roomId) === index &&
              (protectedSplit || !targetBlockedFor(plan, roomId)) &&
              !busyRooms.has(roomId) &&
              !claimedRooms.has(roomId) &&
              !unavailableRooms.has(roomId),
          )
          if (candidates.length === 0) continue

          // `claimedRooms` tracks rooms already claimed as execution sources or
          // targets so another plan cannot pick them as a target and no two
          // plans fight over the same room. Multiple plans from the same
          // mixed source room are still allowed (the source check above was
          // removed); the source is marked claimed below when the first plan
          // starts.
          claimedRooms.add(plan.sourceRoomId)
          for (const playerId of plan.playerIds) claimedPlayers.add(playerId)
          const rejectedTargets = new Set<string>()
          let completed = false

          for (const targetRoomId of candidates) {
            if (attempts >= options.maxAttemptsPerCycle) break
            if (Date.now() - started >= options.maxCycleMs) break
            if (rejectedTargets.has(targetRoomId)) continue
            attempts += 1

            const outcome = yield* moves
              .execute({
                sourceRoomId: plan.sourceRoomId,
                targetRoomId,
                playerIds: plan.playerIds,
                reason: plan.reason,
                ...(plan.levelId === undefined ? {} : { levelId: plan.levelId }),
              })
              .pipe(Effect.result)

            if (outcome._tag === 'Failure') {
              rejectedTargets.add(targetRoomId)
              unavailableRooms.add(targetRoomId)
              yield* Ref.update(rejectedPlans, (current: ReadonlyMap<string, RejectedPlan>) => {
                const next = new Map(current)
                next.set(rejectionKey, {
                  at: now,
                  errors: Math.min(8, (next.get(rejectionKey)?.errors ?? 0) + 1),
                })
                return next
              })
              yield* debugLog.record({
                category: 'move',
                event: 'move.rejected',
                message: `plan rejected: ${outcome.failure.message}`,
                roomId: plan.sourceRoomId,
                playerIds: [...plan.playerIds],
                data: {
                  reason: plan.reason,
                  error: outcome.failure.message,
                  code: outcome.failure.code,
                  sourceRoomId: plan.sourceRoomId,
                  targetRoomId,
                  groupSize: plan.playerIds.length,
                  levelId: plan.levelId,
                },
              })
              if (TARGET_RETRYABLE.has(outcome.failure.code)) continue
              break
            }

            if (outcome.success.kind === 'complete') {
              completed = true
              budget -= plan.playerIds.length
              yield* Ref.update(memory, (current: ReadonlyMap<string, MoveMemory>) => {
                const next = new Map(current)
                for (const playerId of plan.playerIds) {
                  next.set(playerId, {
                    movedAt: now,
                    sourceRoomId: plan.sourceRoomId,
                    targetRoomId,
                  })
                }
                // Bound retained history so long-running managers do not grow
                // without limit.
                if (next.size > 10_000) {
                  const oldest = next.keys().next().value
                  if (oldest !== undefined) next.delete(oldest)
                }
                return next
              })
            }
            yield* debugLog.record({
              category: plan.reason.startsWith('level') ? 'level' : 'move',
              event: outcome.success.kind === 'complete' ? 'plan.completed' : 'plan.failed',
              message: `${plan.reason}: ${plan.sourceRoomId} -> ${targetRoomId}`,
              roomId: plan.sourceRoomId,
              playerIds: [...plan.playerIds],
              data: {
                ...moveLogContext(outcome.success.transaction),
                status: outcome.success.kind,
                ...(outcome.success.kind === 'failed' ? {
                  failure: outcome.success.reason,
                  sourceRejection: outcome.success.transaction.sourceRejection,
                  arrived: outcome.success.transaction.arrived,
                  left: outcome.success.transaction.left,
                  failed: outcome.success.transaction.failed,
                } : {}),
              },
            })
            if (completed) {
              claimedRooms.add(targetRoomId)
              break
            }
            // A transaction that ran and ended in the failed state (for
            // example the deadline passed without the client arriving) must
            // back off like a rejected plan; otherwise the scheduler re-issues
            // the same move every cycle and floods the log.
            yield* Ref.update(rejectedPlans, (current: ReadonlyMap<string, RejectedPlan>) => {
              const next = new Map(current)
              next.set(rejectionKey, {
                at: now,
                errors: Math.min(8, (next.get(rejectionKey)?.errors ?? 0) + 1),
              })
              return next
            })
            // A transaction that ran and ended in the failed state may have
            // touched the source players; do not start a second attempt for the
            // same group in the same cycle.
            rejectedTargets.add(targetRoomId)
            break
          }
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

    const runProtectedRoom: MoveSchedulerShape['runProtectedRoom'] = (roomId) =>
      Effect.gen(function* () {
        if (options.planner.protectedLevels.size === 0 || protectedRunning.has(roomId)) return
        const roster = yield* telemetry.roster(roomId)
        if (roster.size < 2) return
        const levels = new Set([...roster.values()].map((player) => player.levelId).filter((id): id is number => id !== undefined && id > 0))
        if (![...levels].some((id) => options.planner.protectedLevels.has(id))) return
        if (levels.size < 2) {
          const stamps = yield* telemetry.timestamps(roomId)
          if (![...stamps.values()].some(({ pendingLevelSplit }) => pendingLevelSplit)) return
        }
        if (protectedRunning.has(roomId)) return
        protectedRunning.add(roomId)
        yield* cycle(Date.now(), roomId).pipe(Effect.ensuring(Effect.sync(() => { protectedRunning.delete(roomId) })))
      })

    const stabilityView: MoveSchedulerShape['stability'] = () =>
      Effect.map(Ref.get(stability), (state) =>
        [...state.entries()].map(([roomId, record]) => ({
          roomId,
          cycles: record.cycles,
          stable: record.cycles >= options.confirmationCycles,
        })),
      )

    return { runCycle, runProtectedRoom, stability: stabilityView } satisfies MoveSchedulerShape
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
