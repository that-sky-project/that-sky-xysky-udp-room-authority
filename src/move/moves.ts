import { Context, Effect, Layer, Ref } from 'effect'
import { MAX_MOVE_GROUP, ROOM_CAPACITY, ResultCode, type ResolvedUdpEndpoint } from '@that-sky/qwd-protocol'
import { NodeCommands, type NodeCommandsShape } from '../node/node-commands.js'
import { CommandError } from '../node/pending-commands.js'
import { DebugLog, type DebugLogShape } from '../http/debug-log.js'
import { Metrics, type MetricsShape } from '../metrics/metrics.js'
import { RoomStore, type RoomStoreShape } from '../domain/room-store.js'
import { NodeRegistry, type NodeRegistryShape } from '../node/node-registry.js'
import { EndpointResolver, type EndpointResolverShape } from '../allocation/endpoint-resolver.js'
import type { MovePlan } from './planner.js'

/**
 * Move execution.
 *
 * A migration is a distributed transaction across two nodes and the client
 * between them, and it can fail at any step:
 *
 *   1. the target reserves capacity for the group (`move.prepare`)
 *   2. the source is told to hand the players over (`move.commit`)
 *   3. the players arrive at the target and leave the source (`move.completed`,
 *      `player.leave`)
 *
 * The only honest rule is that a step's ack means *that step* happened, nothing
 * more. A commit ack says the source accepted; it does not say anyone arrived.
 * A move is complete only when the target reports the players admitted and the
 * source reports them gone.
 *
 * Every transition is monotonic: an ack that arrives after a terminal state is
 * ignored, and capacity is released exactly once. The previous implementation
 * kept release state in two places and could free a slot twice or never.
 */

export type MoveStatus = 'prepared' | 'committed' | 'completed' | 'failed' | 'cancelled'

export interface MoveTransaction {
  readonly moveId: string
  readonly playerIds: ReadonlyArray<string>
  readonly sourceRoomId: string
  readonly targetRoomId: string
  readonly reason: MovePlan['reason']
  readonly levelId?: number | undefined
  readonly status: MoveStatus
  readonly createdAt: number
  readonly preparedAt?: number | undefined
  readonly committedAt?: number | undefined
  readonly deliveryDeadline?: number | undefined
  /** Expected identity of every participant, captured before the move. */
  readonly participants: ReadonlyArray<{
    readonly playerId: string
    readonly sessionId: string
    readonly levelId: number
    readonly lvSeq: number
  }>
  readonly arrived: ReadonlyArray<string>
  readonly left: ReadonlyArray<string>
  readonly failed: ReadonlyArray<string>
  readonly expiredAt?: number | undefined
}

export interface MoveOptions {
  /** How long a reservation stays valid on the target. */
  readonly reservationTtlMs: number
  /** Deadline for the prepare round trip. */
  readonly prepareTimeoutMs: number
  /** How long after commit the players have to arrive and leave. */
  readonly arrivalTimeoutMs: number
}

export interface ExecuteMoveInput {
  readonly sourceRoomId: string
  readonly targetRoomId: string
  readonly playerIds: ReadonlyArray<string>
  readonly reason: MovePlan['reason']
  readonly levelId?: number | undefined
}

/** Operator override: no policy gate applies, and the group may fill a room. */
export interface ManualMoveInput {
  readonly sourceRoomId: string
  readonly targetRoomId: string
  readonly playerIds: ReadonlyArray<string>
}

export interface ManualMoveResult {
  /**
   * One transaction per wire batch. The native move packet carries at most
   * `MAX_MOVE_GROUP` players, so a full room always needs more than one.
   */
  readonly moves: ReadonlyArray<MoveOutcome>
}

export type MoveOutcome =
  | { readonly kind: 'complete'; readonly transaction: MoveTransaction }
  | { readonly kind: 'failed'; readonly transaction: MoveTransaction; readonly reason: string }

export interface MovesShape {
  /** Start a move and drive it to a terminal state. */
  readonly execute: (input: ExecuteMoveInput) => Effect.Effect<MoveOutcome, CommandError>
  /**
   * Operator override.
   *
   * Manual moves ignore every planning policy: affinity bonds, level
   * composition and the group-size ceiling are all planner concerns, and an
   * operator asking for a move has already decided. Only physical facts remain
   * enforced (the rooms exist, the players are there, the target has room).
   *
   * The wire format carries at most `MAX_MOVE_GROUP` players per native move,
   * so a larger request is split into batches and run in order.
   */
  readonly executeManual: (input: ManualMoveInput) => Effect.Effect<ManualMoveResult, CommandError>
  /** A node reported that the source accepted or rejected the move. */
  readonly noteMoveResult: (input: {
    readonly moveId: string
    readonly accepted: boolean
    readonly movedPlayerIds: ReadonlyArray<string>
    readonly failedPlayerIds: ReadonlyArray<string>
  }) => Effect.Effect<void>
  /** The target admitted players. */
  readonly noteCompleted: (input: {
    readonly moveId: string
    readonly admittedPlayerIds: ReadonlyArray<string>
  }) => Effect.Effect<void>
  /** A player left a room; resolves the source side of a move. */
  readonly noteDeparted: (input: {
    readonly roomId: string
    readonly playerId: string
  }) => Effect.Effect<void>
  readonly get: (moveId: string) => Effect.Effect<MoveTransaction | undefined>
  readonly active: () => Effect.Effect<ReadonlyArray<MoveTransaction>>
  readonly list: () => Effect.Effect<ReadonlyArray<MoveTransaction>>
  /** Fail moves whose deadline passed and release their capacity. */
  readonly sweep: (now: number) => Effect.Effect<number>
  /** Re-evaluate active transactions against the latest room mirror. */
  readonly reconcile?: () => Effect.Effect<void>
}

export class Moves extends Context.Service<Moves, MovesShape>()('qwd/Moves') {}

let sequence = 0

/** Unique, sortable move identity. */
export const nextMoveId = (now: number): string => {
  sequence = sequence >= 1_000_000 ? 1 : sequence + 1
  return `move-${now.toString(36)}-${sequence.toString(36)}`
}

const moved = (current: MoveTransaction, next: Partial<MoveTransaction>): MoveTransaction => ({
  ...current,
  ...next,
})

const isActive = (transaction: MoveTransaction): boolean =>
  transaction.status === 'prepared' || transaction.status === 'committed'

export interface MoveDeps {
  readonly rooms: RoomStoreShape
  readonly nodes: NodeRegistryShape
  readonly commands: NodeCommandsShape
  readonly endpoints: EndpointResolverShape
  readonly debugLog: DebugLogShape
  readonly metrics: MetricsShape
}

export const makeMoves = (options: MoveOptions, deps: MoveDeps) =>
  Effect.gen(function* () {
    const { rooms, nodes, commands, endpoints, debugLog, metrics } = deps
    const transactions = yield* Ref.make<ReadonlyMap<string, MoveTransaction>>(new Map())
    /**
     * Target reservation details for each move that successfully prepared.
     * Kept so a transaction that ends outside the execute waiter (sweep,
     * failed result event, terminal settle) still releases the target hold.
     */
    const preparedHolds = new Map<string, {
      readonly target: { readonly nodeId: string; readonly roomId: string }
      readonly ackData: Readonly<Record<string, unknown>> | undefined
    }>()

    const update = (
      moveId: string,
      change: (transaction: MoveTransaction) => MoveTransaction,
    ): Effect.Effect<MoveTransaction | undefined> =>
      Ref.modify(transactions, (value: ReadonlyMap<string, MoveTransaction>): readonly [MoveTransaction | undefined, ReadonlyMap<string, MoveTransaction>] => {
        const current = value.get(moveId)
        if (current === undefined) return [undefined, value]
        const next = change(current)
        return [next, new Map(value).set(moveId, next)]
      })

    const record = (
      category: 'move' | 'level',
      event: string,
      message: string,
      transaction: MoveTransaction,
      data: Record<string, unknown> = {},
    ): Effect.Effect<void> =>
      debugLog.record({
        category,
        event,
        message,
        roomId: transaction.targetRoomId,
        playerIds: [...transaction.playerIds],
        data: { moveId: transaction.moveId, reason: transaction.reason, ...data },
      })

    /**
     * Resolve a move to its terminal state if every participant has arrived and
     * left, and release its capacity exactly once.
     *
     * Arrival is proven either by the target node's `move.completed` event or by
     * the manager's own mirror showing the player in the target room. A source
     * `move.result` accepted=true only acknowledges the source hand-off; it is
     * not evidence of arrival and must never complete a transaction by itself.
     */
    const settle = (transaction: MoveTransaction): Effect.Effect<MoveTransaction> =>
      Effect.gen(function* () {
        if (transaction.status !== 'committed') return transaction
        const remaining = transaction.playerIds.filter((id) => !transaction.failed.includes(id))
        let resolved = true
        for (const id of remaining) {
          if (!transaction.left.includes(id)) {
            resolved = false
            break
          }
          if (transaction.arrived.includes(id)) continue
          const location = yield* rooms.location(id)
          if (location === undefined || location.roomId !== transaction.targetRoomId) {
            resolved = false
            break
          }
        }
        if (!resolved) return transaction
        const final: MoveStatus = remaining.length === 0 ? 'failed' : 'completed'
        const previousStatus: MoveStatus = (transaction as MoveTransaction).status
        const next = yield* update(transaction.moveId, (current) =>
          isActive(current) ? moved(current, { status: final }) : current,
        )
        if (next !== undefined && next.status === final && previousStatus !== (final as MoveStatus)) {
          yield* metrics.increment('moves', [transaction.reason, final])
          yield* record('move', 'move.resolved', `move ${transaction.moveId} ${final}`, next, {
            arrived: [...next.arrived],
            left: [...next.left],
            failed: [...next.failed],
          })
          if (final === 'failed') {
            yield* releaseHold(next)
          } else {
            // Completion consumes the target reservation; it must not be
            // cancelled afterwards.
            preparedHolds.delete(transaction.moveId)
          }
        }
        return next ?? transaction
      })

    /** Fail a move and let the caller decide what to do with the target hold. */
    const failMove = (
      transaction: MoveTransaction,
      reason: string,
      code: number,
    ): Effect.Effect<CommandError> =>
      Effect.gen(function* () {
        yield* update(transaction.moveId, (current) =>
          isActive(current) ? moved(current, { status: 'failed' }) : current,
        )
        yield* metrics.increment('moves', [transaction.reason, 'failed'])
        yield* record('move', 'move.failed', `move ${transaction.moveId} failed: ${reason}`, transaction, {
          failure: reason,
        })
        return new CommandError({ message: reason, code })
      })

    const execute: MovesShape['execute'] = (input): Effect.Effect<MoveOutcome, CommandError> =>
      Effect.gen(function* () {
        const manual = input.reason === 'manual'
        if (input.playerIds.length === 0) {
          return yield* new CommandError({
            message: 'move has no players',
            code: ResultCode.BAD_REQUEST,
          })
        }
        // A planner plan is bounded by the wire format; a manual request is
        // batched before it gets here, so the same ceiling still applies.
        if (input.playerIds.length > MAX_MOVE_GROUP) {
          return yield* new CommandError({
            message: `move group exceeds ${MAX_MOVE_GROUP} players`,
            code: ResultCode.BAD_REQUEST,
          })
        }

        const source = yield* rooms.room(input.sourceRoomId)
        const target = yield* rooms.room(input.targetRoomId)
        if (source === undefined || target === undefined) {
          return yield* new CommandError({
            message: 'source or target room is unknown',
            code: ResultCode.NOT_FOUND,
          })
        }
        if (source.nodeId === target.nodeId && source.roomId === target.roomId) {
          return yield* new CommandError({ message: 'source and target are the same room', code: ResultCode.BAD_REQUEST })
        }

        // Capture every participant's identity before anything moves, so the
        // source can refuse the commit if one of them reconnected meanwhile.
        const participants: Array<{
          playerId: string
          sessionId: string
          levelId: number
          lvSeq: number
        }> = []
        for (const playerId of input.playerIds) {
          const location = yield* rooms.location(playerId)
          if (location === undefined || location.roomId !== source.roomId) {
            return yield* new CommandError({
              message: `player ${playerId} is not in the source room`,
              code: ResultCode.STALE_PLAN,
            })
          }
          // A manual move is an explicit operator instruction: a player whose
          // identity is not fully known (no level yet) still moves, and the
          // source is told to check presence only rather than a generation.
          if (location.sessionId === undefined || location.lvSeq === undefined || location.level === undefined) {
            if (manual) continue
            return yield* new CommandError({
              message: `player ${playerId} has no complete identity`,
              code: ResultCode.STALE_PLAN,
            })
          }
          participants.push({
            playerId,
            sessionId: location.sessionId,
            levelId: location.level,
            lvSeq: location.lvSeq,
          })
        }

        const now = Date.now()
        const transaction: MoveTransaction = {
          moveId: nextMoveId(now),
          playerIds: [...input.playerIds],
          sourceRoomId: source.roomId,
          targetRoomId: target.roomId,
          reason: input.reason,
          ...(input.levelId === undefined ? {} : { levelId: input.levelId }),
          status: 'prepared',
          createdAt: now,
          participants,
          arrived: [],
          left: [],
          failed: [],
        }
        yield* Ref.update(transactions, (value) => new Map(value).set(transaction.moveId, transaction))
        yield* record('move', 'move.prepared', `move ${transaction.moveId} planned`, transaction, {
          sourceRoomId: source.roomId,
          targetRoomId: target.roomId,
        })

        // 1. Target reserves capacity.
        const prepared = yield* commands
          .send({
            nodeId: target.nodeId,
            command: 'move.prepare',
            payload: {
              roomId: target.roomId,
              moveId: transaction.moveId,
              playerIds: transaction.playerIds,
              expectedVersion: target.version,
              ttlMs: options.reservationTtlMs,
            },
          })
          .pipe(
            Effect.timeoutOrElse({
              duration: options.prepareTimeoutMs,
              orElse: () =>
                Effect.fail(
                  new CommandError({
                    message: 'target prepare timed out',
                    code: ResultCode.NODE_TIMEOUT,
                    nodeId: target.nodeId,
                  }),
                ),
            }),
          )
          .pipe(Effect.result)

        if (prepared._tag === 'Failure') {
          const error = yield* failMove(transaction, prepared.failure.message, prepared.failure.code)
          return yield* error
        }
        if (prepared.success.code !== ResultCode.OK) {
          const error = yield* failMove(
            transaction,
            prepared.success.message ?? 'target refused the reservation',
            prepared.success.code,
          )
          return yield* error
        }
        const lease = readLease(prepared.success.data)
        if (lease === undefined) {
          const error = yield* failMove(transaction, 'target prepared without a lease', ResultCode.PROTOCOL_ERROR)
          return yield* error
        }

        const preparedAt = Date.now()
        const deliveryDeadline = Math.min(lease, preparedAt + options.arrivalTimeoutMs)
        yield* update(transaction.moveId, (current) =>
          moved(current, { preparedAt, deliveryDeadline }),
        )
        preparedHolds.set(transaction.moveId, { target, ackData: prepared.success.data })

        // 2. Resolve the destination to an IPv4 address, then re-validate the
        // target against the facts that actually matter for this move.
        //
        // The local `revision` bumps on every accepted telemetry frame, and a
        // node publishes telemetry every second: comparing it across a DNS
        // lookup or node round trip made almost every move fail with "target
        // changed during prepare". Instead require that the target is still
        // owned by the same node connection, still has room for the group
        // (physical plus node-reserved seats), and still has a compatible
        // level composition.
        const scope = yield* endpoints.scope
        const endpointResolved = yield* Effect.result(
          scope.resolve({ udpHost: target.advertisedHost, udpPort: target.udpPort }),
        )
        if (endpointResolved._tag === 'Failure') {
          const error = yield* failMove(transaction, endpointResolved.failure.message, endpointResolved.failure.code)
          yield* cancelHold(transaction, target, prepared.success.data)
          return yield* error
        }
        const currentTarget: typeof target | undefined = yield* rooms.room(target.roomId)
        if (
          currentTarget === undefined ||
          currentTarget.nodeId !== target.nodeId ||
          currentTarget.epoch !== target.epoch
        ) {
          const error = yield* failMove(transaction, 'target changed during prepare', ResultCode.STALE_PLAN)
          yield* cancelHold(transaction, target, prepared.success.data)
          return yield* error
        }
        const targetOccupancy = yield* rooms.occupancy(target.roomId, [], Date.now())
        // The prepare ack tells us this group's own reservation is held on the
        // target; any other reserved seats are counted too, so a room that
        // filled between planning and prepare is rejected here instead of
        // letting the source start a migration nobody can finish.
        const groupSize = transaction.playerIds.length
        const reservedByNode = Math.max(0, currentTarget.reservedSlots - groupSize)
        if (
          targetOccupancy === undefined ||
          currentTarget.physicalPlayers + reservedByNode + groupSize > ROOM_CAPACITY
        ) {
          const error = yield* failMove(transaction, 'target room is full', ResultCode.NO_CAPACITY)
          yield* cancelHold(transaction, target, prepared.success.data)
          return yield* error
        }
        if (!manual && participants.length === transaction.playerIds.length) {
          const movingLevels = new Set(participants.map((participant) => participant.levelId))
          const targetLevels = targetOccupancy.levels
          const compatible =
            movingLevels.size === 1 &&
            (targetLevels.size === 0 ||
              (targetLevels.size === 1 && targetLevels.has([...movingLevels][0] as number)))
          if (!compatible) {
            const error = yield* failMove(transaction, 'target level composition changed', ResultCode.STALE_PLAN)
            yield* cancelHold(transaction, target, prepared.success.data)
            return yield* error
          }
        }

        // 3. Source hands the players over.
        const committed = yield* commands
          .send({
            nodeId: source.nodeId,
            command: 'move.commit',
            payload: {
              roomId: source.roomId,
              moveId: transaction.moveId,
              playerIds: transaction.playerIds,
              toRoomId: target.roomId,
              udpHost: endpointResolved.success.udpHost,
              udpPort: endpointResolved.success.udpPort,
              reason: input.reason === 'level_isolation'
                ? 'level-isolation'
                : input.reason === 'level_consolidation'
                  ? 'level-consolidation'
                  : input.reason === 'low_activity_merge'
                    ? 'merge'
                    : input.reason === 'manual'
                      ? 'manual'
                      : 'capacity-rebalance',
              expiresAt: deliveryDeadline,
              // An operator override may include a player whose identity is not
              // fully known; omitting the snapshot tells the source to validate
              // presence only, instead of a generation that would reject it.
              ...(participants.length === transaction.playerIds.length
                ? { expectedParticipants: participants }
                : {}),
            },
          })
          .pipe(Effect.result)

        if (committed._tag === 'Failure') {
          const error = yield* failMove(transaction, committed.failure.message, committed.failure.code)
          yield* cancelHold(transaction, target, prepared.success.data)
          return yield* error
        }
        if (committed.success.code !== ResultCode.OK) {
          const error = yield* failMove(
            transaction,
            committed.success.message ?? 'source refused the commit',
            committed.success.code,
          )
          yield* cancelHold(transaction, target, prepared.success.data)
          return yield* error
        }

        const afterCommit = yield* update(transaction.moveId, (current) => {
          if (!isActive(current)) return current
          return moved(current, {
            status: 'committed',
            committedAt: Date.now(),
            deliveryDeadline,
          })
        })
        yield* metrics.increment('moves', [transaction.reason, 'committed'])
        yield* record('move', 'move.committed', `move ${transaction.moveId} committed`, afterCommit ?? transaction, {
          sourceRoomId: source.roomId,
          targetRoomId: target.roomId,
          deliveryDeadline,
        })

        // 4. Wait for arrival and departure facts, bounded by the deadline.
        // The target has already reserved the seats for this group; keep that
        // reservation alive until the players arrive so another allocation or
        // move cannot take the seats in between.
        return yield* waitForResolution(
          afterCommit ?? transaction,
          target,
          target.version,
          prepared.success.data,
        )
      }) as Effect.Effect<MoveOutcome, CommandError>

    /** Poll the transaction until it resolves or its deadline passes. */
    const waitForResolution = (
      start: MoveTransaction,
      target: { readonly nodeId: string; readonly roomId: string },
      expectedVersion: number,
      ackData: Readonly<Record<string, unknown>> | undefined,
    ): Effect.Effect<MoveOutcome> =>
      Effect.gen(function* () {
        const renewEveryMs = Math.max(200, Math.floor(options.reservationTtlMs / 2))
        let lastRenewAt = Date.now()
        const renew = (transaction: MoveTransaction): Effect.Effect<void> =>
          Effect.gen(function* () {
            const now = Date.now()
            if (now - lastRenewAt < renewEveryMs) return
            lastRenewAt = now
            // `move.prepare` is idempotent on the node: repeating it for the
            // same moveId renews the existing reservation without reserving
            // another seat (and refuses if players already arrived). The
            // original expectedVersion is kept; the node checks it only when
            // creating a new reservation, and a repeated prepare returns an
            // idempotent ack once the reservation exists.
            yield* commands
              .send({
                nodeId: target.nodeId,
                command: 'move.prepare',
                payload: {
                  roomId: target.roomId,
                  moveId: transaction.moveId,
                  playerIds: transaction.playerIds,
                  // The reservation is renewed by repeating prepare for the
                  // same moveId. Use the original room version only if it is
                  // still within the node's tolerance; omitting it would fail
                  // schema validation, so send a version the node accepts by
                  // keeping the original payload value captured before commit.
                  expectedVersion,
                  ttlMs: options.reservationTtlMs,
                },
              })
              .pipe(Effect.ignore)
          })
        const poll = (transaction: MoveTransaction): Effect.Effect<MoveOutcome> =>
          Effect.gen(function* () {
            const current = (yield* Ref.get(transactions)).get(transaction.moveId) ?? transaction
            const resolved = yield* settle(current)
            if (!isActive(resolved)) {
              if (resolved.status !== 'completed') {
                // A move that failed after prepare must release the target
                // seats it reserved, not leave them held until TTL expiry.
                yield* releaseHold(resolved)
              }
              return resolved.status === 'completed'
                ? { kind: 'complete', transaction: resolved }
                : {
                    kind: 'failed',
                    transaction: resolved,
                    reason: resolved.status === 'failed' ? 'move failed' : 'move cancelled',
                  }
            }
            const now = Date.now()
            if (resolved.deliveryDeadline !== undefined && now >= resolved.deliveryDeadline) {
              yield* update(resolved.moveId, (value) =>
                isActive(value) ? moved(value, { status: 'failed', expiredAt: now }) : value,
              )
              yield* metrics.increment('moves', [resolved.reason, 'failed'])
              yield* record('move', 'move.expired', `move ${resolved.moveId} expired`, resolved)
              yield* releaseHold(resolved)
              return { kind: 'failed', transaction: resolved, reason: 'move deadline passed' }
            }
            yield* renew(resolved)
            yield* Effect.sleep(50)
            return yield* poll(resolved)
          })
        return yield* poll(start)
      })

    /** Tell the target to drop a reservation the move never used. */
    const cancelHold = (
      transaction: MoveTransaction,
      target: { readonly nodeId: string; readonly roomId: string },
      ackData: Readonly<Record<string, unknown>> | undefined,
    ): Effect.Effect<void> =>
      Effect.gen(function* () {
        preparedHolds.delete(transaction.moveId)
        yield* sendCancel(transaction, target, ackData)
      })

    /**
     * Release the target hold for a transaction that reached a terminal,
     * non-completed state outside the execute waiter. Idempotent: the hold
     * record is consumed so the cancel is sent at most once.
     */
    const releaseHold = (transaction: MoveTransaction): Effect.Effect<void> =>
      Effect.gen(function* () {
        const hold = preparedHolds.get(transaction.moveId)
        if (hold === undefined) return
        preparedHolds.delete(transaction.moveId)
        yield* sendCancel(transaction, hold.target, hold.ackData)
      })

    const sendCancel = (
      transaction: MoveTransaction,
      target: { readonly nodeId: string; readonly roomId: string },
      ackData: Readonly<Record<string, unknown>> | undefined,
    ): Effect.Effect<void> =>
      Effect.gen(function* () {
        const token = typeof ackData?.['reservationToken'] === 'string'
          ? ackData['reservationToken']
          : undefined
        yield* commands
          .send({
            nodeId: target.nodeId,
            command: 'move.cancel',
            payload: {
              roomId: target.roomId,
              moveId: transaction.moveId,
              playerIds: transaction.playerIds,
              ...(token === undefined ? {} : { reservationToken: token }),
            },
          })
          .pipe(Effect.ignore)
      })

    const noteMoveResult: MovesShape['noteMoveResult'] = (input) =>
      Effect.gen(function* () {
        const current = (yield* Ref.get(transactions)).get(input.moveId)
        if (current === undefined || !isActive(current)) return
        if (input.accepted) {
          // Source accepted / acknowledged the hand-off. This is NOT target
          // admission: only the target's `move.completed` event (or the target
          // mirror showing the player) may mark a participant as arrived.
          return
        }
        const next = yield* update(input.moveId, (value) => {
          if (!isActive(value)) return value
          const failed = new Set([
            ...value.failed,
            ...(input.failedPlayerIds.length > 0 ? input.failedPlayerIds : value.playerIds),
          ])
          const status = failed.size >= value.playerIds.length ? 'failed' : value.status
          return moved(value, { failed: [...failed], status })
        })
        if (next !== undefined) {
          yield* settle(next)
          if (next.status === 'failed') yield* releaseHold(next)
        }
      })

    const noteCompleted: MovesShape['noteCompleted'] = (input) =>
      Effect.gen(function* () {
        const current = (yield* Ref.get(transactions)).get(input.moveId)
        if (current === undefined || !isActive(current)) return
        const next = yield* update(input.moveId, (value) => {
          if (!isActive(value)) return value
          const arrived = new Set([...value.arrived, ...input.admittedPlayerIds])
          return moved(value, { arrived: [...arrived] })
        })
        if (next !== undefined) yield* settle(next)
      })

    const noteDeparted: MovesShape['noteDeparted'] = (input) =>
      Effect.gen(function* () {
        const all = yield* Ref.get(transactions)
        for (const transaction of all.values()) {
          if (!isActive(transaction)) continue
          if (transaction.sourceRoomId !== input.roomId) continue
          if (!transaction.playerIds.includes(input.playerId)) continue
          const next = yield* update(transaction.moveId, (value) => {
            if (!isActive(value)) return value
            const left = new Set([...value.left, input.playerId])
            return moved(value, { left: [...left] })
          })
          if (next !== undefined) yield* settle(next)
        }
      })

    const get: MovesShape['get'] = (moveId) => Effect.map(Ref.get(transactions), (value) => value.get(moveId))

    const active: MovesShape['active'] = () =>
      Effect.map(Ref.get(transactions), (value) => [...value.values()].filter(isActive))

    const list: MovesShape['list'] = () =>
      Effect.map(Ref.get(transactions), (value) => [...value.values()])

    const sweep: MovesShape['sweep'] = (now) =>
      Effect.gen(function* () {
        const all = yield* Ref.get(transactions)
        let expired = 0
        for (const transaction of all.values()) {
          if (!isActive(transaction)) continue
          const deadline = transaction.status === 'prepared'
            ? transaction.createdAt + options.prepareTimeoutMs
            : transaction.deliveryDeadline ?? Number.POSITIVE_INFINITY
          if (now < deadline) continue
          yield* update(transaction.moveId, (value) =>
            isActive(value) ? moved(value, { status: 'failed', expiredAt: now }) : value,
          )
          yield* metrics.increment('moves', [transaction.reason, 'failed'])
          yield* record('move', 'move.expired', `move ${transaction.moveId} expired`, transaction)
          yield* releaseHold(transaction)
          expired += 1
        }
        // Drop long-resolved transactions so the map does not grow forever.
        yield* Ref.update(transactions, (value) => {
          const next = new Map<string, MoveTransaction>()
          for (const [id, transaction] of value) {
            const terminal = !isActive(transaction)
            if (terminal && now - transaction.createdAt > 5 * 60_000) continue
            next.set(id, transaction)
          }
          return next
        })
        return expired
      })

    /**
     * Operator override.
     *
     * Every policy a planner applies — affinity bonds, level composition, the
     * seven-player ceiling — exists to keep automatic decisions sane. An
     * operator asking for a specific move has already made that decision, so
     * only physical limits remain: the rooms must exist, the players must be in
     * the source, and the target must have capacity.
     *
     * The native packet carries at most `MAX_MOVE_GROUP` players, so a larger
     * request is split into batches and run in order. Each batch is its own
     * transaction; a batch that fails is reported and the rest still run.
     */
    const executeManual: MovesShape['executeManual'] = (input): Effect.Effect<ManualMoveResult, CommandError> =>
      Effect.gen(function* () {
        if (input.playerIds.length === 0) {
          return yield* new CommandError({ message: 'move has no players', code: ResultCode.BAD_REQUEST })
        }
        if (new Set(input.playerIds).size !== input.playerIds.length) {
          return yield* new CommandError({ message: 'move repeats a player', code: ResultCode.BAD_REQUEST })
        }

        const moves: Array<MoveOutcome> = []
        for (let index = 0; index < input.playerIds.length; index += MAX_MOVE_GROUP) {
          const batch = input.playerIds.slice(index, index + MAX_MOVE_GROUP)
          const outcome = yield* execute({
            sourceRoomId: input.sourceRoomId,
            targetRoomId: input.targetRoomId,
            playerIds: batch,
            reason: 'manual',
          })
          moves.push(outcome)
        }
        return { moves }
      })

    const reconcile: NonNullable<MovesShape['reconcile']> = () =>
      Effect.gen(function* () {
        const all = yield* Ref.get(transactions)
        for (const transaction of all.values()) {
          if (!isActive(transaction)) continue
          const next = yield* settle(transaction)
          if (next.status === 'completed') preparedHolds.delete(next.moveId)
        }
      })

    return {
      execute,
      executeManual,
      noteMoveResult,
      noteCompleted,
      noteDeparted,
      get,
      active,
      list,
      sweep,
      reconcile,
    } satisfies MovesShape
  })

/** Read a reservation lease from a prepare ack. */
const readLease = (data: Readonly<Record<string, unknown>> | undefined): number | undefined => {
  const value = data?.['expiresAt']
  return typeof value === 'number' && Number.isSafeInteger(value) && value > Date.now() ? value : undefined
}

export const movesLayer = (options: MoveOptions) =>
  Layer.effect(
    Moves,
    Effect.flatMap(
      Effect.all({
        rooms: RoomStore,
        nodes: NodeRegistry,
        commands: NodeCommands,
        endpoints: EndpointResolver,
        debugLog: DebugLog,
        metrics: Metrics,
      }),
      (deps) => makeMoves(options, deps),
    ),
  )

export type { ResolvedUdpEndpoint }
