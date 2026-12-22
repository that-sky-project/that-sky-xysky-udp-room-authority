import { Context, Effect, Layer, Ref } from 'effect'
import {
  ROOM_CAPACITY,
  type DeltaFrame,
  type OccupancyFacts,
  type PlayerObservation,
  type SnapshotFrame,
} from '@that-sky/qwd-protocol'
import { compareObservation } from './generation.js'
import type { RoomStoreShape } from './room-store.js'

/**
 * The node-pushed room mirror.
 *
 * Control plane v2 has the room node publish one ordered stream per
 * connection: a `hello`, a `snapshot`, then contiguous `delta` frames. This
 * store is the manager's replica of that stream. Every frame is a *claim*; the
 * store decides whether the claim may become truth, and the rules are strict
 * because each one corresponds to a failure that has actually happened:
 *
 *   - a snapshot always replaces the mirror whole and establishes a new `seq`;
 *   - a delta is accepted only on top of the exact baseline it names
 *     (`baseSeq === lastSeq`) and must advance by exactly one;
 *   - a sequence that does not advance is a late frame, not new truth;
 *   - a frame that contradicts a player's known connection is rejected whole,
 *     never partially applied;
 *   - a rejected frame still proves the node is alive, but changes no state.
 *
 * A gap is not repaired by guessing. The outcome carries `resync: true` and the
 * caller asks the node for a fresh snapshot (`room.resync`). Until the snapshot
 * arrives the room stays in `gaps`, so planning refuses to act on an
 * approximation.
 */

export type RejectionReason =
  | 'unknown_room'
  | 'wrong_owner'
  | 'stale_epoch'
  | 'stale_sequence'
  | 'sequence_gap'
  | 'duplicate_player'
  | 'session_mismatch'
  | 'old_generation'
  | 'conflicting_level'
  | 'capacity_exceeded'
  | 'invalid_capacity'

export interface Rejection {
  readonly reason: RejectionReason
  readonly seq: number
  /** The player whose observation triggered the rejection, when applicable. */
  readonly playerId?: string | undefined
  readonly detail?: Readonly<Record<string, unknown>> | undefined
}

/** When a player joined its room and when its level last changed. */
export interface PlayerTimestamps {
  readonly roomJoinedAt: number
  readonly levelChangedAt: number | undefined
  readonly pendingLevelSplit: boolean
}

/** History used to derive the settle windows the planner checks. */
interface PlayerHistory {
  readonly roomId: string
  readonly sessionId: string | undefined
  readonly levelId: number | undefined
  readonly roomJoinedAt: number
  readonly levelChangedAt: number | undefined
  readonly pendingLevelSplit: boolean
}

/** One room's accepted mirror state. */
export interface RoomMirrorState {
  readonly roomId: string
  readonly nodeId: string
  /** Connection epoch the mirror belongs to; a reconnect invalidates it. */
  readonly connectedAt: number
  readonly seq: number
  readonly roster: ReadonlyMap<string, PlayerObservation>
  readonly occupancy: OccupancyFacts
}

/**
 * A gap means the manager has lost the thread of a room's mirror.
 *
 * It is recorded so planning can refuse to act on an approximation, and it is
 * cleared only by an accepted snapshot, never by a delta that happens to parse.
 */
export interface MirrorGap {
  readonly since: number
  readonly dropped: number
  readonly last: Rejection
}

export type MirrorApplyOutcome =
  | { readonly accepted: true; readonly state: RoomMirrorState; readonly snapshot: boolean }
  | { readonly accepted: false; readonly rejection: Rejection; readonly resync: boolean }

export interface MirrorStoreShape {
  /** Accepted mirror state including its roster; `undefined` when no mirror exists. */
  readonly state: (roomId: string) => Effect.Effect<RoomMirrorState | undefined>
  readonly gap: (roomId: string) => Effect.Effect<MirrorGap | undefined>
  readonly gapRooms: () => Effect.Effect<ReadonlyArray<string>>
  /** Roster the manager currently trusts; empty when the room has no mirror. */
  readonly roster: (roomId: string) => Effect.Effect<ReadonlyMap<string, PlayerObservation>>
  /**
   * Settle timestamps for every player in a room's roster.
   *
   * `roomJoinedAt` moves when a player appears in a room or reconnects with a
   * new session; `levelChangedAt` moves when its level id changes. The planner
   * compares these against the configured cooldown windows.
   */
  readonly timestamps: (roomId: string) => Effect.Effect<ReadonlyMap<string, PlayerTimestamps>>
  readonly applySnapshot: (input: {
    readonly snapshot: SnapshotFrame
    readonly nodeId: string
    readonly connectedAt: number
    readonly rooms: RoomStoreShape
    readonly now: number
  }) => Effect.Effect<MirrorApplyOutcome>
  readonly applyDelta: (input: {
    readonly delta: DeltaFrame
    readonly nodeId: string
    readonly connectedAt: number
    readonly rooms: RoomStoreShape
    readonly now: number
  }) => Effect.Effect<MirrorApplyOutcome>
  readonly forget: (roomId: string) => Effect.Effect<void>
  /** Clear a gap after a snapshot was accepted. */
  readonly clearGap: (roomId: string) => Effect.Effect<boolean>
}

export type TelemetryStoreShape = MirrorStoreShape

export class TelemetryStore extends Context.Service<TelemetryStore, MirrorStoreShape>()(
  'qwd/TelemetryStore',
) {}

interface StoreState {
  rooms: ReadonlyMap<string, RoomMirrorState>
  gaps: ReadonlyMap<string, MirrorGap>
  /** playerId -> join/level-change history used by planner settle windows. */
  history: ReadonlyMap<string, PlayerHistory>
}

const EMPTY: StoreState = { rooms: new Map(), gaps: new Map(), history: new Map() }

/** In-place helpers for the single-owner Ref maps (see room-store for the rationale). */
const mutableRooms = (state: StoreState): Map<string, RoomMirrorState> =>
  state.rooms as Map<string, RoomMirrorState>
const mutableGaps = (state: StoreState): Map<string, MirrorGap> =>
  state.gaps as Map<string, MirrorGap>
const mutableHistory = (state: StoreState): Map<string, PlayerHistory> =>
  state.history as Map<string, PlayerHistory>

const rejected = (rejection: Rejection, resync: boolean): MirrorApplyOutcome => ({
  accepted: false,
  rejection,
  resync,
})

/** Reject anything the protocol does not permit for room occupancy. */
const checkOccupancy = (
  occupancy: OccupancyFacts,
  rosterSize: number,
  seq: number,
): Rejection | undefined => {
  if (occupancy.physicalPlayers < rosterSize) {
    return {
      reason: 'invalid_capacity',
      seq,
      detail: { physicalPlayers: occupancy.physicalPlayers, roster: rosterSize },
    }
  }
  if (occupancy.activePlayers > occupancy.physicalPlayers) {
    return {
      reason: 'invalid_capacity',
      seq,
      detail: { activePlayers: occupancy.activePlayers, physicalPlayers: occupancy.physicalPlayers },
    }
  }
  if (occupancy.physicalPlayers + occupancy.reservedSlots > ROOM_CAPACITY) {
    return {
      reason: 'invalid_capacity',
      seq,
      detail: {
        physicalPlayers: occupancy.physicalPlayers,
        reservedSlots: occupancy.reservedSlots,
      },
    }
  }
  return undefined
}

type Identity = {
  readonly sessionId?: string | undefined
  readonly lvSeq?: number | undefined
  readonly level?: number | undefined
}

/**
 * Remember the identity to compare against, but only for a matching session.
 *
 * A different session is a reconnect and is always legitimate; only the same
 * session can prove a generation went backwards.
 */
const matchingIdentities = (
  candidates: ReadonlyArray<Identity>,
  observation: PlayerObservation,
): Identity | undefined =>
  candidates.find(
    (candidate) => candidate.sessionId !== undefined && candidate.sessionId === observation.sessionId,
  )

export const makeTelemetryStore = () =>
  Effect.gen(function* () {
    const ref = yield* Ref.make<StoreState>({ rooms: new Map(), gaps: new Map(), history: new Map() })

    const state: MirrorStoreShape['state'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.rooms.get(roomId))

    const gap: MirrorStoreShape['gap'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.gaps.get(roomId))

    const gapRooms: MirrorStoreShape['gapRooms'] = () =>
      Effect.map(Ref.get(ref), (value) => [...value.gaps.keys()])

    const roster: MirrorStoreShape['roster'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.rooms.get(roomId)?.roster ?? new Map())

    const timestamps: MirrorStoreShape['timestamps'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => {
        const result = new Map<string, PlayerTimestamps>()
        const roster = value.rooms.get(roomId)?.roster
        if (roster === undefined) return result
        for (const playerId of roster.keys()) {
          const history = value.history.get(playerId)
          if (history === undefined) continue
          result.set(playerId, {
            roomJoinedAt: history.roomJoinedAt,
            levelChangedAt: history.levelChangedAt,
            pendingLevelSplit: history.pendingLevelSplit,
          })
        }
        return result
      })

    /**
     * Record when each observed player joined a room or changed level.
     *
     * A missing history entry means "just arrived": the first observation of a
     * player starts both windows at `now`. A changed room or session restarts
     * the join window (a reconnect is a new presence); a changed level id
     * restarts the level-change window. Observations refresh the mirror's own
     * timestamps but do not extend these windows.
     */
    const recordHistory = (
      state_: StoreState,
      roomId: string,
      roster: ReadonlyMap<string, PlayerObservation>,
      now: number,
    ): void => {
      const history = mutableHistory(state_)
      for (const [playerId, observation] of roster) {
        const previous = history.get(playerId)
        const level = observation.levelId !== undefined && observation.levelId > 0
          ? observation.levelId
          : undefined
        if (previous === undefined) {
          history.set(playerId, {
            roomId,
            sessionId: observation.sessionId,
            levelId: level,
            roomJoinedAt: now,
            levelChangedAt: undefined,
            pendingLevelSplit: false,
          })
          continue
        }
        const roomChanged = previous.roomId !== roomId
        const sessionChanged =
          observation.sessionId !== undefined &&
          previous.sessionId !== undefined &&
          previous.sessionId !== observation.sessionId
        const levelChanged =
          level !== undefined && previous.levelId !== undefined && previous.levelId !== level
        const pendingLevelSplit = !roomChanged && !sessionChanged && roster.size > 1 &&
          (levelChanged || previous.pendingLevelSplit)
        if (!roomChanged && !sessionChanged && !levelChanged) {
          // Still refresh an identity that was previously unknown.
          if (pendingLevelSplit !== previous.pendingLevelSplit ||
            (previous.sessionId === undefined && observation.sessionId !== undefined) ||
            (previous.levelId === undefined && level !== undefined)) {
            history.set(playerId, {
              ...previous,
              sessionId: observation.sessionId ?? previous.sessionId,
              levelId: level ?? previous.levelId,
              pendingLevelSplit,
            })
          }
          continue
        }
        history.set(playerId, {
          roomId,
          sessionId: observation.sessionId ?? previous.sessionId,
          levelId: level ?? previous.levelId,
          roomJoinedAt: roomChanged || sessionChanged ? now : previous.roomJoinedAt,
          levelChangedAt: levelChanged ? now : previous.levelChangedAt,
          pendingLevelSplit,
        })
      }
      // A player no longer in any room's roster keeps history until the room is
      // forgotten; that keeps late frames from resetting its settle window.
      for (const [playerId, entry] of history) {
        if (entry.roomId !== roomId) continue
        if (!roster.has(playerId)) history.delete(playerId)
      }
    }

    const recordGap = (roomId: string, now: number, rejection: Rejection): Effect.Effect<void> =>
      Ref.update(ref, (value) => {
        const existing = value.gaps.get(roomId)
        mutableGaps(value).set(roomId, {
          since: existing?.since ?? now,
          dropped: (existing?.dropped ?? 0) + 1,
          last: rejection,
        })
        return value
      })

    /**
     * Resolve the players in a revision against the base roster.
     *
     * `previousRoster` is what the mirror already accepts (the delta base or
     * the replaced roster); `rooms` contributes identities for players the
     * room store knows even when the mirror has no record yet.
     */
    const resolvePlayers = (input: {
      readonly incoming: ReadonlyArray<PlayerObservation>
      readonly base: ReadonlyMap<string, PlayerObservation>
      /** Roster to compare generations against even when it is being replaced. */
      readonly previousRoster?: ReadonlyMap<string, PlayerObservation> | undefined
      readonly rooms: RoomStoreShape
      readonly seq: number
      readonly remove: ReadonlyArray<string>
    }): Effect.Effect<{ readonly next: Map<string, PlayerObservation> } | Rejection> =>
      Effect.gen(function* () {
        const next = new Map<string, PlayerObservation>(input.base)
        const seen = new Set<string>()
        for (const observation of input.incoming) {
          if (seen.has(observation.playerId)) {
            return { reason: 'duplicate_player', seq: input.seq, playerId: observation.playerId } as const
          }
          seen.add(observation.playerId)

          const candidates: Identity[] = []
          const mirrored = next.get(observation.playerId) ?? input.previousRoster?.get(observation.playerId)
          if (mirrored !== undefined) candidates.push(mirrored)
          const location = yield* input.rooms.location(observation.playerId)
          if (location !== undefined) {
            candidates.push({
              ...(location.sessionId === undefined ? {} : { sessionId: location.sessionId }),
              ...(location.lvSeq === undefined ? {} : { lvSeq: location.lvSeq }),
              ...(location.level === undefined ? {} : { level: location.level }),
            })
          }
          const known = next.get(observation.playerId) ?? matchingIdentities(candidates, observation)
          const sessionChanged =
            next.get(observation.playerId) !== undefined &&
            next.get(observation.playerId)?.sessionId !== undefined &&
            observation.sessionId !== undefined &&
            next.get(observation.playerId)?.sessionId !== observation.sessionId
          // A delta upsert that carries a new session is a reconnect, exactly
          // like a snapshot replacing the roster. Its generation starts over
          // (lvSeq 1), so the old session's generation must not reject it and
          // force a full resync on every reconnect.
          if (!sessionChanged) {
            const verdict = compareObservation(known, observation)
            if (!verdict.accepted) {
              return {
                reason: verdict.reason ?? 'session_mismatch',
                seq: input.seq,
                playerId: observation.playerId,
                detail: { known: known ?? null },
              } as const
            }
          }
          next.set(observation.playerId, observation)
        }
        for (const playerId of input.remove) next.delete(playerId)
        if (next.size > ROOM_CAPACITY) {
          return { reason: 'capacity_exceeded', seq: input.seq, detail: { size: next.size } } as const
        }
        return { next }
      })

    const applySnapshot: MirrorStoreShape['applySnapshot'] = (input) =>
      Effect.gen(function* () {
        const { snapshot, nodeId, connectedAt, rooms, now } = input
        const roomState = snapshot.state
        const room = yield* rooms.room(roomState.roomId)
        if (room === undefined) {
          return rejected({ reason: 'unknown_room', seq: snapshot.seq }, true)
        }
        if (room.nodeId !== nodeId) {
          return rejected({ reason: 'wrong_owner', seq: snapshot.seq }, false)
        }
        const current = yield* Ref.get(ref)
        const previous = current.rooms.get(roomState.roomId)
        if (
          previous !== undefined &&
          previous.connectedAt === connectedAt &&
          snapshot.seq <= previous.seq
        ) {
          return rejected({ reason: 'stale_sequence', seq: snapshot.seq }, false)
        }
        // A snapshot replaces the roster, so the only reference is what the
        // manager already knows independently of this mirror (the room store).
        const resolved = yield* resolvePlayers({
          incoming: roomState.players,
          base: new Map(),
          previousRoster: previous?.roster,
          rooms,
          seq: snapshot.seq,
          remove: [],
        })
        if (!('next' in resolved)) {
          yield* recordGap(roomState.roomId, now, resolved)
          return rejected(resolved, true)
        }
        const occupancy = checkOccupancy(roomState.occupancy, resolved.next.size, snapshot.seq)
        if (occupancy !== undefined) {
          yield* recordGap(roomState.roomId, now, occupancy)
          return rejected(occupancy, true)
        }
        const nextState: RoomMirrorState = {
          roomId: roomState.roomId,
          nodeId,
          connectedAt,
          seq: snapshot.seq,
          roster: resolved.next,
          occupancy: roomState.occupancy,
        }
        yield* Ref.update(ref, (value) => {
          // One room entry is replaced and its gap cleared. The map is only
          // read between synchronous effect steps, so the per-frame write stays
          // O(1) instead of cloning every room the manager knows.
          ;(value.rooms as Map<string, RoomMirrorState>).set(roomState.roomId, nextState)
          ;(value.gaps as Map<string, MirrorGap>).delete(roomState.roomId)
          recordHistory(value, roomState.roomId, nextState.roster, now)
          return value
        })
        return { accepted: true, state: nextState, snapshot: true } satisfies MirrorApplyOutcome
      })

    const applyDelta: MirrorStoreShape['applyDelta'] = (input) =>
      Effect.gen(function* () {
        const { delta, nodeId, connectedAt, rooms, now } = input
        const room = yield* rooms.room(delta.roomId)
        if (room === undefined) {
          return rejected({ reason: 'unknown_room', seq: delta.seq }, true)
        }
        if (room.nodeId !== nodeId) {
          return rejected({ reason: 'wrong_owner', seq: delta.seq }, false)
        }
        const current = yield* Ref.get(ref)
        const previous = current.rooms.get(delta.roomId)
        if (previous === undefined || previous.connectedAt !== connectedAt) {
          const rejection: Rejection = { reason: 'stale_epoch', seq: delta.seq }
          yield* recordGap(delta.roomId, now, rejection)
          return rejected(rejection, true)
        }
        if (delta.baseSeq !== previous.seq || delta.seq !== delta.baseSeq + 1) {
          const rejection: Rejection = {
            reason: 'sequence_gap',
            seq: delta.seq,
            detail: { baseSeq: delta.baseSeq, expected: previous.seq },
          }
          yield* recordGap(delta.roomId, now, rejection)
          return rejected(rejection, true)
        }
        const resolved = yield* resolvePlayers({
          incoming: delta.upsert,
          base: previous.roster,
          rooms,
          seq: delta.seq,
          remove: delta.remove,
        })
        if (!('next' in resolved)) {
          yield* recordGap(delta.roomId, now, resolved)
          return rejected(resolved, true)
        }
        const occupancy = checkOccupancy(delta.occupancy, resolved.next.size, delta.seq)
        if (occupancy !== undefined) {
          yield* recordGap(delta.roomId, now, occupancy)
          return rejected(occupancy, true)
        }
        const nextState: RoomMirrorState = {
          roomId: delta.roomId,
          nodeId,
          connectedAt,
          seq: delta.seq,
          roster: resolved.next,
          occupancy: delta.occupancy,
        }
        yield* Ref.update(ref, (value) => {
          ;(value.rooms as Map<string, RoomMirrorState>).set(delta.roomId, nextState)
          ;(value.gaps as Map<string, MirrorGap>).delete(delta.roomId)
          recordHistory(value, delta.roomId, nextState.roster, now)
          return value
        })
        return { accepted: true, state: nextState, snapshot: false } satisfies MirrorApplyOutcome
      })

    const forget: MirrorStoreShape['forget'] = (roomId) =>
      Effect.asVoid(
        Ref.update(ref, (value) => {
          mutableRooms(value).delete(roomId)
          mutableGaps(value).delete(roomId)
          for (const [playerId, entry] of value.history) {
            if (entry.roomId === roomId) mutableHistory(value).delete(playerId)
          }
          return value
        }),
      )

    const clearGap: MirrorStoreShape['clearGap'] = (roomId) =>
      Ref.modify(ref, (value: StoreState): readonly [boolean, StoreState] => {
        if (!value.gaps.has(roomId)) return [false, value]
        mutableGaps(value).delete(roomId)
        return [true, value]
      })

    return {
      state,
      gap,
      gapRooms,
      roster,
      timestamps,
      applySnapshot,
      applyDelta,
      forget,
      clearGap,
    } satisfies MirrorStoreShape
  })

export const telemetryStoreLayer = () => Layer.effect(TelemetryStore, makeTelemetryStore())
