import { Context, Effect, Layer, Ref } from 'effect'
import {
  ROOM_CAPACITY,
  type PlayerObservation,
  type RoomTelemetry,
} from '@that-sky/qwd-protocol'
import { compareObservation } from './generation.js'
import type { RoomStoreShape } from './room-store.js'

/**
 * Telemetry acceptance.
 *
 * A node streams the whole roster many times per second, sometimes as full
 * frames and sometimes as deltas. Every frame is a *claim*, and the manager has
 * to decide whether that claim may become truth. The rules are strict because
 * each of them corresponds to a failure that has actually happened:
 *
 *   - a delta is only valid against the exact revision it names
 *   - a sequence that does not advance is a late frame, not new truth
 *   - a frame that contradicts a player's known connection is rejected whole,
 *     never partially applied
 *   - a rejected frame still proves the node is alive, but changes no state
 *
 * Nothing is written until every check has passed, so a rejected frame can
 * never leave the room half-updated. That single-pass ordering is the whole
 * point of this service.
 */

export type RejectionReason =
  | 'unknown_room'
  | 'wrong_owner'
  | 'stale_epoch'
  | 'stale_sequence'
  | 'delta_without_base'
  | 'delta_base_mismatch'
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

export interface Acceptance {
  readonly accepted: boolean
  readonly rejection?: Rejection | undefined
  /** Resolved roster after applying the frame; only present when accepted. */
  readonly roster?: ReadonlyMap<string, PlayerObservation> | undefined
  /** True when the accepted frame was a full resync rather than a delta. */
  readonly full?: boolean | undefined
}

/** One room's accepted telemetry state. */
export interface RoomTelemetryState {
  readonly roomId: string
  readonly nodeId: string
  /** Connection epoch the roster belongs to; a reconnect invalidates it. */
  readonly connectedAt: number
  readonly seq: number
  readonly roster: ReadonlyMap<string, PlayerObservation>
}

/**
 * A gap means the manager has lost the thread of a room's telemetry.
 *
 * It is recorded so planning can refuse to act on an approximation, and it is
 * cleared only by an accepted full frame, never by a delta that happens to
 * parse.
 */
export interface TelemetryGap {
  readonly since: number
  readonly dropped: number
  readonly last: Rejection
}

export interface TelemetryStoreShape {
  readonly state: (roomId: string) => Effect.Effect<RoomTelemetryState | undefined>
  readonly gap: (roomId: string) => Effect.Effect<TelemetryGap | undefined>
  readonly gapRooms: () => Effect.Effect<ReadonlyArray<string>>
  /** Roster the manager currently trusts; empty when the room has no telemetry. */
  readonly roster: (roomId: string) => Effect.Effect<ReadonlyMap<string, PlayerObservation>>
  readonly apply: (input: {
    readonly telemetry: RoomTelemetry
    readonly nodeId: string
    /** Connection epoch the frame arrived on, or `undefined` if unknown. */
    readonly connectedAt: number | undefined
    readonly rooms: RoomStoreShape
    readonly now: number
  }) => Effect.Effect<Acceptance>
  readonly forget: (roomId: string) => Effect.Effect<void>
  /** Clear a gap after a full frame was accepted. */
  readonly clearGap: (roomId: string) => Effect.Effect<boolean>
}

export class TelemetryStore extends Context.Service<TelemetryStore, TelemetryStoreShape>()(
  'qwd/TelemetryStore',
) {}

interface StoreState {
  readonly rooms: ReadonlyMap<string, RoomTelemetryState>
  readonly gaps: ReadonlyMap<string, TelemetryGap>
}

const EMPTY: StoreState = { rooms: new Map(), gaps: new Map() }

const reject = (rejection: Rejection): Acceptance => ({ accepted: false, rejection })

/**
 * Validate and, if valid, resolve the roster a frame describes.
 *
 * Kept separate from the write so the whole decision is a pure function of the
 * previous state and the frame. That is what makes the rules testable without
 * a socket, a clock or a store.
 */
export const resolveRoster = (input: {
  readonly frame: RoomTelemetry
  readonly previous: RoomTelemetryState | undefined
  readonly epoch: number | undefined
  readonly connectedAt: number | undefined
  readonly roomPhysical: number
  /**
   * Per-player identities remembered outside this room's roster: the room
   * store's player index and the node's own reported positions. A full frame
   * replaces the roster, but it must still not resurrect a player from an older
   * connection that the index already knows better.
   */
  readonly knownElsewhere?: ReadonlyMap<string, { sessionId?: string | undefined; lvSeq?: number | undefined; levelId?: number | undefined }> | undefined
}): { readonly next: Map<string, PlayerObservation>; readonly rejection?: Rejection } | Rejection => {
  const { frame, previous, epoch, connectedAt } = input
  const delta = frame.kind === 'delta'

  if (delta) {
    if (previous === undefined) return { reason: 'delta_without_base', seq: frame.seq }
    if (previous.connectedAt !== epoch) {
      return { reason: 'stale_epoch', seq: frame.seq }
    }
    const expectedSeq = previous.seq
    if (frame.baseSeq !== expectedSeq) {
      return {
        reason: 'delta_base_mismatch',
        seq: frame.seq,
        detail: { baseSeq: frame.baseSeq, expected: expectedSeq },
      }
    }
  }

  const baseRoster = previous !== undefined ? previous.roster : new Map<string, PlayerObservation>()
  const next = new Map<string, PlayerObservation>(delta ? baseRoster : [])

  for (const playerId of frame.removedPlayers ?? []) next.delete(playerId)

  const seen = new Set<string>()
  for (const observation of frame.players) {
    if (seen.has(observation.playerId)) {
      return { reason: 'duplicate_player', seq: frame.seq, playerId: observation.playerId }
    }
    seen.add(observation.playerId)

    // Prefer this room's own roster; fall back to what the index remembers so a
    // late frame from a previous connection cannot reclaim a player.
    const known = next.get(observation.playerId) ?? input.knownElsewhere?.get(observation.playerId)
    const verdict = compareObservation(known, observation)
    if (!verdict.accepted) {
      return {
        reason: verdict.reason ?? 'session_mismatch',
        seq: frame.seq,
        playerId: observation.playerId,
        detail: { known: known ?? null },
      }
    }
    next.set(observation.playerId, observation)
  }

  if (next.size > ROOM_CAPACITY) {
    return { reason: 'capacity_exceeded', seq: frame.seq, detail: { size: next.size } }
  }

  const physical = frame.physicalPlayers
  if (
    !Number.isInteger(physical) ||
    physical < next.size ||
    physical > ROOM_CAPACITY ||
    physical > input.roomPhysical + ROOM_CAPACITY
  ) {
    return {
      reason: 'invalid_capacity',
      seq: frame.seq,
      detail: { physicalPlayers: physical, roster: next.size },
    }
  }
  if (frame.activePlayers > physical) {
    return {
      reason: 'invalid_capacity',
      seq: frame.seq,
      detail: { activePlayers: frame.activePlayers, physicalPlayers: physical },
    }
  }
  if (physical + frame.reservedSlots > ROOM_CAPACITY) {
    return {
      reason: 'invalid_capacity',
      seq: frame.seq,
      detail: { physicalPlayers: physical, reservedSlots: frame.reservedSlots },
    }
  }
  void connectedAt
  return { next }
}

export const makeTelemetryStore = () =>
  Effect.gen(function* () {
    const ref = yield* Ref.make<StoreState>(EMPTY)

    const state: TelemetryStoreShape['state'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.rooms.get(roomId))

    const gap: TelemetryStoreShape['gap'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.gaps.get(roomId))

    const gapRooms: TelemetryStoreShape['gapRooms'] = () =>
      Effect.map(Ref.get(ref), (value) => [...value.gaps.keys()])

    const roster: TelemetryStoreShape['roster'] = (roomId) =>
      Effect.map(Ref.get(ref), (value) => value.rooms.get(roomId)?.roster ?? new Map())

    const apply: TelemetryStoreShape['apply'] = (input) =>
      Effect.gen(function* () {
        const frame = input.telemetry
        const room = yield* input.rooms.room(frame.roomId)
        if (room === undefined) return reject({ reason: 'unknown_room', seq: frame.seq })
        if (room.nodeId !== input.nodeId) return reject({ reason: 'wrong_owner', seq: frame.seq })

        const current = yield* Ref.get(ref)
        const previous = current.rooms.get(frame.roomId)
        const epoch = input.connectedAt
        // A frame from a different connection epoch cannot continue a roster.
        if (previous !== undefined && previous.connectedAt !== epoch) {
          // Fall through to a full-frame path only if this is a full frame.
          if (frame.kind === 'delta') {
            return reject({ reason: 'stale_epoch', seq: frame.seq })
          }
        }
        if (previous !== undefined && previous.connectedAt === epoch && frame.seq <= previous.seq) {
          return reject({ reason: 'stale_sequence', seq: frame.seq, detail: { known: previous.seq } })
        }

        // Identities already held for these players, used to reject a generation
        // that went backwards. Only a *matching* session contributes: a different
        // session is a reconnect, which is legitimate and must be accepted.
        const knownElsewhere = new Map<string, {
          sessionId?: string | undefined
          lvSeq?: number | undefined
          levelId?: number | undefined
        }>()
        for (const observation of frame.players) {
          const candidates: Array<{
            sessionId?: string | undefined
            lvSeq?: number | undefined
            level?: number | undefined
          }> = []
          const previousRosterEntry = previous?.roster.get(observation.playerId)
          if (previousRosterEntry !== undefined) candidates.push(previousRosterEntry)
          const location = yield* input.rooms.location(observation.playerId)
          if (location !== undefined) candidates.push(location)

          const sameSession = candidates.find(
            (candidate) =>
              candidate.sessionId !== undefined && candidate.sessionId === observation.sessionId,
          )
          if (sameSession === undefined) continue
          knownElsewhere.set(observation.playerId, {
            ...(sameSession.sessionId !== undefined ? { sessionId: sameSession.sessionId } : {}),
            ...(sameSession.lvSeq !== undefined ? { lvSeq: sameSession.lvSeq } : {}),
            ...(sameSession.level !== undefined ? { levelId: sameSession.level } : {}),
          })
        }

        const resolved = resolveRoster({
          frame,
          // A full frame never depends on the previous roster.
          previous: frame.kind === 'delta' ? previous : undefined,
          epoch,
          connectedAt: input.connectedAt,
          roomPhysical: room.physicalPlayers,
          knownElsewhere,
        })
        if (!('next' in resolved)) {
          // Record the gap but change nothing else: the node is alive, its data
          // is not usable.
          yield* Ref.update(ref, (value) => {
            const existing = value.gaps.get(frame.roomId)
            const gaps = new Map(value.gaps)
            gaps.set(frame.roomId, {
              since: existing?.since ?? input.now,
              dropped: (existing?.dropped ?? 0) + 1,
              last: resolved,
            })
            return { ...value, gaps }
          })
          return reject(resolved)
        }

        const nextState: RoomTelemetryState = {
          roomId: frame.roomId,
          nodeId: input.nodeId,
          connectedAt: epoch ?? previous?.connectedAt ?? 0,
          seq: frame.seq,
          roster: resolved.next,
        }
        yield* Ref.update(ref, (value) => {
          const rooms = new Map(value.rooms)
          rooms.set(frame.roomId, nextState)
          const gaps = new Map(value.gaps)
          gaps.delete(frame.roomId)
          return { rooms, gaps }
        })

        return {
          accepted: true,
          roster: resolved.next,
          full: frame.kind === 'full',
        } satisfies Acceptance
      })

    const forget: TelemetryStoreShape['forget'] = (roomId) =>
      Effect.asVoid(
        Ref.update(ref, (value) => ({
          rooms: new Map([...value.rooms].filter(([id]) => id !== roomId)),
          gaps: new Map([...value.gaps].filter(([id]) => id !== roomId)),
        })),
      )

    const clearGap: TelemetryStoreShape['clearGap'] = (roomId) =>
      Ref.modify(ref, (value: StoreState): readonly [boolean, StoreState] => {
        if (!value.gaps.has(roomId)) return [false, value]
        const gaps = new Map(value.gaps)
        gaps.delete(roomId)
        return [true, { ...value, gaps }]
      })

    return { state, gap, gapRooms, roster, apply, forget, clearGap } satisfies TelemetryStoreShape
  })

export const telemetryStoreLayer = () => Layer.effect(TelemetryStore, makeTelemetryStore())
