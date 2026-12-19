import { Context, Effect, Layer, Ref } from 'effect'
import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
import { occupancyOf, type Occupancy, type OutstandingHold } from './occupancy.js'
import { compareObservation } from './generation.js'
import {
  DEPARTURE_GRACE_MS,
  isDeparted,
  isValidPlayerCount,
  type PlayerLocation,
  type RoomSnapshot,
} from './room.js'

/**
 * The manager's memory of the cluster.
 *
 * One `Ref` holds every room and every player location so that a single
 * accepted frame is applied atomically: readers never observe a room updated
 * but its players still old. A per-room player index lives beside the location
 * map, so `playersIn` and `levelsOf` walk only the occupants of that room; the
 * player count of a room never exceeds `ROOM_CAPACITY`.
 *
 * All reads are pure over an immutable snapshot of the state, which makes them
 * cheap to call from planning loops without holding a lock.
 */

export interface RoomStoreOptions {
  /** Rooms retained before the least recently updated is evicted. */
  readonly maxRooms: number
  /** A room is dropped after this long without an accepted fact. */
  readonly staleRoomMs: number
}

interface StoreState {
  rooms: ReadonlyMap<string, RoomSnapshot>
  locations: ReadonlyMap<string, PlayerLocation>
  /** roomId -> its occupants, kept in step with `locations`. */
  byRoom: ReadonlyMap<string, ReadonlySet<string>>
  /** Local revision counter; also gives each write a stable identity. */
  revision: number
}

const emptyState = (): StoreState => ({
  rooms: new Map(),
  locations: new Map(),
  byRoom: new Map(),
  revision: 0,
})

/**
 * Single-process mutable index behind the public copy-on-read view.
 *
 * Every write used to clone the whole room map and the whole location map.
 * Those maps are only touched from synchronous `Ref.modify` callbacks (never
 * across an await), so in-place maintenance is safe here and removes an
 * O(total rooms + total players) copy from the per-frame hot path. Readers
 * still receive immutable copies of the small results they ask for.
 */
const mutableRooms = (state: StoreState): Map<string, RoomSnapshot> =>
  state.rooms as Map<string, RoomSnapshot>
const mutableLocations = (state: StoreState): Map<string, PlayerLocation> =>
  state.locations as Map<string, PlayerLocation>
const mutableByRoom = (state: StoreState): Map<string, ReadonlySet<string>> =>
  state.byRoom as Map<string, ReadonlySet<string>>

export interface RoomWrite {
  readonly roomId: string
  readonly nodeId: string
  readonly advertisedHost: string
  readonly udpPort: number
  readonly isDomainHost: boolean
  readonly physicalPlayers: number
  readonly reservedSlots?: number | undefined
  readonly version: number
  readonly epoch?: number | undefined
  readonly draining?: boolean | undefined
  readonly region?: string | undefined
}

export interface PlayerWrite {
  readonly playerId: string
  readonly roomId: string
  readonly nodeId: string
  readonly sessionId?: string | undefined
  readonly lvSeq?: number | undefined
  readonly level?: number | undefined
  readonly isHost?: boolean | undefined
  /** Observation status reported by the node, when known. */
  readonly status?: 'ACTIVE' | 'MOVING' | undefined
}

export interface RoomStoreShape {
  /** Every known room, newest revision last. */
  readonly rooms: () => Effect.Effect<ReadonlyArray<RoomSnapshot>>
  readonly room: (roomId: string) => Effect.Effect<RoomSnapshot | undefined>
  readonly roomsOfNode: (nodeId: string) => Effect.Effect<ReadonlyArray<RoomSnapshot>>
  /** Every player the manager believes is inside a room. */
  readonly locations: () => Effect.Effect<ReadonlyArray<PlayerLocation>>
  readonly location: (playerId: string) => Effect.Effect<PlayerLocation | undefined>
  readonly playersIn: (roomId: string) => Effect.Effect<ReadonlyArray<PlayerLocation>>
  /** Levels present in a room, and how many occupants have no level yet. */
  readonly levelsOf: (roomId: string) => Effect.Effect<{
    levels: ReadonlySet<number>
    unknown: number
    tracked: number
  }>
  /**
   * Apply a room write. Returns the new snapshot, or `undefined` when the write
   * was rejected (non-monotonic version, invalid capacity).
   */
  readonly putRoom: (write: RoomWrite) => Effect.Effect<RoomSnapshot | undefined>
  /**
   * Touch a room's deadline without changing its facts.
   *
   * Transport liveness renews a TTL; a rejected business payload must not.
   */
  readonly touch: (roomId: string, nodeId: string) => Effect.Effect<boolean>
  readonly removeRoom: (roomId: string) => Effect.Effect<void>
  readonly removeNodeRooms: (nodeId: string) => Effect.Effect<ReadonlyArray<RoomSnapshot>>
  /** Track or refresh a player's location. Rejects an older generation. */
  readonly putPlayer: (write: PlayerWrite) => Effect.Effect<boolean>
  /** Mark a departure; the location stays visible for a short grace period. */
  readonly markLeaving: (playerId: string, roomId: string, sessionId?: string | undefined) => Effect.Effect<boolean>
  readonly removePlayer: (
    playerId: string,
    expectedRoomId: string,
    expectedSessionId?: string | undefined,
  ) => Effect.Effect<boolean>
  /** Occupancy including outstanding holds, using one shared formula. */
  readonly occupancy: (
    roomId: string,
    holds: ReadonlyArray<OutstandingHold>,
    now: number,
  ) => Effect.Effect<Occupancy | undefined>
  /** Drop expired rooms and players whose departure grace has passed. */
  readonly sweep: (now: number) => Effect.Effect<{ rooms: ReadonlyArray<string>; players: number }>
  /** Current revision, bumped on every accepted write. */
  readonly revision: () => Effect.Effect<number>
}

export class RoomStore extends Context.Service<RoomStore, RoomStoreShape>()('qwd/RoomStore') {}

const nextRevision = (state: StoreState): StoreState => {
  state.revision += 1
  return state
}

/** Keep the newest `maxRooms` entries, since the map preserves insertion order. */
const enforceCapacity = (rooms: Map<string, RoomSnapshot>, maxRooms: number): void => {
  if (rooms.size <= maxRooms) return
  const excess = rooms.size - maxRooms
  const oldestFirst = [...rooms.values()].sort((a, b) => a.updatedAt - b.updatedAt)
  for (const room of oldestFirst.slice(0, excess)) rooms.delete(room.roomId)
}

const withLocation = (state: StoreState, location: PlayerLocation): StoreState => {
  const locations = mutableLocations(state)
  const previous = locations.get(location.playerId)
  const byRoom = mutableByRoom(state)
  if (previous === undefined || previous.roomId !== location.roomId) {
    if (previous !== undefined) {
      const oldRoom = byRoom.get(previous.roomId)
      if (oldRoom !== undefined) {
        const next = new Set(oldRoom)
        next.delete(location.playerId)
        if (next.size === 0) byRoom.delete(previous.roomId)
        else byRoom.set(previous.roomId, next)
      }
    }
    const current = byRoom.get(location.roomId)
    const next = new Set(current ?? [])
    next.add(location.playerId)
    byRoom.set(location.roomId, next)
  }
  locations.set(location.playerId, location)
  return nextRevision(state)
}

const withoutLocation = (state: StoreState, playerId: string): StoreState => {
  const locations = mutableLocations(state)
  const previous = locations.get(playerId)
  if (previous === undefined) return state
  locations.delete(playerId)
  const byRoom = mutableByRoom(state)
  const roomPlayers = byRoom.get(previous.roomId)
  if (roomPlayers !== undefined) {
    const next = new Set(roomPlayers)
    next.delete(playerId)
    if (next.size === 0) byRoom.delete(previous.roomId)
    else byRoom.set(previous.roomId, next)
  }
  return nextRevision(state)
}

/** Replace a location in place without moving it between rooms. */
const replaceLocation = (state: StoreState, next: PlayerLocation): StoreState => {
  mutableLocations(state).set(next.playerId, next)
  return nextRevision(state)
}

export const makeRoomStore = (options: RoomStoreOptions) =>
  Effect.gen(function* () {
    const ref: Ref.Ref<StoreState> = yield* Ref.make<StoreState>(emptyState())

    const rooms: RoomStoreShape['rooms'] = () =>
      Effect.map(Ref.get(ref), (state) => [...state.rooms.values()])

    const room: RoomStoreShape['room'] = (roomId) =>
      Effect.map(Ref.get(ref), (state) => state.rooms.get(roomId))

    const roomsOfNode: RoomStoreShape['roomsOfNode'] = (nodeId) =>
      Effect.map(Ref.get(ref), (state) =>
        [...state.rooms.values()].filter((value) => value.nodeId === nodeId),
      )

    const locations: RoomStoreShape['locations'] = () =>
      Effect.map(Ref.get(ref), (state) => [...state.locations.values()])

    /**
     * A player's location.
     *
     * A player who has visibly left is reported as absent even though the
     * record is retained for a short grace window: callers asking "where is
     * this player" mean "who is in the room", not "who was". The retained
     * record exists only to recognise late frames, and is visible through
     * `playersIn`'s departure handling and the sweep.
     */
    const location: RoomStoreShape['location'] = (playerId) =>
      Effect.map(Ref.get(ref), (state) => {
        const found = state.locations.get(playerId)
        if (found === undefined) return undefined
        return found.leavingAt !== undefined || isDeparted(found, Date.now()) ? undefined : found
      })

    const playersIn: RoomStoreShape['playersIn'] = (roomId) =>
      Effect.map(Ref.get(ref), (state) => {
        const now = Date.now()
        const ids = state.byRoom.get(roomId)
        if (ids === undefined) return []
        const found: PlayerLocation[] = []
        for (const playerId of ids) {
          const value = state.locations.get(playerId)
          if (value !== undefined && !isDeparted(value, now)) found.push(value)
        }
        return found
      })

    const levelsOf: RoomStoreShape['levelsOf'] = (roomId) =>
      Effect.map(Ref.get(ref), (state) => {
        const now = Date.now()
        const levels = new Set<number>()
        let unknown = 0
        let tracked = 0
        const ids = state.byRoom.get(roomId)
        if (ids === undefined) return { levels, unknown, tracked }
        for (const playerId of ids) {
          const value = state.locations.get(playerId)
          if (value === undefined || isDeparted(value, now)) continue
          tracked += 1
          if (value.level === undefined) unknown += 1
          else levels.add(value.level)
        }
        return { levels, unknown, tracked }
      })

    const putRoom: RoomStoreShape['putRoom'] = (write) =>
      Ref.modify(ref, (state: StoreState): readonly [RoomSnapshot | undefined, StoreState] => {
        if (!isValidPlayerCount(write.physicalPlayers)) return [undefined, state]
        if (write.reservedSlots !== undefined &&
          (!Number.isSafeInteger(write.reservedSlots) || write.reservedSlots < 0 || write.reservedSlots > ROOM_CAPACITY)) {
          return [undefined, state]
        }
        if (!Number.isSafeInteger(write.version) || write.version < 0) return [undefined, state]
        const previous = state.rooms.get(write.roomId)
        if (previous !== undefined) {
          // A stale revision from the same node and connection is a late frame.
          const sameEpoch = previous.epoch === (write.epoch ?? previous.epoch)
          if (previous.nodeId === write.nodeId && sameEpoch && write.version < previous.version) {
            return [undefined, state]
          }
        }
        const next: RoomSnapshot = {
          roomId: write.roomId,
          nodeId: write.nodeId,
          advertisedHost: write.advertisedHost,
          udpPort: write.udpPort,
          isDomainHost: write.isDomainHost,
          physicalPlayers: Math.min(ROOM_CAPACITY, write.physicalPlayers),
          reservedSlots: Math.min(ROOM_CAPACITY, write.reservedSlots ?? previous?.reservedSlots ?? 0),
          version: write.version,
          epoch: write.epoch ?? previous?.epoch ?? 0,
          revision: state.revision + 1,
          updatedAt: Date.now(),
          draining: write.draining ?? previous?.draining ?? false,
          ...(write.region !== undefined
            ? { region: write.region }
            : previous?.region !== undefined
              ? { region: previous.region }
              : {}),
        }
        // A room is reinserted at the end so the map order stays the LRU order.
        const roomsMap = mutableRooms(state)
        roomsMap.delete(write.roomId)
        roomsMap.set(write.roomId, next)
        enforceCapacity(roomsMap, options.maxRooms)
        return [next, nextRevision(state)]
      })

    const touch: RoomStoreShape['touch'] = (roomId, nodeId) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.rooms.get(roomId)
        if (previous === undefined || previous.nodeId !== nodeId) return [false, state]
        const roomsMap = mutableRooms(state)
        roomsMap.delete(roomId)
        roomsMap.set(roomId, { ...previous, updatedAt: Date.now() })
        return [true, nextRevision(state)]
      })

    const pruneRoom = (state: StoreState, roomId: string): StoreState => {
      if (!state.rooms.has(roomId)) return state
      mutableRooms(state).delete(roomId)
      const ids = state.byRoom.get(roomId)
      if (ids === undefined || ids.size === 0) return nextRevision(state)
      for (const playerId of ids) mutableLocations(state).delete(playerId)
      mutableByRoom(state).delete(roomId)
      return nextRevision(state)
    }

    const removeRoom: RoomStoreShape['removeRoom'] = (roomId) =>
      Effect.asVoid(Ref.update(ref, (state) => pruneRoom(state, roomId)))

    const removeNodeRooms: RoomStoreShape['removeNodeRooms'] = (nodeId) =>
      Ref.modify(ref, (state: StoreState): readonly [ReadonlyArray<RoomSnapshot>, StoreState] => {
        const owned = [...state.rooms.values()].filter((value) => value.nodeId === nodeId)
        let next = state
        for (const ownedRoom of owned) next = pruneRoom(next, ownedRoom.roomId)
        return [owned, next]
      })

    const putPlayer: RoomStoreShape['putPlayer'] = (write) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.locations.get(write.playerId)
        if (previous !== undefined) {
          const sameRoom = previous.roomId === write.roomId
          if (sameRoom) {
            const sameSession =
              previous.sessionId === undefined ||
              write.sessionId === undefined ||
              previous.sessionId === write.sessionId
            if (sameSession) {
              const verdict = compareObservation(previous, write)
              if (!verdict.accepted) return [false, state]
            }
            // A different session in the same room is a reconnect: its new
            // generation starts at lvSeq 1 and must not be rejected as stale.
          } else if (write.status === 'MOVING' && previous.leavingAt === undefined) {
            // The old room keeps reporting a MOVING player after the target
            // already recorded the arrival. Never drag the player back to the
            // room they are leaving just because that room's telemetry lags.
            return [false, state]
          }
        }
        const sameRoom = previous?.roomId === write.roomId
        const next: PlayerLocation = {
          playerId: write.playerId,
          roomId: write.roomId,
          nodeId: write.nodeId,
          updatedAt: Date.now(),
          ...(write.sessionId !== undefined
            ? { sessionId: write.sessionId }
            : previous?.sessionId !== undefined && sameRoom
              ? { sessionId: previous.sessionId }
              : {}),
          ...(write.lvSeq !== undefined
            ? { lvSeq: write.lvSeq }
            : previous?.lvSeq !== undefined && sameRoom
              ? { lvSeq: previous.lvSeq }
              : {}),
          ...(write.level !== undefined
            ? { level: write.level }
            : previous?.level !== undefined && sameRoom
              ? { level: previous.level }
              : {}),
          ...(write.isHost !== undefined
            ? { isHost: write.isHost }
            : previous?.isHost !== undefined && sameRoom
              ? { isHost: previous.isHost }
              : {}),
        }
        if (
          previous !== undefined &&
          sameRoom &&
          previous.nodeId === next.nodeId &&
          previous.sessionId === next.sessionId &&
          previous.lvSeq === next.lvSeq &&
          previous.level === next.level &&
          previous.isHost === next.isHost &&
          previous.leavingAt === undefined
        ) {
          // Identical observation: refresh the timestamp without re-indexing.
          return [true, replaceLocation(state, next)]
        }
        return [true, withLocation(state, next)]
      })

    const markLeaving: RoomStoreShape['markLeaving'] = (playerId, roomId, sessionId) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.locations.get(playerId)
        if (previous === undefined || previous.roomId !== roomId) return [false, state]
        if (previous.leavingAt !== undefined) return [true, state]
        // A leave carrying a different session belongs to an older connection.
        if (sessionId !== undefined && previous.sessionId !== undefined && previous.sessionId !== sessionId) {
          return [false, state]
        }
        return [true, replaceLocation(state, { ...previous, leavingAt: Date.now() })]
      })

    const removePlayer: RoomStoreShape['removePlayer'] = (playerId, expectedRoomId, expectedSessionId) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.locations.get(playerId)
        if (previous === undefined || previous.roomId !== expectedRoomId) return [false, state]
        if (
          expectedSessionId !== undefined &&
          previous.sessionId !== undefined &&
          previous.sessionId !== expectedSessionId
        ) {
          return [false, state]
        }
        return [true, withoutLocation(state, playerId)]
      })

    const occupancy: RoomStoreShape['occupancy'] = (roomId, holds, now) =>
      Effect.gen(function* () {
        const state = yield* Ref.get(ref)
        const snapshot = state.rooms.get(roomId)
        if (snapshot === undefined) return undefined
        const base = occupancyOf({ physicalPlayers: snapshot.physicalPlayers, reservedSlots: snapshot.reservedSlots, holds, now })
        const levels = new Set<number>(base.levels)
        let unknown = base.unknownLevels
        const ids = state.byRoom.get(roomId)
        if (ids !== undefined) {
          for (const playerId of ids) {
            const value = state.locations.get(playerId)
            if (value === undefined || isDeparted(value, now)) continue
            if (value.level === undefined) unknown += 1
            else levels.add(value.level)
          }
        }
        return { ...base, levels, unknownLevels: unknown }
      })

    const sweep: RoomStoreShape['sweep'] = (now) =>
      Ref.modify(ref, (state: StoreState): readonly [{ rooms: ReadonlyArray<string>; players: number }, StoreState] => {
        const droppedRooms: string[] = []
        let next = state
        for (const value of state.rooms.values()) {
          if (now - value.updatedAt <= options.staleRoomMs) continue
          droppedRooms.push(value.roomId)
          next = pruneRoom(next, value.roomId)
        }
        let droppedPlayers = 0
        for (const [playerId, value] of next.locations) {
          if (now - value.updatedAt <= DEPARTURE_GRACE_MS * 12 && !isDeparted(value, now)) continue
          if (next.rooms.has(value.roomId) && !isDeparted(value, now)) continue
          next = withoutLocation(next, playerId)
          droppedPlayers += 1
        }
        return [{ rooms: droppedRooms, players: droppedPlayers }, next]
      })

    const revision: RoomStoreShape['revision'] = () => Effect.map(Ref.get(ref), (state) => state.revision)

    return {
      rooms,
      room,
      roomsOfNode,
      locations,
      location,
      playersIn,
      levelsOf,
      putRoom,
      touch,
      removeRoom,
      removeNodeRooms,
      putPlayer,
      markLeaving,
      removePlayer,
      occupancy,
      sweep,
      revision,
    } satisfies RoomStoreShape
  })

export const roomStoreLayer = (options: RoomStoreOptions) => Layer.effect(RoomStore, makeRoomStore(options))
