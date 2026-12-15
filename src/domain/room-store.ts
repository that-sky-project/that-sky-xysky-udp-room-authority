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
 * accepted event is applied atomically: readers never observe a room updated
 * but its players still old. The previous implementation kept a room map, a
 * per-node index and a player map as separate mutable structures and had to
 * remember to update them together in five different places.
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
  readonly rooms: ReadonlyMap<string, RoomSnapshot>
  readonly locations: ReadonlyMap<string, PlayerLocation>
  /** Local revision counter; also gives each write a stable identity. */
  readonly revision: number
}

const EMPTY: StoreState = { rooms: new Map(), locations: new Map(), revision: 0 }

export interface RoomWrite {
  readonly roomId: string
  readonly nodeId: string
  readonly advertisedHost: string
  readonly udpPort: number
  readonly isDomainHost: boolean
  readonly physicalPlayers: number
  readonly version: number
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
   * was rejected (non-monotonic version, invalid capacity, unknown node owner).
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

const nextRevision = (state: StoreState): StoreState => ({ ...state, revision: state.revision + 1 })

/** Keep the newest `maxRooms` entries, since the map preserves insertion order. */
const enforceCapacity = (rooms: Map<string, RoomSnapshot>, maxRooms: number): void => {
  if (rooms.size <= maxRooms) return
  const excess = rooms.size - maxRooms
  const oldestFirst = [...rooms.values()].sort((a, b) => a.updatedAt - b.updatedAt)
  for (const room of oldestFirst.slice(0, excess)) rooms.delete(room.roomId)
}

export const makeRoomStore = (options: RoomStoreOptions) =>
  Effect.gen(function* () {
    const ref: Ref.Ref<StoreState> = yield* Ref.make<StoreState>(EMPTY)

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
        return [...state.locations.values()].filter(
          (value) => value.roomId === roomId && !isDeparted(value, now),
        )
      })

    const levelsOf: RoomStoreShape['levelsOf'] = (roomId) =>
      Effect.map(Ref.get(ref), (state) => {
        const now = Date.now()
        const levels = new Set<number>()
        let unknown = 0
        let tracked = 0
        for (const value of state.locations.values()) {
          if (value.roomId !== roomId || isDeparted(value, now)) continue
          tracked += 1
          if (value.level === undefined) unknown += 1
          else levels.add(value.level)
        }
        return { levels, unknown, tracked }
      })

    const putRoom: RoomStoreShape['putRoom'] = (write) =>
      Ref.modify(ref, (state: StoreState): readonly [RoomSnapshot | undefined, StoreState] => {
        if (!isValidPlayerCount(write.physicalPlayers)) return [undefined, state]
        if (!Number.isSafeInteger(write.version) || write.version < 0) return [undefined, state]
        const previous = state.rooms.get(write.roomId)
        if (previous !== undefined) {
          // A stale version from the same node is a late frame, not new truth.
          if (previous.nodeId === write.nodeId && write.version < previous.version) {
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
          version: write.version,
          revision: state.revision + 1,
          updatedAt: Date.now(),
          draining: write.draining ?? previous?.draining ?? false,
          ...(write.region !== undefined
            ? { region: write.region }
            : previous?.region !== undefined
              ? { region: previous.region }
              : {}),
        }
        const roomsMap = new Map(state.rooms)
        roomsMap.delete(write.roomId)
        roomsMap.set(write.roomId, next)
        enforceCapacity(roomsMap, options.maxRooms)
        return [next, nextRevision({ ...state, rooms: roomsMap })]
      })

    const touch: RoomStoreShape['touch'] = (roomId, nodeId) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.rooms.get(roomId)
        if (previous === undefined || previous.nodeId !== nodeId) return [false, state]
        const roomsMap = new Map(state.rooms)
        roomsMap.delete(roomId)
        roomsMap.set(roomId, { ...previous, updatedAt: Date.now() })
        return [true, nextRevision({ ...state, rooms: roomsMap })]
      })

    const pruneRoom = (state: StoreState, roomId: string): StoreState => {
      if (!state.rooms.has(roomId)) return state
      const roomsMap = new Map(state.rooms)
      roomsMap.delete(roomId)
      const locationsMap = new Map(state.locations)
      for (const [playerId, value] of locationsMap) {
        if (value.roomId === roomId) locationsMap.delete(playerId)
      }
      return nextRevision({ rooms: roomsMap, locations: locationsMap, revision: state.revision })
    }

    const removeRoom: RoomStoreShape['removeRoom'] = (roomId) =>
      Effect.asVoid(Ref.update(ref, (state) => pruneRoom(state, roomId)))

    const removeNodeRooms: RoomStoreShape['removeNodeRooms'] = (nodeId) =>
      Ref.modify(ref, (state: StoreState): readonly [ReadonlyArray<RoomSnapshot>, StoreState] => {
        const owned = [...state.rooms.values()].filter((value) => value.nodeId === nodeId)
        let next = state
        for (const owned_room of owned) next = pruneRoom(next, owned_room.roomId)
        return [owned, next]
      })

    const putPlayer: RoomStoreShape['putPlayer'] = (write) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.locations.get(write.playerId)
        const verdict = compareObservation(previous, write)
        if (!verdict.accepted) return [false, state]
        const next: PlayerLocation = {
          playerId: write.playerId,
          roomId: write.roomId,
          nodeId: write.nodeId,
          updatedAt: Date.now(),
          ...(write.sessionId !== undefined
            ? { sessionId: write.sessionId }
            : previous?.sessionId !== undefined && previous.roomId === write.roomId
              ? { sessionId: previous.sessionId }
              : {}),
          ...(write.lvSeq !== undefined
            ? { lvSeq: write.lvSeq }
            : previous?.lvSeq !== undefined && previous.roomId === write.roomId
              ? { lvSeq: previous.lvSeq }
              : {}),
          ...(write.level !== undefined
            ? { level: write.level }
            : previous?.level !== undefined && previous.roomId === write.roomId
              ? { level: previous.level }
              : {}),
        }
        const locationsMap = new Map(state.locations)
        locationsMap.set(write.playerId, next)
        return [true, nextRevision({ ...state, locations: locationsMap })]
      })

    const markLeaving: RoomStoreShape['markLeaving'] = (playerId, roomId, sessionId) =>
      Ref.modify(ref, (state: StoreState): readonly [boolean, StoreState] => {
        const previous = state.locations.get(playerId)
        if (previous === undefined || previous.roomId !== roomId) return [false, state]
        // A leave carrying a different session belongs to an older connection.
        if (sessionId !== undefined && previous.sessionId !== undefined && previous.sessionId !== sessionId) {
          return [false, state]
        }
        const locationsMap = new Map(state.locations)
        locationsMap.set(playerId, { ...previous, leavingAt: Date.now() })
        return [true, nextRevision({ ...state, locations: locationsMap })]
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
        const locationsMap = new Map(state.locations)
        locationsMap.delete(playerId)
        return [true, nextRevision({ ...state, locations: locationsMap })]
      })

    const occupancy: RoomStoreShape['occupancy'] = (roomId, holds, now) =>
      Effect.gen(function* () {
        const state = yield* Ref.get(ref)
        const snapshot = state.rooms.get(roomId)
        if (snapshot === undefined) return undefined
        const base = occupancyOf({ physicalPlayers: snapshot.physicalPlayers, holds, now })
        const levels = new Set<number>(base.levels)
        let unknown = base.unknownLevels
        for (const value of state.locations.values()) {
          if (value.roomId !== roomId || isDeparted(value, now)) continue
          if (value.level === undefined) unknown += 1
          else levels.add(value.level)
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
        const locationsMap = new Map(next.locations)
        let droppedPlayers = 0
        for (const [playerId, value] of locationsMap) {
          if (now - value.updatedAt <= DEPARTURE_GRACE_MS * 12 && !isDeparted(value, now)) continue
          if (next.rooms.has(value.roomId) && !isDeparted(value, now)) continue
          locationsMap.delete(playerId)
          droppedPlayers += 1
        }
        if (droppedPlayers > 0) next = nextRevision({ ...next, locations: locationsMap })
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
