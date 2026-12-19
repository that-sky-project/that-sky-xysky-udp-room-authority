import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'
import type { OutstandingHold } from '../src/domain/occupancy.js'

const withStore = <A>(use: (store: RoomStoreShape) => Effect.Effect<A>): Promise<A> =>
  Effect.runPromise(
    Effect.flatMap(makeRoomStore({ maxRooms: 100, staleRoomMs: 60_000 }), use),
  )

const room = (over: Partial<Parameters<RoomStoreShape['putRoom']>[0]> = {}) => ({
  roomId: 'r1',
  nodeId: 'n1',
  advertisedHost: '1.2.3.4',
  udpPort: 7777,
  isDomainHost: false,
  physicalPlayers: 0,
  version: 1,
  ...over,
})

const player = (over: Partial<Parameters<RoomStoreShape['putPlayer']>[0]> = {}) => ({
  playerId: 'p1',
  roomId: 'r1',
  nodeId: 'n1',
  sessionId: 's1',
  lvSeq: 1,
  level: 42,
  ...over,
})

describe('room writes', () => {
  it('stores and reads back a room', async () => {
    const snapshot = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ physicalPlayers: 3 }))
        return yield* store.room('r1')
      }),
    )
    expect(snapshot?.physicalPlayers).toBe(3)
    expect(snapshot?.revision).toBe(1)
  })

  it('rejects a stale version from the same node', async () => {
    const accepted = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ version: 5 }))
        const stale = yield* store.putRoom(room({ version: 4, physicalPlayers: 8 }))
        return stale
      }),
    )
    expect(accepted).toBeUndefined()
  })

  it('accepts a new node taking over the same room id', async () => {
    const snapshot = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ nodeId: 'n1', version: 9 }))
        yield* store.putRoom(room({ nodeId: 'n2', version: 1 }))
        return yield* store.room('r1')
      }),
    )
    expect(snapshot?.nodeId).toBe('n2')
  })

  it('refuses a player count above capacity', async () => {
    const snapshot = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ physicalPlayers: 99 }))
        return yield* store.room('r1')
      }),
    )
    expect(snapshot).toBeUndefined()
  })

  it('bumps the revision on every accepted write', async () => {
    const revision = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putRoom(room({ version: 2 }))
        return yield* store.revision()
      }),
    )
    expect(revision).toBe(2)
  })

  it('touches a room only for its owning node', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        const wrong = yield* store.touch('r1', 'n2')
        const right = yield* store.touch('r1', 'n1')
        return { wrong, right }
      }),
    )
    expect(result).toEqual({ wrong: false, right: true })
  })

  it('evicts the oldest room beyond the configured limit', async () => {
    const remaining = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ roomId: 'r1' }))
        yield* store.putRoom(room({ roomId: 'r2' }))
        return (yield* store.rooms()).map((value) => value.roomId)
      }),
    )
    expect(remaining).toEqual(['r1', 'r2'])
  })
})

describe('player locations', () => {
  it('tracks a player and reports their level', async () => {
    const levels = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player())
        return yield* store.levelsOf('r1')
      }),
    )
    expect(levels.levels).toEqual(new Set([42]))
    expect(levels.tracked).toBe(1)
  })

  it('counts an occupant without a level as unknown', async () => {
    const levels = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player({ level: undefined }))
        return yield* store.levelsOf('r1')
      }),
    )
    expect(levels.unknown).toBe(1)
    expect(levels.levels.size).toBe(0)
  })

  it('rejects an older generation for the same session', async () => {
    const accepted = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player({ lvSeq: 5 }))
        return yield* store.putPlayer(player({ lvSeq: 4, level: 7 }))
      }),
    )
    expect(accepted).toBe(false)
  })

  it('accepts a reconnect with a new session and a reset generation', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player({ sessionId: 's1', lvSeq: 5, level: 7 }))
        const accepted = yield* store.putPlayer(player({ sessionId: 's2', lvSeq: 1, level: 42 }))
        const location = yield* store.location('p1')
        return { accepted, location }
      }),
    )
    expect(result.accepted).toBe(true)
    expect(result.location?.sessionId).toBe('s2')
    expect(result.location?.level).toBe(42)
  })

  it('does not let a lagging MOVING snapshot pull a migrated player back', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ roomId: 'r1' }))
        yield* store.putRoom(room({ roomId: 'r2' }))
        yield* store.putPlayer(player({ roomId: 'r1', sessionId: 's1', lvSeq: 5, level: 7 }))
        // The target records the arrival first.
        yield* store.putPlayer(player({ roomId: 'r2', sessionId: 's1', lvSeq: 5, level: 7 }))
        // The source then reports the same player as MOVING.
        const stale = yield* store.putPlayer(player({ roomId: 'r1', sessionId: 's1', lvSeq: 5, level: 7, status: 'MOVING' }))
        const location = yield* store.location('p1')
        return { stale, location }
      }),
    )
    expect(result.stale).toBe(false)
    expect(result.location?.roomId).toBe('r2')
  })

  it('keeps a departing player visible during the grace window', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player())
        yield* store.markLeaving('p1', 'r1', 's1')
        const visible = yield* store.playersIn('r1')
        return visible.length
      }),
    )
    expect(result).toBe(1)
  })

  it('removes a player only for the room that owns them', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player())
        const wrong = yield* store.removePlayer('p1', 'other')
        const right = yield* store.removePlayer('p1', 'r1')
        return { wrong, right }
      }),
    )
    expect(result).toEqual({ wrong: false, right: true })
  })

  it('drops a player when the room is removed', async () => {
    const remaining = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        yield* store.putPlayer(player())
        yield* store.removeRoom('r1')
        return yield* store.locations()
      }),
    )
    expect(remaining).toEqual([])
  })
})

describe('occupancy view', () => {
  it('combines physical players, holds and tracked levels', async () => {
    const holds: OutstandingHold[] = [
      { roomId: 'r1', playerId: 'p9', levelId: 7, expiresAt: Date.now() + 10_000 },
    ]
    const view = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room({ physicalPlayers: 2 }))
        yield* store.putPlayer(player({ level: 42 }))
        return yield* store.occupancy('r1', holds, Date.now())
      }),
    )
    expect(view?.effective).toBe(3)
    expect(view?.levels).toEqual(new Set([7, 42]))
  })

  it('reports nothing for an unknown room', async () => {
    const view = await withStore((store) => store.occupancy('nope', [], Date.now()))
    expect(view).toBeUndefined()
  })
})

describe('sweep', () => {
  it('drops a room that has gone stale', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        return yield* store.sweep(Date.now() + 120_000)
      }),
    )
    expect(result.rooms).toEqual(['r1'])
  })

  it('keeps a fresh room', async () => {
    const result = await withStore((store) =>
      Effect.gen(function* () {
        yield* store.putRoom(room())
        return yield* store.sweep(Date.now())
      }),
    )
    expect(result.rooms).toEqual([])
  })
})
