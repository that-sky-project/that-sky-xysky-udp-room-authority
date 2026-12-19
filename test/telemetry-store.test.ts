import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import type { PlayerObservation, SnapshotFrame, DeltaFrame } from '@that-sky/qwd-protocol'
import { PlayerId, RoomId } from '@that-sky/qwd-protocol'
import type { PlayerId as PlayerIdT, RoomId as RoomIdT } from '@that-sky/qwd-protocol'
import { makeTelemetryStore, type MirrorApplyOutcome, type MirrorStoreShape } from '../src/domain/telemetry-store.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'

/** Branded ids exist only in the type; a test may mint one from a literal. */
const pid = (value: string): PlayerId => PlayerId.make(value as never)
const rid = (value: string): RoomId => RoomId.make(value as never)

const EPOCH = 1_700_000_000_000

interface Harness {
  readonly telemetry: MirrorStoreShape
  readonly rooms: RoomStoreShape
  readonly snapshot: (over?: Partial<SnapshotFrame['state']> & { seq?: number }, epoch?: number) => Promise<MirrorApplyOutcome>
  readonly delta: (over?: Partial<Omit<DeltaFrame, '_tag' | 'v' | 'roomId'>>, epoch?: number) => Promise<MirrorApplyOutcome>
}

const player = (over: Partial<PlayerObservation> = {}): PlayerObservation =>
  ({
    playerId: pid('p1'),
    sessionId: 's1',
    lvSeq: 1,
    status: 'ACTIVE',
    levelId: 42,
    ...over,
  }) as PlayerObservation

const occupancyOf = (over: Partial<SnapshotFrame['state']['occupancy']> = {}) => ({
  capacity: 8 as const,
  physicalPlayers: 0,
  activePlayers: 0,
  reservedSlots: 0,
  version: 1,
  ...over,
})

const setup = (physical = 0): Promise<Harness> =>
  Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 10, staleRoomMs: 60_000 })
      const telemetry = yield* makeTelemetryStore()
      yield* rooms.putRoom({
        roomId: 'r1',
        nodeId: 'n1',
        advertisedHost: '1.2.3.4',
        udpPort: 7777,
        isDomainHost: false,
        physicalPlayers: physical,
        version: 1,
      })
      return { telemetry, rooms }
    }),
  ).then((deps) => ({
    telemetry: deps.telemetry,
    rooms: deps.rooms,
    snapshot: (over = {}, epoch = EPOCH) => {
      const seq = over.seq ?? 1
      return Effect.runPromise(
        deps.telemetry.applySnapshot({
          snapshot: {
            _tag: 'snapshot',
            v: 2,
            seq,
            state: {
              roomId: rid('r1'),
              udpHost: '1.2.3.4' as never,
              udpPort: 7777,
              occupancy: occupancyOf({ version: seq }),
              players: [],
              timestamp: Date.now(),
              ...over,
            },
          },
          nodeId: 'n1',
          connectedAt: epoch,
          rooms: deps.rooms,
          now: Date.now(),
        }),
      )
    },
    delta: (over = {}, epoch = EPOCH) =>
      Effect.runPromise(
        deps.telemetry.applyDelta({
          delta: {
            _tag: 'delta',
            v: 2,
            roomId: rid('r1'),
            baseSeq: 1,
            seq: 2,
            upsert: [],
            remove: [],
            occupancy: occupancyOf({ version: 2 }),
            timestamp: Date.now(),
            ...over,
          },
          nodeId: 'n1',
          connectedAt: epoch,
          rooms: deps.rooms,
          now: Date.now(),
        }),
      ),
  }))

describe('snapshot frames', () => {
  it('accepts a first snapshot and reports the roster', async () => {
    const h = await setup()
    const result = await h.snapshot({ players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    expect(result.accepted).toBe(true)
    if (result.accepted) expect(result.state.roster.size).toBe(1)
  })

  it('replaces the mirror rather than merging it', async () => {
    const h = await setup()
    await h.snapshot({
      seq: 1,
      players: [player(), player({ playerId: pid('p2') })],
      occupancy: occupancyOf({ physicalPlayers: 2, activePlayers: 2 }),
    })
    const second = await h.snapshot({
      seq: 2,
      players: [player()],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(second.accepted).toBe(true)
    if (second.accepted) {
      expect(second.state.roster.size).toBe(1)
      expect(second.state.roster.has('p2')).toBe(false)
    }
  })

  it('rejects a snapshot whose sequence does not advance on the same epoch', async () => {
    const h = await setup()
    await h.snapshot({ seq: 5, players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const result = await h.snapshot({ seq: 5 })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('stale_sequence')
  })

  it('accepts a snapshot from a new connection epoch even with an older seq', async () => {
    const h = await setup()
    await h.snapshot({ seq: 50, players: [], occupancy: occupancyOf() })
    const result = await h.snapshot({ seq: 1, players: [], occupancy: occupancyOf() }, EPOCH + 1)
    expect(result.accepted).toBe(true)
  })

  it('rejects a frame for an unknown room', async () => {
    const h = await setup()
    const result = await Effect.runPromise(
      h.telemetry.applySnapshot({
        snapshot: {
          _tag: 'snapshot',
          v: 2,
          seq: 1,
          state: {
            roomId: rid('ghost'),
            udpHost: '1.2.3.4' as never,
            udpPort: 7777,
            occupancy: occupancyOf(),
            players: [],
            timestamp: Date.now(),
          },
        },
        nodeId: 'n1',
        connectedAt: EPOCH,
        rooms: h.rooms,
        now: Date.now(),
      }),
    )
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('unknown_room')
  })

  it('rejects a frame from a node that does not own the room', async () => {
    const h = await setup()
    const result = await Effect.runPromise(
      h.telemetry.applySnapshot({
        snapshot: {
          _tag: 'snapshot',
          v: 2,
          seq: 1,
          state: {
            roomId: rid('r1'),
            udpHost: '1.2.3.4' as never,
            udpPort: 7777,
            occupancy: occupancyOf(),
            players: [],
            timestamp: Date.now(),
          },
        },
        nodeId: 'someone-else',
        connectedAt: EPOCH,
        rooms: h.rooms,
        now: Date.now(),
      }),
    )
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('wrong_owner')
  })
})

describe('delta frames', () => {
  it('applies only the changed players', async () => {
    const h = await setup()
    await h.snapshot({
      seq: 1,
      players: [player(), player({ playerId: pid('p2') })],
      occupancy: occupancyOf({ physicalPlayers: 2, activePlayers: 2 }),
    })
    const result = await h.delta({
      baseSeq: 1,
      seq: 2,
      upsert: [player({ lvSeq: 2 })],
      occupancy: occupancyOf({ physicalPlayers: 2, activePlayers: 2, version: 2 }),
    })
    expect(result.accepted).toBe(true)
    if (result.accepted) {
      expect(result.state.roster.get('p1')?.lvSeq).toBe(2)
      expect(result.state.roster.has('p2')).toBe(true)
    }
  })

  it('removes a player named in remove', async () => {
    const h = await setup()
    await h.snapshot({
      seq: 1,
      players: [player(), player({ playerId: pid('p2') })],
      occupancy: occupancyOf({ physicalPlayers: 2, activePlayers: 2 }),
    })
    const result = await h.delta({
      baseSeq: 1,
      seq: 2,
      remove: [pid('p2')],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1, version: 2 }),
    })
    expect(result.accepted).toBe(true)
    if (result.accepted) expect(result.state.roster.has('p2')).toBe(false)
  })

  it('asks for a resync when there is no accepted baseline', async () => {
    const h = await setup()
    const result = await h.delta({ baseSeq: 1, seq: 2 })
    expect(result.accepted).toBe(false)
    if (!result.accepted) {
      expect(result.rejection.reason).toBe('stale_epoch')
      expect(result.resync).toBe(true)
    }
  })

  it('rejects a delta built on the wrong base and demands a resync', async () => {
    const h = await setup()
    await h.snapshot({ seq: 3, players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const result = await h.delta({
      baseSeq: 2,
      seq: 4,
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) {
      expect(result.rejection.reason).toBe('sequence_gap')
      expect(result.resync).toBe(true)
    }
  })

  it('requires the delta to advance the sequence by exactly one', async () => {
    const h = await setup()
    await h.snapshot({ seq: 3, players: [], occupancy: occupancyOf() })
    const result = await h.delta({ baseSeq: 3, seq: 5, occupancy: occupancyOf() })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('sequence_gap')
  })

  it('records a gap that planning can see, and clears it on a snapshot', async () => {
    const h = await setup()
    await h.snapshot({ seq: 3, players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    await h.delta({ baseSeq: 2, seq: 4, occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const gap = await Effect.runPromise(h.telemetry.gap('r1'))
    expect(gap?.last.reason).toBe('sequence_gap')

    const recovered = await h.snapshot({
      seq: 9,
      players: [player()],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(recovered.accepted).toBe(true)
    expect(await Effect.runPromise(h.telemetry.gap('r1'))).toBeUndefined()
  })

  it('refuses a delta after the connection epoch changed', async () => {
    const h = await setup()
    await h.snapshot({ seq: 3, players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const result = await h.delta(
      { baseSeq: 3, seq: 4, occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) },
      EPOCH + 1,
    )
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('stale_epoch')
  })
})

describe('rejected frames change nothing', () => {
  it('keeps the previous roster after a rejected frame', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player({ lvSeq: 5 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const rejected = await h.snapshot({
      seq: 2,
      players: [player({ lvSeq: 4 })],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(rejected.accepted).toBe(false)
    const roster = await Effect.runPromise(h.telemetry.roster('r1'))
    expect(roster.get('p1')?.lvSeq).toBe(5)
  })

  it('does not advance the sequence of a rejected frame', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player({ lvSeq: 5 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    await h.snapshot({ seq: 2, players: [player({ lvSeq: 4 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const state = await Effect.runPromise(h.telemetry.state('r1'))
    expect(state?.seq).toBe(1)
  })

  it('accepts a reconnect that carries a new session', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player({ lvSeq: 5 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const reconnected = await h.snapshot({
      seq: 2,
      players: [player({ sessionId: 's2', lvSeq: 1 })],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(reconnected.accepted).toBe(true)
    if (reconnected.accepted) expect(reconnected.state.roster.get('p1')?.sessionId).toBe('s2')
  })

  it('accepts a reconnect carried by a delta without forcing a resync', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player({ lvSeq: 5 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const result = await h.delta({
      upsert: [player({ sessionId: 's2', lvSeq: 1 })],
      baseSeq: 1,
      seq: 2,
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1, version: 2 }),
    })
    expect(result.accepted).toBe(true)
    if (result.accepted) expect(result.state.roster.get('p1')?.sessionId).toBe('s2')
  })

  it('rejects a duplicated player inside one frame', async () => {
    const h = await setup()
    const result = await h.snapshot({
      players: [player(), player()],
      occupancy: occupancyOf({ physicalPlayers: 2, activePlayers: 2 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('duplicate_player')
  })

  it('rejects an older generation for a known player', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player({ lvSeq: 5 })], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    const result = await h.snapshot({
      seq: 2,
      players: [player({ lvSeq: 4 })],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('old_generation')
  })

  it('rejects an older generation even inside a snapshot against the room store', async () => {
    const h = await setup(1)
    await Effect.runPromise(
      h.rooms.putPlayer({ playerId: pid('p1'), roomId: rid('r1'), nodeId: 'n1', sessionId: 's1', lvSeq: 6, level: 42 }),
    )
    const result = await h.snapshot({
      seq: 9,
      players: [player({ lvSeq: 2 })],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('old_generation')
  })

  it('rejects a roster larger than the room', async () => {
    const h = await setup()
    const nine = Array.from({ length: 9 }, (_, index) => player({ playerId: pid(`p${index}`) }))
    const result = await h.snapshot({ players: nine, occupancy: occupancyOf({ physicalPlayers: 8, activePlayers: 8 }) })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('capacity_exceeded')
  })

  it('rejects physical players below the roster size', async () => {
    const h = await setup()
    const result = await h.snapshot({
      players: [player(), player({ playerId: pid('p2') })],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('invalid_capacity')
  })

  it('rejects more active players than physical ones', async () => {
    const h = await setup()
    const result = await h.snapshot({
      players: [player()],
      occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 2 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('invalid_capacity')
  })

  it('rejects reservations that overflow the room', async () => {
    const h = await setup()
    const result = await h.snapshot({
      players: [player()],
      occupancy: occupancyOf({ physicalPlayers: 7, activePlayers: 1, reservedSlots: 2 }),
    })
    expect(result.accepted).toBe(false)
    if (!result.accepted) expect(result.rejection.reason).toBe('invalid_capacity')
  })
})

describe('forgetting a room', () => {
  it('drops the roster and the gap', async () => {
    const h = await setup()
    await h.snapshot({ seq: 1, players: [player()], occupancy: occupancyOf({ physicalPlayers: 1, activePlayers: 1 }) })
    await Effect.runPromise(h.telemetry.forget('r1'))
    expect((await Effect.runPromise(h.telemetry.roster('r1'))).size).toBe(0)
  })
})
