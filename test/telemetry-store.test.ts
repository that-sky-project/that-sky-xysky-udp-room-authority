import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import type { PlayerObservation, RoomTelemetry } from '@that-sky/qwd-protocol'
import { PlayerId, RoomId } from '@that-sky/qwd-protocol'
import type { PlayerId as PlayerIdT, RoomId as RoomIdT } from '@that-sky/qwd-protocol'

/** Branded ids exist only in the type; a test may mint one from a literal. */
const pid = (value: string): PlayerId => PlayerId.make(value as never)
const rid = (value: string): RoomId => RoomId.make(value as never)
import { makeTelemetryStore, type Acceptance, type TelemetryStoreShape } from '../src/domain/telemetry-store.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'

const EPOCH = 1_700_000_000_000

interface Harness {
  readonly telemetry: TelemetryStoreShape
  readonly rooms: RoomStoreShape
  readonly send: (over: Partial<RoomTelemetry>, epoch?: number) => Promise<Acceptance>
}

const writeBatch = (
  telemetry: TelemetryStoreShape,
  rooms: RoomStoreShape,
): Harness['send'] =>
  (over, epoch = EPOCH) =>
    Effect.runPromise(
      telemetry.apply({
        telemetry: {
          roomId: rid('r1'),
          seq: 1,
          kind: 'full',
          players: [],
          physicalPlayers: 0,
          activePlayers: 0,
          reservedSlots: 0,
          capacity: 8,
          version: 1,
          timestamp: Date.now(),
          ...over,
        } as unknown as RoomTelemetry,
        nodeId: 'n1',
        connectedAt: epoch,
        rooms,
        now: Date.now(),
      }),
    )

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
      return { telemetry, rooms, send: writeBatch(telemetry, rooms) }
    }),
  )

const player = (over: Partial<PlayerObservation> = {}): PlayerObservation =>
  ({
    playerId: pid('p1'),
    sessionId: 's1',
    lvSeq: 1,
    status: 'ACTIVE',
    levelId: 42,
    ...over,
  }) as PlayerObservation

describe('full frames', () => {
  it('accepts a first frame and reports the roster', async () => {
    const h = await setup()
    const result = await h.send({ players: [player()], physicalPlayers: 1, activePlayers: 1 })
    expect(result.accepted).toBe(true)
    expect(result.roster?.size).toBe(1)
  })

  it('replaces the roster rather than merging it', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player(), player({ playerId: pid('p2') })], physicalPlayers: 2, activePlayers: 2 })
    const second = await h.send({ seq: 2, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    expect(second.roster?.size).toBe(1)
    expect(second.roster?.has('p2')).toBe(false)
  })

  it('rejects a sequence that does not advance', async () => {
    const h = await setup()
    await h.send({ seq: 5, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    const result = await h.send({ seq: 5, players: [], physicalPlayers: 0, activePlayers: 0 })
    expect(result.rejection?.reason).toBe('stale_sequence')
  })

  it('rejects a frame for an unknown room', async () => {
    const h = await setup()
    const result = await h.send({ roomId: rid('ghost') })
    expect(result.rejection?.reason).toBe('unknown_room')
  })

  it('rejects a frame from a node that does not own the room', async () => {
    const h = await setup()
    const result = await Effect.runPromise(
      h.telemetry.apply({
        telemetry: {
          roomId: rid('r1'), seq: 1, kind: 'full', players: [], physicalPlayers: 0,
          activePlayers: 0, reservedSlots: 0, capacity: 8, version: 1, timestamp: Date.now(),
        } as unknown as RoomTelemetry,
        nodeId: 'someone-else',
        connectedAt: EPOCH,
        rooms: h.rooms,
        now: Date.now(),
      }),
    )
    expect(result.rejection?.reason).toBe('wrong_owner')
  })
})

describe('delta frames', () => {
  it('applies only the changed players', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player(), player({ playerId: pid('p2') })], physicalPlayers: 2, activePlayers: 2 })
    const result = await h.send({
      seq: 2,
      kind: 'delta',
      baseSeq: 1,
      players: [player({ lvSeq: 2 })],
      physicalPlayers: 2,
      activePlayers: 2,
    })
    expect(result.accepted).toBe(true)
    expect(result.roster?.get('p1')?.lvSeq).toBe(2)
    expect(result.roster?.has('p2')).toBe(true)
  })

  it('removes a player named in removedPlayers', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player(), player({ playerId: pid('p2') })], physicalPlayers: 2, activePlayers: 2 })
    const result = await h.send({
      seq: 2,
      kind: 'delta',
      baseSeq: 1,
      removedPlayers: [pid('p2')],
      players: [],
      physicalPlayers: 1,
      activePlayers: 1,
    })
    expect(result.roster?.has('p2')).toBe(false)
  })

  it('refuses a delta with no accepted base', async () => {
    const h = await setup()
    const result = await h.send({ seq: 2, kind: 'delta', baseSeq: 1, players: [], physicalPlayers: 0, activePlayers: 0 })
    expect(result.rejection?.reason).toBe('delta_without_base')
  })

  it('refuses a delta built on the wrong base', async () => {
    const h = await setup()
    await h.send({ seq: 3, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    const result = await h.send({
      seq: 4, kind: 'delta', baseSeq: 2, players: [], physicalPlayers: 1, activePlayers: 1,
    })
    expect(result.rejection?.reason).toBe('delta_base_mismatch')
  })

  it('records a gap that planning can see, and clears it on a full frame', async () => {
    const h = await setup()
    await h.send({ seq: 3, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    await h.send({ seq: 4, kind: 'delta', baseSeq: 2, players: [], physicalPlayers: 1, activePlayers: 1 })
    const gap = await Effect.runPromise(h.telemetry.gap('r1'))
    expect(gap?.last.reason).toBe('delta_base_mismatch')

    const recovered = await h.send({ seq: 9, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    expect(recovered.accepted).toBe(true)
    expect(await Effect.runPromise(h.telemetry.gap('r1'))).toBeUndefined()
  })

  it('refuses a delta after the connection epoch changed', async () => {
    const h = await setup()
    await h.send({ seq: 3, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    const result = await h.send(
      { seq: 4, kind: 'delta', baseSeq: 3, players: [], physicalPlayers: 1, activePlayers: 1 },
      EPOCH + 1,
    )
    expect(result.rejection?.reason).toBe('stale_epoch')
  })
})

describe('rejected frames change nothing', () => {
  it('keeps the previous roster after a rejected frame', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player({ lvSeq: 5 })], physicalPlayers: 1, activePlayers: 1 })
    const rejected = await h.send({ seq: 2, players: [player({ lvSeq: 4 })], physicalPlayers: 1, activePlayers: 1 })
    expect(rejected.accepted).toBe(false)
    const roster = await Effect.runPromise(h.telemetry.roster('r1'))
    expect(roster.get('p1')?.lvSeq).toBe(5)
  })

  it('does not advance the sequence of a rejected frame', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player({ lvSeq: 5 })], physicalPlayers: 1, activePlayers: 1 })
    await h.send({ seq: 2, players: [player({ lvSeq: 4 })], physicalPlayers: 1, activePlayers: 1 })
    const state = await Effect.runPromise(h.telemetry.state('r1'))
    expect(state?.seq).toBe(1)
  })

  it('accepts a reconnect that carries a new session', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player({ lvSeq: 5 })], physicalPlayers: 1, activePlayers: 1 })
    const reconnected = await h.send({
      seq: 2,
      players: [player({ sessionId: 's2', lvSeq: 1 })],
      physicalPlayers: 1,
      activePlayers: 1,
    })
    expect(reconnected.accepted).toBe(true)
    expect(reconnected.roster?.get('p1')?.sessionId).toBe('s2')
  })

  it('rejects a duplicated player inside one frame', async () => {
    const h = await setup()
    const result = await h.send({
      players: [player(), player()],
      physicalPlayers: 2,
      activePlayers: 2,
    })
    expect(result.rejection?.reason).toBe('duplicate_player')
  })

  it('rejects an older generation for a known player', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player({ lvSeq: 5 })], physicalPlayers: 1, activePlayers: 1 })
    const result = await h.send({ seq: 2, players: [player({ lvSeq: 4 })], physicalPlayers: 1, activePlayers: 1 })
    expect(result.rejection?.reason).toBe('old_generation')
  })

  it('rejects an older generation even inside a full frame', async () => {
    const h = await setup(1)
    await Effect.runPromise(
      h.rooms.putPlayer({ playerId: pid('p1'), roomId: rid('r1'), nodeId: 'n1', sessionId: 's1', lvSeq: 6, level: 42 }),
    )
    const result = await h.send({ seq: 9, players: [player({ lvSeq: 2 })], physicalPlayers: 1, activePlayers: 1 })
    expect(result.rejection?.reason).toBe('old_generation')
  })

  it('rejects a roster larger than the room', async () => {
    const h = await setup()
    const nine = Array.from({ length: 9 }, (_, index) => player({ playerId: pid(`p${index}`) }))
    const result = await h.send({ players: nine, physicalPlayers: 8, activePlayers: 8 })
    expect(result.rejection?.reason).toBe('capacity_exceeded')
  })

  it('rejects physical players below the roster size', async () => {
    const h = await setup()
    const result = await h.send({
      players: [player(), player({ playerId: pid('p2') })],
      physicalPlayers: 1,
      activePlayers: 1,
    })
    expect(result.rejection?.reason).toBe('invalid_capacity')
  })

  it('rejects more active players than physical ones', async () => {
    const h = await setup()
    const result = await h.send({ players: [player()], physicalPlayers: 1, activePlayers: 2 })
    expect(result.rejection?.reason).toBe('invalid_capacity')
  })

  it('rejects reservations that overflow the room', async () => {
    const h = await setup()
    const result = await h.send({
      players: [player()],
      physicalPlayers: 7,
      activePlayers: 1,
      reservedSlots: 2,
    })
    expect(result.rejection?.reason).toBe('invalid_capacity')
  })
})

describe('forgetting a room', () => {
  it('drops the roster and the gap', async () => {
    const h = await setup()
    await h.send({ seq: 1, players: [player()], physicalPlayers: 1, activePlayers: 1 })
    await Effect.runPromise(h.telemetry.forget('r1'))
    expect((await Effect.runPromise(h.telemetry.roster('r1'))).size).toBe(0)
  })
})
