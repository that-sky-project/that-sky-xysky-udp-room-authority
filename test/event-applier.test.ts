import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import type { NodeFrame, SnapshotFrame } from '@that-sky/qwd-protocol'
import { makeEventApplier, type EventApplierShape, type EventContext } from '../src/node/event-applier.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'
import { makeTelemetryStore } from '../src/domain/telemetry-store.js'
import { makeNodeRegistry, type NodeRegistryShape } from '../src/node/node-registry.js'
import { makeAllocationHolds, type AllocationHoldsShape } from '../src/allocation/holds.js'
import { makeDebugLog, type DebugLogShape } from '../src/http/debug-log.js'
import { makeMetrics } from '../src/metrics/metrics.js'

const EPOCH = 1_000

interface Harness {
  readonly applier: EventApplierShape
  readonly rooms: RoomStoreShape
  readonly nodes: NodeRegistryShape
  readonly holds: AllocationHoldsShape
  readonly debugLog: DebugLogShape
  readonly apply: (
    frame: NodeFrame,
    context?: Partial<EventContext>,
  ) => Promise<{ applied: boolean; reason?: string | undefined; resync?: boolean | undefined; conflict?: boolean | undefined }>
}

const build = async (over: { nodes?: string[] } = {}): Promise<Harness> => {
  const nodeIds = over.nodes ?? ['n1']
  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
      const telemetry = yield* makeTelemetryStore()
      const nodes = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const holds = yield* makeAllocationHolds({ shadowTtlMs: 5_000 })
      const debugLog = yield* makeDebugLog(200)
      const metrics = yield* makeMetrics()
      for (const nodeId of nodeIds) {
        yield* nodes.register({ nodeId, connectedAt: EPOCH, remoteAddress: '127.0.0.1', protocolVersion: 2 })
      }
      const applier = yield* makeEventApplier({ rooms, telemetry, nodes, holds, debugLog, metrics })
      return { rooms, telemetry, nodes, holds, debugLog, applier }
    }),
  )

  return {
    applier: deps.applier,
    rooms: deps.rooms,
    nodes: deps.nodes,
    holds: deps.holds,
    debugLog: deps.debugLog,
    apply: (frame, context = {}) =>
      Effect.runPromise(
        deps.applier.apply({
          frame,
          context: { nodeId: 'n1', connectedAt: EPOCH, ...context },
        }),
      ) as Promise<{ applied: boolean; reason?: string | undefined; resync?: boolean | undefined; conflict?: boolean | undefined }>,
  }
}

const occupancy = (over: Record<string, unknown> = {}) => ({
  capacity: 8 as const,
  physicalPlayers: 1,
  activePlayers: 1,
  reservedSlots: 0,
  version: 1,
  ...over,
})

const hello = (over: Record<string, unknown> = {}): NodeFrame =>
  ({
    _tag: 'hello',
    v: 2,
    roomId: 'r1',
    udpHost: '1.2.3.4',
    udpPort: 7777,
    ...over,
  }) as unknown as NodeFrame

const snapshot = (over: Record<string, unknown> = {}, seq = 1): NodeFrame =>
  ({
    _tag: 'snapshot',
    v: 2,
    seq,
    state: {
      roomId: 'r1',
      udpHost: '1.2.3.4',
      udpPort: 7777,
      occupancy: occupancy({ version: seq }),
      players: [
        { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
      ],
      timestamp: Date.now(),
      ...over,
    },
  }) as unknown as NodeFrame

const delta = (over: Record<string, unknown> = {}): NodeFrame =>
  ({
    _tag: 'delta',
    v: 2,
    roomId: 'r1',
    baseSeq: 1,
    seq: 2,
    upsert: [],
    remove: [],
    occupancy: occupancy({ version: 2 }),
    timestamp: Date.now(),
    ...over,
  }) as unknown as NodeFrame

const notice = (event: Record<string, unknown>): NodeFrame =>
  ({ _tag: 'notify', v: 2, event }) as unknown as NodeFrame

describe('room lifecycle', () => {
  it('creates a room from a hello frame', async () => {
    const harness = await build()
    const result = await harness.apply(hello())
    expect(result.applied).toBe(true)
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room).toMatchObject({ roomId: 'r1', nodeId: 'n1', udpPort: 7777 })
  })

  it('marks a domain host', async () => {
    const harness = await build()
    await harness.apply(hello({ udpHost: 'play.example.com' }))
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room?.isDomainHost).toBe(true)
  })

  it('reports a conflict when another node claims the same room id', async () => {
    const harness = await build({ nodes: ['n1', 'n2'] })
    await harness.apply(hello())
    const result = await harness.apply(hello({ udpPort: 9999 }), { nodeId: 'n2' })
    expect(result.applied).toBe(false)
    expect(result.conflict).toBe(true)
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room?.udpPort).toBe(7777)
  })

  it('destroys a room and its mirror on room.destroyed', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(snapshot())
    const result = await harness.apply(notice({ _tag: 'room.destroyed', roomId: 'r1' }))
    expect(result.applied).toBe(true)
    expect(await Effect.runPromise(harness.rooms.room('r1'))).toBeUndefined()
  })
})

describe('ownership and epoch guards', () => {
  it('ignores a frame from a superseded connection', async () => {
    const harness = await build()
    await harness.apply(hello())
    const result = await harness.apply(snapshot(), { connectedAt: EPOCH + 999 })
    expect(result).toMatchObject({ applied: false })
  })

  it('ignores a frame for a room owned by another node', async () => {
    const harness = await build({ nodes: ['n1', 'n2'] })
    await harness.apply(hello())
    const result = await harness.apply(snapshot(), { nodeId: 'n2' })
    expect(result.applied).toBe(false)
  })

  it('ignores a frame from an unknown node', async () => {
    const harness = await build()
    await harness.apply(hello())
    const result = await harness.apply(snapshot(), { nodeId: 'ghost' })
    expect(result.applied).toBe(false)
  })
})

describe('mirror application', () => {
  it('tracks players from a snapshot', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(snapshot())
    const players = await Effect.runPromise(harness.rooms.playersIn('r1'))
    expect(players.map((player) => player.playerId)).toEqual(['p1'])
    expect(players[0]?.level).toBe(42)
  })

  it('removes a player through a delta and marks them leaving', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(snapshot())
    await harness.apply(
      delta({
        remove: ['p1'],
        occupancy: occupancy({ physicalPlayers: 0, activePlayers: 0, version: 2 }),
      }),
    )
    const players = await Effect.runPromise(harness.rooms.playersIn('r1'))
    // Still visible during the departure grace window.
    expect(players).toHaveLength(1)
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location).toBeUndefined()
  })

  it('rejects an invalid snapshot and records why', async () => {
    const harness = await build()
    await harness.apply(hello())
    const result = await harness.apply(
      snapshot({ occupancy: occupancy({ physicalPlayers: 0 }) }),
    )
    expect(result.applied).toBe(false)
    const page = await Effect.runPromise(
      harness.debugLog.list({ category: 'telemetry' }),
    )
    expect(page.entries.some((entry) => entry.event === 'mirror.rejected')).toBe(true)
  })

  it('rejects a frame for a room that was never announced', async () => {
    const harness = await build()
    const result = await harness.apply(snapshot())
    expect(result.applied).toBe(false)
  })

  it('asks for a resync when a delta breaks the sequence', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(snapshot())
    const result = await harness.apply(delta({ baseSeq: 1, seq: 3 }))
    expect(result.applied).toBe(false)
    expect(result.resync).toBe(true)
  })

  it('uses the level the mirror reports', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(
      snapshot({
        players: [
          { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 7 },
        ],
      }),
    )
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location?.level).toBe(7)
  })

  it('treats level zero as unknown', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(
      snapshot({
        players: [
          { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 0 },
        ],
      }),
    )
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location?.level).toBeUndefined()
  })

  it('records the isHost flag the node reports', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(
      snapshot({
        players: [
          { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: true },
          { playerId: 'p2', sessionId: 's2', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: false },
        ],
        occupancy: occupancy({ physicalPlayers: 2, activePlayers: 2 }),
      }),
    )
    const host = await Effect.runPromise(harness.rooms.location('p1'))
    const guest = await Effect.runPromise(harness.rooms.location('p2'))
    expect(host?.isHost).toBe(true)
    expect(guest?.isHost).toBe(false)
  })

  it('updates isHost when the node moves authority to another player', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(
      snapshot({
        players: [
          { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: true },
          { playerId: 'p2', sessionId: 's2', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: false },
        ],
        occupancy: occupancy({ physicalPlayers: 2, activePlayers: 2 }),
      }),
    )
    await harness.apply(
      snapshot(
        {
          players: [
            { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: false },
            { playerId: 'p2', sessionId: 's2', lvSeq: 1, status: 'ACTIVE', levelId: 7, isHost: true },
          ],
          occupancy: occupancy({ physicalPlayers: 2, activePlayers: 2, version: 2 }),
        },
        2,
      ),
    )
    expect((await Effect.runPromise(harness.rooms.location('p1')))?.isHost).toBe(false)
    expect((await Effect.runPromise(harness.rooms.location('p2')))?.isHost).toBe(true)
  })
})

describe('notices', () => {
  it('marks a node draining', async () => {
    const harness = await build()
    await harness.apply(hello())
    await harness.apply(notice({ _tag: 'node.draining', roomId: 'r1' }))
    const health = await Effect.runPromise(harness.nodes.node('n1'))
    expect(health?.draining).toBe(true)
  })

  it('releases holds when a reservation expires', async () => {
    const harness = await build()
    await harness.apply(hello())
    await Effect.runPromise(
      harness.holds.acquire({ playerId: 'p1' as never, roomId: 'r1', nodeId: 'n1', now: Date.now() }),
    )
    await harness.apply(
      notice({
        _tag: 'reservation.expired',
        roomId: 'r1',
        moveId: 'm1',
        playerIds: ['p1'],
        admittedPlayerIds: [],
        expiresAt: Date.now(),
      }),
    )
    expect(await Effect.runPromise(harness.holds.get('p1', Date.now()))).toBeUndefined()
  })

  it('accepts move results without touching the room view', async () => {
    const harness = await build()
    await harness.apply(hello())
    const result = await harness.apply(
      notice({
        _tag: 'move.result',
        roomId: 'r1',
        moveId: 'm1',
        accepted: true,
        movedPlayerIds: ['p1'],
        failedPlayerIds: [],
        phase: 'source_commit',
      }),
    )
    expect(result.applied).toBe(true)
  })
})
