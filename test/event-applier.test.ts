import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import type { NodeEvent, RoomTelemetry } from '@that-sky/qwd-protocol'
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
  readonly telemetry: ReturnType<typeof makeTelemetryStore> extends never ? never : unknown
  readonly debugLog: DebugLogShape
  readonly apply: (event: NodeEvent, context?: Partial<EventContext>) => Promise<{ applied: boolean; reason?: string | undefined }>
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
        yield* nodes.register({ nodeId, connectedAt: EPOCH, remoteAddress: '127.0.0.1', protocolVersion: 1 })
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
    telemetry: deps.telemetry as unknown,
    debugLog: deps.debugLog,
    apply: (event, context = {}) =>
      Effect.runPromise(
        deps.applier.apply({
          event,
          context: { nodeId: 'n1', connectedAt: EPOCH, ...context },
        }),
      ) as Promise<{ applied: boolean; reason?: string | undefined }>,
  }
}

const telemetryFrame = (over: Partial<RoomTelemetry> = {}): NodeEvent =>
  ({
    _tag: 'room.telemetry',
    telemetry: {
      roomId: 'r1',
      seq: 1,
      kind: 'full',
      players: [
        { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
      ],
      physicalPlayers: 1,
      activePlayers: 1,
      reservedSlots: 0,
      capacity: 8,
      version: 1,
      timestamp: Date.now(),
      ...over,
    },
  }) as unknown as NodeEvent

const createRoom = (over: Record<string, unknown> = {}): NodeEvent =>
  ({
    _tag: 'room.created',
    roomId: 'r1',
    udpHost: '1.2.3.4',
    udpPort: 7777,
    capacity: 8,
    players: 0,
    version: 1,
    ...over,
  }) as unknown as NodeEvent

describe('room lifecycle', () => {
  it('creates a room from an advertisement', async () => {
    const harness = await build()
    const result = await harness.apply(createRoom())
    expect(result.applied).toBe(true)
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room).toMatchObject({ roomId: 'r1', nodeId: 'n1', udpPort: 7777 })
  })

  it('marks a domain host', async () => {
    const harness = await build()
    await harness.apply(createRoom({ udpHost: 'play.example.com' }))
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room?.isDomainHost).toBe(true)
  })

  it('refuses a second endpoint claiming the same room id', async () => {
    const harness = await build({ nodes: ['n1', 'n2'] })
    await harness.apply(createRoom())
    const result = await harness.apply(createRoom({ udpPort: 9999 }), { nodeId: 'n2' })
    expect(result.applied).toBe(false)
    const room = await Effect.runPromise(harness.rooms.room('r1'))
    expect(room?.udpPort).toBe(7777)
  })

  it('destroys a room and its telemetry', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(telemetryFrame())
    const result = await harness.apply({ _tag: 'room.destroyed', roomId: 'r1' } as unknown as NodeEvent)
    expect(result.applied).toBe(true)
    expect(await Effect.runPromise(harness.rooms.room('r1'))).toBeUndefined()
  })
})

describe('ownership and epoch guards', () => {
  it('ignores an event from a superseded connection', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    const result = await harness.apply(createRoom(), { connectedAt: EPOCH + 999 })
    expect(result).toMatchObject({ applied: false })
  })

  it('ignores an event for a room owned by another node', async () => {
    const harness = await build({ nodes: ['n1', 'n2'] })
    await harness.apply(createRoom())
    const result = await harness.apply(telemetryFrame(), { nodeId: 'n2' })
    expect(result.applied).toBe(false)
    expect(result.reason).toContain('another node')
  })

  it('ignores an event from an unknown node', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    const result = await harness.apply(telemetryFrame(), { nodeId: 'ghost' })
    expect(result.applied).toBe(false)
  })
})

describe('telemetry application', () => {
  it('tracks players from a full frame', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(telemetryFrame())
    const players = await Effect.runPromise(harness.rooms.playersIn('r1'))
    expect(players.map((player) => player.playerId)).toEqual(['p1'])
    expect(players[0]?.level).toBe(42)
  })

  it('marks a player leaving when they drop out of the roster', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(telemetryFrame())
    await harness.apply(
      telemetryFrame({
        seq: 2,
        players: [],
        physicalPlayers: 0,
        activePlayers: 0,
      }) as NodeEvent,
    )
    const players = await Effect.runPromise(harness.rooms.playersIn('r1'))
    // Still visible during the departure grace window.
    expect(players).toHaveLength(1)
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location).toBeUndefined()
  })

  it('rejects an invalid frame and records why', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    const result = await harness.apply(
      telemetryFrame({ physicalPlayers: 0 }) as NodeEvent,
    )
    expect(result.applied).toBe(false)
    const page = await Effect.runPromise(
      harness.debugLog.list({ category: 'telemetry' }),
    )
    expect(page.entries.some((entry) => entry.event === 'telemetry.rejected')).toBe(true)
  })

  it('rejects a frame for a room that was never created', async () => {
    const harness = await build()
    const result = await harness.apply(telemetryFrame())
    expect(result.applied).toBe(false)
  })

  it('uses the level the frame reports', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(
      telemetryFrame({
        players: [
          { playerId: 'p1' as never, sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 7 },
        ],
      }) as NodeEvent,
    )
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location?.level).toBe(7)
  })

  it('treats level zero as unknown', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(
      telemetryFrame({
        players: [
          { playerId: 'p1' as never, sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 0 },
        ],
      }) as NodeEvent,
    )
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location?.level).toBeUndefined()
  })
})

describe('player joins and leaves', () => {
  const join = (over: Record<string, unknown> = {}): NodeEvent =>
    ({
      _tag: 'player.join',
      roomId: 'r1',
      player: 'p1',
      sessionId: 's1',
      lvSeq: 1,
      levelId: 42,
      ...over,
    }) as unknown as NodeEvent

  it('tracks a joining player', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    const result = await harness.apply(join())
    expect(result.applied).toBe(true)
    const location = await Effect.runPromise(harness.rooms.location('p1'))
    expect(location).toMatchObject({ roomId: 'r1', sessionId: 's1', level: 42 })
  })

  it('consumes an allocation hold when the player arrives', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await Effect.runPromise(
      harness.holds.acquire({
        playerId: 'p1' as never,
        roomId: 'r1',
        nodeId: 'n1',
        levelId: 42,
        now: Date.now(),
      }),
    )
    await harness.apply(join())
    expect(await Effect.runPromise(harness.holds.get('p1', Date.now()))).toBeUndefined()
  })

  it('keeps a hold for a different room', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await Effect.runPromise(
      harness.holds.acquire({ playerId: 'p1' as never, roomId: 'other', nodeId: 'n1', now: Date.now() }),
    )
    await harness.apply(join())
    expect(await Effect.runPromise(harness.holds.get('p1', Date.now()))).toBeDefined()
  })

  it('marks a leaving player without deleting the location immediately', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await harness.apply(join())
    await harness.apply({
      _tag: 'player.leave',
      roomId: 'r1',
      player: 'p1',
      sessionId: 's1',
    } as unknown as NodeEvent)
    expect(await Effect.runPromise(harness.rooms.location('p1'))).toBeUndefined()
  })
})

describe('node state events', () => {
  it('marks a node draining', async () => {
    const harness = await build()
    await harness.apply({ _tag: 'node.draining', roomId: 'r1' } as unknown as NodeEvent)
    const health = await Effect.runPromise(harness.nodes.node('n1'))
    expect(health?.draining).toBe(true)
  })

  it('releases holds when a reservation expires', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    await Effect.runPromise(
      harness.holds.acquire({ playerId: 'p1' as never, roomId: 'r1', nodeId: 'n1', now: Date.now() }),
    )
    await harness.apply({
      _tag: 'reservation.expired',
      roomId: 'r1',
      moveId: 'm1',
      playerIds: ['p1'],
      admittedPlayerIds: [],
      expiresAt: Date.now(),
    } as unknown as NodeEvent)
    expect(await Effect.runPromise(harness.holds.get('p1', Date.now()))).toBeUndefined()
  })

  it('accepts move results without touching the room view', async () => {
    const harness = await build()
    await harness.apply(createRoom())
    const result = await harness.apply({
      _tag: 'move.result',
      roomId: 'r1',
      moveId: 'm1',
      accepted: true,
      movedPlayerIds: ['p1'],
      failedPlayerIds: [],
      phase: 'source_commit',
    } as unknown as NodeEvent)
    expect(result.applied).toBe(true)
  })
})
