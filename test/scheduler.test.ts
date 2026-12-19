import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ROOM_CAPACITY, ResultCode } from '@that-sky/qwd-protocol'
import { CommandError } from '../src/node/pending-commands.js'
import { makeMoveScheduler, type MoveSchedulerOptions } from '../src/move/scheduler.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'
import { makeTelemetryStore, type TelemetryStoreShape } from '../src/domain/telemetry-store.js'
import { makeDebugLog, type DebugLogShape } from '../src/http/debug-log.js'
import type { MovesShape, ExecuteMoveInput } from '../src/move/moves.js'

const OPTIONS: MoveSchedulerOptions = {
  planner: {
    clusterRadius: 12,
    distanceRadius: 30,
    mergePressureThreshold: 0.25,
    minimumGain: 0.15,
    clusterSplitPenalty: 0.05,
    levelChangeCooldownMs: 0,
    joinSettleMs: 0,
    isolationMinPlayers: 1,
    isolationMinAdvantage: 0,
    sparseRoomThreshold: 2,
    protectedLevels: new Set(),
  },
  confirmationCycles: 1,
  budgetPerCycle: 8,
  maxAttemptsPerCycle: 8,
  maxCycleMs: 2_000,
}

interface Harness {
  readonly rooms: RoomStoreShape
  readonly telemetry: TelemetryStoreShape
  readonly debugLog: DebugLogShape
  readonly executed: Array<ExecuteMoveInput>
  readonly run: (now: number) => Promise<number>
  readonly stability: () => Promise<ReadonlyArray<{ roomId: string; cycles: number; stable: boolean }>>
}

const build = async (
  over: Partial<MoveSchedulerOptions> = {},
  extra: { executeDelayMs?: number; connectedNodes?: ReadonlySet<string> } = {},
): Promise<Harness> => {
  const executed: Array<ExecuteMoveInput> = []
  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
      const telemetry = yield* makeTelemetryStore()
      const debugLog = yield* makeDebugLog(200)
      const moves: MovesShape = {
        execute: (input) =>
          Effect.gen(function* () {
            if ((extra.executeDelayMs ?? 0) > 0) yield* Effect.sleep(extra.executeDelayMs ?? 0)
            executed.push(input)
            return {
              kind: 'complete' as const,
              transaction: {
                moveId: `m-${executed.length}`,
                playerIds: input.playerIds,
                sourceRoomId: input.sourceRoomId,
                targetRoomId: input.targetRoomId,
                reason: input.reason,
                status: 'completed' as const,
                createdAt: Date.now(),
                participants: [],
                arrived: input.playerIds,
                left: input.playerIds,
                failed: [],
              },
            }
          }),
        active: () => Effect.succeed([]),
        executeManual: () => Effect.succeed({ moves: [] }),
        noteMoveResult: () => Effect.void,
        noteCompleted: () => Effect.void,
        noteDeparted: () => Effect.void,
        get: () => Effect.succeed(undefined),
        list: () => Effect.succeed([]),
        sweep: () => Effect.succeed(0),
      }
      const connected = extra.connectedNodes
      const nodes = connected === undefined
        ? undefined
        : { node: (nodeId: string) => Effect.succeed({ nodeId, connected: connected.has(nodeId), connectedAt: 1 }) }
      const scheduler = yield* makeMoveScheduler({ ...OPTIONS, ...over }, { rooms, telemetry, moves, debugLog, ...(nodes === undefined ? {} : { nodes }) })
      return { rooms, telemetry, debugLog, scheduler }
    }),
  )

  return {
    rooms: deps.rooms,
    telemetry: deps.telemetry,
    debugLog: deps.debugLog,
    executed,
    run: (now) => Effect.runPromise(deps.scheduler.runCycle(now)),
    stability: () => Effect.runPromise(deps.scheduler.stability()),
  }
}

const seedRoom = (
  harness: Harness,
  roomId: string,
  nodeId: string,
  players: ReadonlyArray<{ playerId: string; level: number; at?: number }>,
): Effect.Effect<void> =>
  Effect.gen(function* () {
    yield* harness.rooms.putRoom({
      roomId,
      nodeId,
      advertisedHost: '1.2.3.4',
      udpPort: 7000,
      isDomainHost: false,
      physicalPlayers: players.length,
      version: 1,
    })
    for (const player of players) {
      yield* harness.rooms.putPlayer({
        playerId: player.playerId,
        roomId,
        nodeId,
        sessionId: `s-${player.playerId}`,
        lvSeq: 1,
        level: player.level,
      })
    }
  })

/** Feed one accepted mirror snapshot so the room has a state and a sequence. */
const seedTelemetry = (
  harness: Harness,
  roomId: string,
  nodeId: string,
  seq: number,
  level: number,
  players: ReadonlyArray<string>,
  extra: { stateAt?: number; velocity?: number } = {},
): Effect.Effect<void> =>
  Effect.gen(function* () {
    yield* harness.telemetry.applySnapshot({
      snapshot: {
        _tag: 'snapshot',
        v: 2,
        seq,
        state: {
          roomId: roomId as never,
          udpHost: '1.2.3.4' as never,
          udpPort: 7777,
          occupancy: {
            capacity: ROOM_CAPACITY,
            physicalPlayers: players.length,
            activePlayers: players.length,
            reservedSlots: 0,
            version: seq,
          },
          players: players.map(
            (playerId) => ({
              playerId: playerId as never,
              sessionId: `s-${playerId}`,
              lvSeq: 1,
              status: 'ACTIVE',
              levelId: level,
              ...(extra.stateAt === undefined ? {} : { stateAt: extra.stateAt }),
              ...(extra.velocity === undefined ? {} : { velocity: extra.velocity }),
            }) as never,
          ),
          timestamp: Date.now(),
        },
      },
      nodeId,
      connectedAt: 1,
      rooms: harness.rooms,
      now: Date.now(),
    })
  })

describe('isolation planning', () => {
  it('moves a minority level out of a mixed room', async () => {
    const harness = await build()
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    const attempts = await harness.run(Date.now())
    expect(attempts).toBe(1)
    expect(harness.executed).toHaveLength(1)
    expect(harness.executed[0]).toMatchObject({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      reason: 'level_isolation',
      playerIds: ['p1'],
      levelId: 1,
    })
  })

  it('does nothing for single-level rooms', async () => {
    const harness = await build()
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [{ playerId: 'p1', level: 7 }])
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    expect(await harness.run(Date.now())).toBe(0)
    expect(harness.executed).toEqual([])
  })

  it('skips a draining source room', async () => {
    const harness = await build()
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* harness.rooms.putRoom({
          roomId: 'r1',
          nodeId: 'n1',
          advertisedHost: '1.2.3.4',
          udpPort: 7000,
          isDomainHost: false,
          physicalPlayers: 2,
          version: 2,
          draining: true,
        })
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    expect(await harness.run(Date.now())).toBe(0)
  })
})

describe('merge eligibility', () => {
  const quietSource = async (harness: Harness) => {
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [{ playerId: 'p1', level: 1 }])
        yield* seedRoom(harness, 'r2', 'n2', [
          { playerId: 'p8', level: 1 },
          { playerId: 'p9', level: 1 },
          { playerId: 'p10', level: 1 },
        ])
      }),
    )
  }

  it('waits for confirmation before merging a quiet room', async () => {
    const harness = await build({ confirmationCycles: 2 })
    await quietSource(harness)
    // Without any telemetry state no room is confirmed, so no merge runs.
    expect(await harness.run(Date.now())).toBe(0)
    expect(harness.executed).toEqual([])
  })

  it('merges once the room has a stable telemetry state', async () => {
    const harness = await build()
    await quietSource(harness)
    const observedAt = Date.now()
    // The source player's last observation is a few seconds old; the target's
    // players are moving. That is what makes merging the source worthwhile.
    await Effect.runPromise(
      seedTelemetry(harness, 'r1', 'n1', 1, 1, ['p1'], { stateAt: observedAt - 4_000 }),
    )
    await Effect.runPromise(
      seedTelemetry(harness, 'r2', 'n2', 1, 1, ['p8', 'p9', 'p10'], { velocity: 5 }),
    )
    // The cycle runs after seeding: every observation timestamp (including the
    // settle windows recorded on first sight) is already in the past.
    const attempts = await harness.run(Date.now())
    expect(attempts).toBe(1)
    expect(harness.executed[0]).toMatchObject({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      reason: 'player_rebalance',
    })
  })

  it('reports stability per room', async () => {
    const harness = await build({ confirmationCycles: 2 })
    await quietSource(harness)
    await Effect.runPromise(seedTelemetry(harness, 'r1', 'n1', 1, 1, ['p1']))
    await harness.run(Date.now())
    let entries = await harness.stability()
    expect(entries.find((entry) => entry.roomId === 'r1')?.stable).toBe(false)
    // A later revision with an unchanged roster advances the confirmation count.
    await Effect.runPromise(seedTelemetry(harness, 'r1', 'n1', 2, 1, ['p1']))
    await harness.run(Date.now())
    entries = await harness.stability()
    expect(entries.find((entry) => entry.roomId === 'r1')).toMatchObject({ cycles: 2, stable: true })
  })
})

describe('cycle guards', () => {
  it('coalesces overlapping triggers', async () => {
    const harness = await build({}, { executeDelayMs: 100 })
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    // A second cycle that starts while the first is still running is a no-op.
    const [first, second] = await Promise.all([
      harness.run(Date.now()),
      harness.run(Date.now()),
    ])
    expect(Math.max(first, second)).toBe(1)
    expect(Math.min(first, second)).toBe(0)
    expect(harness.executed).toHaveLength(1)
  })

  it('never plans a group larger than the protocol allows', async () => {
    const harness = await build()
    const players = Array.from({ length: 7 }, (_, index) => ({
      playerId: `p${index}`,
      level: index === 0 ? 1 : 2,
    }))
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', players)
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    await harness.run(Date.now())
    for (const input of harness.executed) expect(input.playerIds.length).toBeLessThanOrEqual(7)
  })
})

describe('cycle accounting', () => {
  it('returns zero when there are no rooms', async () => {
    const harness = await build()
    expect(await harness.run(Date.now())).toBe(0)
  })
})

describe('settle windows', () => {
  const COOLDOWN_OPTIONS = {
    planner: { ...OPTIONS.planner, levelChangeCooldownMs: 6_000, joinSettleMs: 6_000 },
  }

  /** One valid mirror snapshot with per-player identities and levels. */
  const snapshotOf = (
    harness: Harness,
    seq: number,
    players: ReadonlyArray<{ playerId: string; level: number; lvSeq?: number }>,
  ): Effect.Effect<void> =>
    harness.telemetry.applySnapshot({
      snapshot: {
        _tag: 'snapshot',
        v: 2,
        seq,
        state: {
          roomId: 'r1' as never,
          udpHost: '1.2.3.4' as never,
          udpPort: 7777,
          occupancy: {
            capacity: ROOM_CAPACITY,
            physicalPlayers: players.length,
            activePlayers: players.length,
            reservedSlots: 0,
            version: seq,
          },
          players: players.map(
            (player) =>
              ({
                playerId: player.playerId as never,
                sessionId: `s-${player.playerId}`,
                lvSeq: player.lvSeq ?? 1,
                status: 'ACTIVE',
                levelId: player.level,
              }) as never,
          ),
          timestamp: Date.now(),
        },
      },
      nodeId: 'n1',
      connectedAt: 1,
      rooms: harness.rooms,
      now: Date.now(),
    })

  /** A mixed room whose two players are observed as a fresh snapshot. */
  const mixedRoom = async (harness: Harness) => {
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [])
        yield* snapshotOf(harness, 1, [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
      }),
    )
  }

  it('holds a freshly observed player for the join settle window', async () => {
    const harness = await build(COOLDOWN_OPTIONS)
    await mixedRoom(harness)
    const now = Date.now()
    // The first observation starts both windows: the player is not movable yet.
    expect(await harness.run(now + 1_000)).toBe(0)
    expect(harness.executed).toEqual([])
  })

  it('releases the player once the join settle window has passed', async () => {
    const harness = await build(COOLDOWN_OPTIONS)
    await mixedRoom(harness)
    // Well past both the 6 s cooldown and the 10 s staleness guard.
    expect(await harness.run(Date.now() + 6_500)).toBe(1)
    expect(harness.executed).toHaveLength(1)
  })

  it('restarts the level-change window when a player changes level', async () => {
    const harness = await build(COOLDOWN_OPTIONS)
    await mixedRoom(harness)
    const firstAt = Date.now() + 6_500
    // A valid later snapshot: p1 moved to level 3, so its lvSeq advances and
    // its level-change window restarts.
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* snapshotOf(harness, 2, [
          { playerId: 'p1', level: 3, lvSeq: 2 },
          { playerId: 'p2', level: 2 },
        ])
        // The applier mirrors accepted observations into the room store; do the
        // same here so the planner sees p1 on its new level.
        yield* harness.rooms.putPlayer({
          playerId: 'p1',
          roomId: 'r1',
          nodeId: 'n1',
          sessionId: 's-p1',
          lvSeq: 2,
          level: 3,
        })
      }),
    )
    const afterLevelChange = Date.now()
    expect(await harness.run(afterLevelChange + 1_000)).toBe(0)
    expect(harness.executed).toEqual([])
    // Once that window has passed the room can be planned again.
    expect(await harness.run(firstAt + 1_000)).toBe(1)
  })
})

describe('target capacity and oscillation guards', () => {
  it('skips a room whose node-reserved seats leave no capacity', async () => {
    const harness = await build()
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [{ playerId: 'q1', level: 1 }])
        yield* harness.rooms.putRoom({
          roomId: 'r2',
          nodeId: 'n2',
          advertisedHost: '1.2.3.4',
          udpPort: 7001,
          isDomainHost: false,
          physicalPlayers: 1,
          reservedSlots: 7,
          version: 2,
        })
        yield* seedRoom(harness, 'r3', 'n3', [])
      }),
    )
    const attempts = await harness.run(Date.now())
    expect(attempts).toBe(1)
    expect(harness.executed[0]).toMatchObject({ sourceRoomId: 'r1', targetRoomId: 'r3' })
  })

  it('falls back to an alternative target when the first attempt is rejected', async () => {
    const executed: ExecuteMoveInput[] = []
    let first = true
    const deps = await Effect.runPromise(
      Effect.gen(function* () {
        const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
        const telemetry = yield* makeTelemetryStore()
        const debugLog = yield* makeDebugLog(200)
        const moves: MovesShape = {
          execute: (input) =>
            Effect.gen(function* () {
              if (first) {
                first = false
                return yield* new CommandError({ message: 'target room is full', code: ResultCode.NO_CAPACITY })
              }
              executed.push(input)
              return {
                kind: 'complete' as const,
                transaction: {
                  moveId: `m-${executed.length}`,
                  playerIds: input.playerIds,
                  sourceRoomId: input.sourceRoomId,
                  targetRoomId: input.targetRoomId,
                  reason: input.reason,
                  status: 'completed' as const,
                  createdAt: Date.now(),
                  participants: [],
                  arrived: input.playerIds,
                  left: input.playerIds,
                  failed: [],
                },
              }
            }),
          active: () => Effect.succeed([]),
          executeManual: () => Effect.succeed({ moves: [] }),
          noteMoveResult: () => Effect.void,
          noteCompleted: () => Effect.void,
          noteDeparted: () => Effect.void,
          get: () => Effect.succeed(undefined),
          list: () => Effect.succeed([]),
          sweep: () => Effect.succeed(0),
        }
        const scheduler = yield* makeMoveScheduler(OPTIONS, { rooms, telemetry, moves, debugLog })
        const seedHarness = { rooms, telemetry, debugLog, executed: [], run: async () => 0, stability: async () => [] }
        yield* seedRoom(seedHarness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* rooms.putRoom({ roomId: 'r2', nodeId: 'n2', advertisedHost: '1.2.3.4', udpPort: 7001, isDomainHost: false, physicalPlayers: 0, version: 1 })
        yield* rooms.putRoom({ roomId: 'r3', nodeId: 'n3', advertisedHost: '1.2.3.4', udpPort: 7002, isDomainHost: false, physicalPlayers: 0, version: 1 })
        return { scheduler }
      }),
    )
    const attempts = await Effect.runPromise(deps.scheduler.runCycle(Date.now()))
    expect(attempts).toBe(2)
    expect(executed).toHaveLength(1)
  })

  it('enforces the remigrate cooldown before moving the same player again', async () => {
    const harness = await build({ planner: { ...OPTIONS.planner, remigrateCooldownMs: 20_000 } })
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    // Read the clock after seeding: player observations use Date.now() and
    // must never look like they arrived in the future.
    const now = Date.now() + 1_000
    expect(await harness.run(now)).toBe(1)
    // The mock store does not apply the move; the scheduler still remembers
    // that p1 moved and must not move it again inside the cooldown.
    expect(await harness.run(now + 1_000)).toBe(0)
    expect(harness.executed).toHaveLength(1)
  })
})

describe('node liveness guards', () => {
  it('does not plan moves for rooms owned by a disconnected node', async () => {
    const harness = await build({}, { connectedNodes: new Set(['n2']) })
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* seedRoom(harness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(harness, 'r2', 'n2', [])
      }),
    )
    expect(await harness.run(Date.now())).toBe(0)
    expect(harness.executed).toEqual([])
  })
})

describe('rejected plan backoff', () => {
  it('backs off a repeatedly rejected plan instead of retrying every cycle', async () => {
    const executed: ExecuteMoveInput[] = []
    const deps = await Effect.runPromise(
      Effect.gen(function* () {
        const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
        const telemetry = yield* makeTelemetryStore()
        const debugLog = yield* makeDebugLog(200)
        const moves: MovesShape = {
          execute: (input) =>
            Effect.gen(function* () {
              executed.push(input)
              return yield* new CommandError({ message: 'bonded peer not included in move', code: ResultCode.CONFLICT })
            }),
          active: () => Effect.succeed([]),
          executeManual: () => Effect.succeed({ moves: [] }),
          noteMoveResult: () => Effect.void,
          noteCompleted: () => Effect.void,
          noteDeparted: () => Effect.void,
          get: () => Effect.succeed(undefined),
          list: () => Effect.succeed([]),
          sweep: () => Effect.succeed(0),
        }
        const scheduler = yield* makeMoveScheduler(OPTIONS, { rooms, telemetry, moves, debugLog })
        const seedHarness = { rooms, telemetry, debugLog, executed: [], run: async () => 0, stability: async () => [] }
        yield* seedRoom(seedHarness, 'r1', 'n1', [
          { playerId: 'p1', level: 1 },
          { playerId: 'p2', level: 2 },
        ])
        yield* seedRoom(seedHarness, 'r2', 'n2', [])
        return { scheduler }
      }),
    )
    const now = Date.now() + 1_000
    expect(await Effect.runPromise(deps.scheduler.runCycle(now))).toBe(1)
    // Immediately afterwards the same rejected plan is inside its backoff.
    expect(await Effect.runPromise(deps.scheduler.runCycle(now + 1_000))).toBe(0)
    expect(executed).toHaveLength(1)
  })
})
