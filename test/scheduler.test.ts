import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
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
  extra: { executeDelayMs?: number } = {},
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
      const scheduler = yield* makeMoveScheduler({ ...OPTIONS, ...over }, { rooms, telemetry, moves, debugLog })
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

/** Feed one accepted telemetry revision so the room has a state and a sequence. */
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
    yield* harness.telemetry.apply({
      telemetry: {
        roomId: roomId as never,
        seq,
        kind: 'full',
        players: players.map(
          (playerId) =>
            ({
              playerId: playerId as never,
              sessionId: `s-${playerId}`,
              lvSeq: 1,
              status: 'ACTIVE',
              levelId: level,
              ...(extra.stateAt === undefined ? {} : { stateAt: extra.stateAt }),
              ...(extra.velocity === undefined ? {} : { velocity: extra.velocity }),
            }) as never,
        ),
        physicalPlayers: players.length,
        activePlayers: players.length,
        reservedSlots: 0,
        capacity: ROOM_CAPACITY,
        version: seq,
        timestamp: Date.now(),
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
    const now = Date.now()
    // The source player's last observation is a few seconds old; the target's
    // players are moving. That is what makes merging the source worthwhile.
    await Effect.runPromise(
      seedTelemetry(harness, 'r1', 'n1', 1, 1, ['p1'], { stateAt: now - 4_000 }),
    )
    await Effect.runPromise(
      seedTelemetry(harness, 'r2', 'n2', 1, 1, ['p8', 'p9', 'p10'], { velocity: 5 }),
    )
    const attempts = await harness.run(now)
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
