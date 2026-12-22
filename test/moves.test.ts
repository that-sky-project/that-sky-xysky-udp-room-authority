import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { makeMoves, nextMoveId, type MovesShape } from '../src/move/moves.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'
import { makeNodeRegistry, type NodeRegistryShape } from '../src/node/node-registry.js'
import { makeNodeWriters } from '../src/node/node-commands.js'
import { makeEndpointResolver } from '../src/allocation/endpoint-resolver.js'
import { makeDebugLog, type DebugLogShape } from '../src/http/debug-log.js'
import { makeMetrics } from '../src/metrics/metrics.js'
import type { NodeCommandsShape } from '../src/node/node-commands.js'
import type { Ack } from '../src/node/pending-commands.js'

const OPTIONS = { reservationTtlMs: 30_000, prepareTimeoutMs: 500, arrivalTimeoutMs: 1_000 }

interface Harness {
  readonly moves: MovesShape
  readonly rooms: RoomStoreShape
  readonly nodes: NodeRegistryShape
  readonly debugLog: DebugLogShape
  readonly sent: Array<{ nodeId: string; command: string; payload: Record<string, unknown> }>
  readonly execute: (input: {
    sourceRoomId: string
    targetRoomId: string
    playerIds: string[]
  }) => Promise<{ ok: boolean; outcome?: unknown; code?: number }>
}

interface HarnessOptions {
  readonly ackCode?: number
  readonly prepareCode?: number
  readonly commitCode?: number
  readonly commitDetails?: Pick<Ack, 'message' | 'data'>
  readonly moveOptions?: Partial<typeof OPTIONS>
}

const build = async (over: HarnessOptions = {}): Promise<Harness> => {
  const sent: Harness['sent'] = []
  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
      const nodes = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const endpoints = yield* makeEndpointResolver({ timeoutMs: 200, maxConcurrent: 4 })
      const debugLog = yield* makeDebugLog(500)
      const metrics = yield* makeMetrics()
      yield* makeNodeWriters()

      for (const [index, nodeId] of ['n1', 'n2'].entries()) {
        yield* nodes.register({ nodeId, connectedAt: 1, remoteAddress: '127.0.0.1', protocolVersion: 1 })
        yield* rooms.putRoom({
          roomId: `r${index + 1}`,
          nodeId,
          advertisedHost: '1.2.3.4',
          udpPort: 7000 + index,
          isDomainHost: false,
          physicalPlayers: 2,
          version: 1,
        })
      }
      yield* rooms.putPlayer({
        playerId: 'p1',
        roomId: 'r1',
        nodeId: 'n1',
        sessionId: 's1',
        lvSeq: 1,
        level: 42,
      })
      yield* rooms.putPlayer({
        playerId: 'p2',
        roomId: 'r1',
        nodeId: 'n1',
        sessionId: 's2',
        lvSeq: 1,
        level: 42,
      })

      const commands: NodeCommandsShape = {
        send: (input) =>
          Effect.sync(() => {
            sent.push({ nodeId: input.nodeId, command: input.command, payload: { ...input.payload } })
          }).pipe(
            Effect.map((): Ack => {
              if (input.command === 'move.prepare') {
                return {
                  id: 1,
                  code: over.prepareCode ?? ResultCode.OK,
                  data: { expiresAt: Date.now() + 20_000, reservationToken: 'tok' },
                }
              }
              if (input.command === 'move.commit') {
                return {
                  id: 2,
                  code: over.commitCode ?? over.ackCode ?? ResultCode.OK,
                  ...over.commitDetails,
                }
              }
              return { id: 3, code: over.ackCode ?? ResultCode.OK, data: {} }
            }),
          ),
        sendOk: () => Effect.die(new Error('not used')),
      }

      const moves = yield* makeMoves({ ...OPTIONS, ...over.moveOptions }, { rooms, nodes, commands, endpoints, debugLog, metrics })
      return { rooms, nodes, moves, debugLog }
    }),
  )

  return {
    moves: deps.moves,
    rooms: deps.rooms,
    nodes: deps.nodes,
    debugLog: deps.debugLog,
    sent,
    execute: (input) =>
      Effect.runPromise(
        deps.moves.execute({ ...input, reason: 'level_isolation' }).pipe(
          Effect.map((outcome) => ({ ok: true as const, outcome })),
          Effect.catch((error: { code: number }) =>
            Effect.succeed({ ok: false as const, code: error.code }),
          ),
        ),
      ),
  }
}

/** Drive a committed move to completion by reporting the arrival and departure facts. */
const complete = async (harness: Harness, moveId: string, playerIds: string[]) => {
  await Effect.runPromise(
    harness.rooms.putPlayer({ playerId: playerIds[0] as never, roomId: 'r2', nodeId: 'n2' }),
  )
  await Effect.runPromise(
    harness.moves.noteCompleted({ moveId, admittedPlayerIds: playerIds }),
  )
  for (const playerId of playerIds) {
    await Effect.runPromise(harness.moves.noteDeparted({ roomId: 'r1', playerId }))
  }
}

describe('prepare and commit', () => {
  it('reserves on the target then commits on the source', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    // Let the round trips run, then resolve the arrival.
    await new Promise((resolve) => setTimeout(resolve, 150))
    const active = await Effect.runPromise(harness.moves.active())
    expect(active).toHaveLength(1)
    const moveId = active[0]?.moveId ?? ''
    await complete(harness, moveId, ['p1'])
    const result = await running
    expect(result.ok).toBe(true)

    const commands = harness.sent.map((entry) => entry.command)
    expect(commands).toEqual(['move.prepare', 'move.commit'])
    expect(harness.sent[0]?.nodeId).toBe('n2')
    expect(harness.sent[1]?.nodeId).toBe('n1')
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.map(({ event }) => event)).toEqual(['move.prepared', 'move.committed', 'move.resolved'])
    for (const { data } of entries) {
      expect(data).toMatchObject({
        moveId, groupSize: 1, sourceRoomId: 'r1', targetRoomId: 'r2',
        roomCountsBefore: {
          source: { physicalPlayers: 2, rosterPlayers: 2, reservedSlots: 0, playersByLevel: [{ levelId: 42, players: 2 }], unknownLevelPlayers: 0 },
          target: { physicalPlayers: 2, rosterPlayers: 0, reservedSlots: 0, playersByLevel: [], unknownLevelPlayers: 0 },
        },
      })
    }
    expect(entries[0]?.data?.['participants']).toEqual([{ playerId: 'p1', levelId: 42, lvSeq: 1 }])
  })

  it('sends every participant identity with the commit', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 150))
    const active = await Effect.runPromise(harness.moves.active())
    await complete(harness, active[0]?.moveId ?? '', ['p1'])
    await running
    const commit = harness.sent.find((entry) => entry.command === 'move.commit')
    expect(commit?.payload['expectedParticipants']).toMatchObject([
      { playerId: 'p1', sessionId: 's1', levelId: 42, lvSeq: 1 },
    ])
  })

  it('fails when the target refuses the reservation', async () => {
    const harness = await build({ prepareCode: ResultCode.NO_CAPACITY })
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.NO_CAPACITY)
    expect(harness.sent.some((entry) => entry.command === 'move.commit')).toBe(false)
  })

  it('fails when the source refuses the commit', async () => {
    const harness = await build({ commitCode: ResultCode.CONFLICT })
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.CONFLICT)
  })

  it('logs source generation differences without logging session identifiers', async () => {
    const harness = await build({
      commitCode: ResultCode.STALE_PLAN,
      commitDetails: { message: 'source participant changed', data: {
        playerId: 'p1',
        expected: { sessionId: '41', levelId: 42, lvSeq: 1 },
        actual: { sessionId: 41, levelId: 7, lvSeq: 2 },
      } },
    })
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result).toEqual({ ok: false, code: ResultCode.STALE_PLAN })
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.at(-1)?.data).toMatchObject({
      code: ResultCode.STALE_PLAN,
      failure: 'source participant changed',
      failureStage: 'source_commit',
      participantChange: {
        playerId: 'p1', sessionChanged: false, expectedLevelId: 42, actualLevelId: 7, expectedLvSeq: 1, actualLvSeq: 2,
      },
    })
    expect(JSON.stringify(entries)).not.toContain('sessionId')
  })

  it('records planned and source-observed levels when a bonded peer blocks a commit', async () => {
    const harness = await build({
      commitCode: ResultCode.CONFLICT,
      commitDetails: { message: 'bonded peer not included in move', data: {
        playerId: 'p1', bondedPeerId: 'p2', bondObserved: {
          player: { levelId: 42, lvSeq: 1 }, peer: { levelId: 42, lvSeq: 1 },
          roomVersion: 9, at: 1_000, affinityAt: 900, affinityByte: 255, observedFrom: 'peer',
        },
      } },
    })
    await Effect.runPromise(harness.rooms.putPlayer({
      playerId: 'p2', roomId: 'r1', nodeId: 'n1', sessionId: 's2', lvSeq: 1, level: 7,
    }))
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result).toEqual({ ok: false, code: ResultCode.CONFLICT })
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.at(-1)?.data).toMatchObject({
      failure: 'bonded peer not included in move',
      bondConflict: {
        playerId: 'p1', bondedPeerId: 'p2',
        sourceAtCommit: {
          player: { levelId: 42, lvSeq: 1 }, peer: { levelId: 42, lvSeq: 1 },
          roomVersion: 9, affinityByte: 255, affinityAgeMs: 100,
        },
        plannedSource: [{ playerId: 'p1', levelId: 42, lvSeq: 1 }, { playerId: 'p2', levelId: 7, lvSeq: 1 }],
        qwdMirrorAtReject: {
          player: { roomId: 'r1', levelId: 42, lvSeq: 1 },
          peer: { roomId: 'r1', levelId: 7, lvSeq: 1 },
        },
      },
    })
    expect(JSON.stringify(entries)).not.toContain('sessionId')
  })

  it('cancels the target hold when the commit fails', async () => {
    const harness = await build({ commitCode: ResultCode.CONFLICT })
    await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(harness.sent.map((entry) => entry.command)).toContain('move.cancel')
  })

  it('refuses a move of a player who is not in the source room', async () => {
    const harness = await build()
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['ghost'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.STALE_PLAN)
  })

  it('refuses a move group larger than the protocol allows', async () => {
    const harness = await build()
    const eight = ['p1', 'p2', 'a', 'b', 'c', 'd', 'e', 'f']
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: eight })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.BAD_REQUEST)
  })

  it('refuses an empty group', async () => {
    const harness = await build()
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: [] })
    expect(result.ok).toBe(false)
  })

  it('refuses an unknown room', async () => {
    const harness = await build()
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'nope', playerIds: ['p1'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.NOT_FOUND)
  })
})

describe('transaction monotonicity', () => {
  it('ignores a duplicate completion', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 150))
    const active = await Effect.runPromise(harness.moves.active())
    const moveId = active[0]?.moveId ?? ''
    await complete(harness, moveId, ['p1'])
    await running

    const before = await Effect.runPromise(harness.moves.get(moveId))
    await Effect.runPromise(harness.moves.noteCompleted({ moveId, admittedPlayerIds: ['p1'] }))
    const after = await Effect.runPromise(harness.moves.get(moveId))
    expect(after?.status).toBe(before?.status)
  })

  it('ignores a late result after the move failed', async () => {
    const harness = await build({ commitCode: ResultCode.CONFLICT })
    await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    const all = await Effect.runPromise(harness.moves.list())
    const moveId = all[0]?.moveId ?? ''
    await Effect.runPromise(
      harness.moves.noteMoveResult({
        moveId,
        phase: 'source_ack',
        accepted: true,
        movedPlayerIds: ['p1'],
        failedPlayerIds: [],
      }),
    )
    const after = await Effect.runPromise(harness.moves.get(moveId))
    expect(after?.status).toBe('failed')
  })

  it('preserves the phase and reason of an early source failure', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 150))
    const active = await Effect.runPromise(harness.moves.active())
    const moveId = active[0]?.moveId ?? ''
    await Effect.runPromise(
      harness.moves.noteMoveResult({
        moveId,
        phase: 'source_ack',
        reason: 'client_move_result_2',
        accepted: false,
        movedPlayerIds: [],
        failedPlayerIds: ['p1'],
      }),
    )
    const outcome = await running
    expect(outcome).toMatchObject({ ok: true, outcome: { kind: 'failed', reason: 'client_move_result_2' } })
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.at(-1)).toMatchObject({
      event: 'move.source_rejected',
      data: { moveId, sourceRejection: { phase: 'source_ack', reason: 'client_move_result_2' }, failed: ['p1'] },
    })
    expect(entries.some(({ event }) => event === 'move.expired')).toBe(false)

    await Effect.runPromise(harness.moves.noteCompleted({ moveId, admittedPlayerIds: ['p1'] }))
    const transaction = await Effect.runPromise(harness.moves.get(moveId))
    expect(transaction).toMatchObject({ status: 'failed', arrived: [] })
    const afterArrival = await Effect.runPromise(harness.debugLog.list({}))
    expect(afterArrival.entries.at(-1)).toMatchObject({
      event: 'move.late_arrival', data: { moveId, admittedPlayerIds: ['p1'] },
    })
  })

  it('fails a move whose deadline passes', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    const outcome = await running
    expect(outcome).toMatchObject({ ok: true, outcome: { kind: 'failed', reason: 'move deadline passed' } })
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.at(-1)).toMatchObject({
      event: 'move.expired',
      data: { failureStage: 'await_arrival', arrived: [], left: [], failed: [] },
    })
  })

  it('expires a prepared move that never commits', async () => {
    const harness = await build()
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 50))
    await Effect.runPromise(harness.moves.sweep(Date.now() + 60_000))
    await running
    const all = await Effect.runPromise(harness.moves.list())
    expect(all.some((transaction) => transaction.status === 'failed')).toBe(true)
  })
})

describe('identities', () => {
  it('generates increasing move ids', () => {
    const first = nextMoveId(1_000)
    const second = nextMoveId(1_001)
    expect(first).not.toBe(second)
    expect(first.startsWith('move-')).toBe(true)
  })
})

describe('target capacity, composition and reservation lifecycle', () => {
  it('rejects a target that filled up after planning with NO_CAPACITY', async () => {
    const harness = await build()
    await Effect.runPromise(
      harness.rooms.putRoom({
        roomId: 'r2',
        nodeId: 'n2',
        advertisedHost: '1.2.3.4',
        udpPort: 7001,
        isDomainHost: false,
        physicalPlayers: 8,
        version: 2,
      }),
    )
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.NO_CAPACITY)
    expect(harness.sent.some((entry) => entry.command === 'move.commit')).toBe(false)
    expect(harness.sent.some((entry) => entry.command === 'move.cancel')).toBe(true)
  })

  it('rejects a target whose level composition changed after planning', async () => {
    const harness = await build()
    await Effect.runPromise(
      harness.rooms.putPlayer({
        playerId: 'other',
        roomId: 'r2',
        nodeId: 'n2',
        sessionId: 'so',
        lvSeq: 1,
        level: 7,
      }),
    )
    const result = await harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.STALE_PLAN)
    expect(harness.sent.some((entry) => entry.command === 'move.commit')).toBe(false)
    const { entries } = await Effect.runPromise(harness.debugLog.list({}))
    expect(entries.at(-1)?.data).toMatchObject({
      failureStage: 'target_revalidate', movingLevelIds: [42], targetLevelIds: [7],
    })
  })

  it('renews the target reservation while waiting for arrival and cancels on expiry', async () => {
    const harness = await build({
      moveOptions: { reservationTtlMs: 300, prepareTimeoutMs: 500, arrivalTimeoutMs: 1_000 },
    })
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 280))
    await running
    const prepares = harness.sent.filter((entry) => entry.command === 'move.prepare')
    expect(prepares.length).toBeGreaterThanOrEqual(2)
    expect(harness.sent.some((entry) => entry.command === 'move.cancel')).toBe(true)
  })
})

describe('terminal hold release outside the execute waiter', () => {
  it('releases the target hold when a failed result settles after commit', async () => {
    const harness = await build({ moveOptions: { reservationTtlMs: 30_000, prepareTimeoutMs: 500, arrivalTimeoutMs: 1_000 } })
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 150))
    const active = await Effect.runPromise(harness.moves.active())
    const moveId = active[0]?.moveId ?? ''
    await Effect.runPromise(
      harness.moves.noteMoveResult({
        moveId,
        phase: 'source_ack',
        accepted: false,
        movedPlayerIds: [],
        failedPlayerIds: ['p1'],
      }),
    )
    const outcome = await running
    expect(outcome.ok).toBe(true)
    expect(harness.sent.filter((entry) => entry.command === 'move.cancel')).toHaveLength(1)
  })

  it('releases the target hold when sweep expires a prepared move', async () => {
    const harness = await build({ moveOptions: { reservationTtlMs: 30_000, prepareTimeoutMs: 500, arrivalTimeoutMs: 1_000 } })
    const running = harness.execute({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    await new Promise((resolve) => setTimeout(resolve, 30))
    await Effect.runPromise(harness.moves.sweep(Date.now() + 60_000))
    await running
    expect(harness.sent.filter((entry) => entry.command === 'move.cancel')).toHaveLength(1)
  })
})
