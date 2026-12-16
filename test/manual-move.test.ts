import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ROOM_CAPACITY, ResultCode } from '@that-sky/qwd-protocol'
import { makeMoves, type MovesShape } from '../src/move/moves.js'
import { makeRoomStore, type RoomStoreShape } from '../src/domain/room-store.js'
import { makeNodeRegistry } from '../src/node/node-registry.js'
import { makeNodeWriters } from '../src/node/node-commands.js'
import { makeEndpointResolver } from '../src/allocation/endpoint-resolver.js'
import { makeDebugLog } from '../src/http/debug-log.js'
import { makeMetrics } from '../src/metrics/metrics.js'
import type { NodeCommandsShape } from '../src/node/node-commands.js'
import type { Ack } from '../src/node/pending-commands.js'

/**
 * Manual migration.
 *
 * An operator asking for a specific move has already made the decision a
 * planner would make, so affinity bonds and level composition must not veto it.
 * What remains is physical: the rooms must exist, the players must be in the
 * source, and the native packet still carries at most seven players.
 */

const OPTIONS = { reservationTtlMs: 30_000, prepareTimeoutMs: 500, arrivalTimeoutMs: 1_000 }

interface Harness {
  readonly rooms: RoomStoreShape
  readonly moves: MovesShape
  readonly sent: Array<{ nodeId: string; command: string; payload: Record<string, unknown> }>
  readonly manual: (input: {
    sourceRoomId: string
    targetRoomId: string
    playerIds: string[]
  }) => Promise<{ ok: true; moves: unknown[] } | { ok: false; code: number; message: string }>
}

const build = async (players: ReadonlyArray<{ playerId: string; level?: number }> = []): Promise<Harness> => {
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
          physicalPlayers: index === 0 ? players.length : 0,
          version: 1,
        })
      }
      for (const [index, player] of players.entries()) {
        yield* rooms.putPlayer({
          playerId: player.playerId,
          roomId: 'r1',
          nodeId: 'n1',
          sessionId: `s${index}`,
          lvSeq: 1,
          ...(player.level === undefined ? {} : { level: player.level }),
        })
      }

      const commands: NodeCommandsShape = {
        send: (input) =>
          Effect.sync(() => {
            sent.push({ nodeId: input.nodeId, command: input.command, payload: { ...input.payload } })
          }).pipe(
            Effect.map((): Ack => {
              if (input.command === 'move.prepare') {
                return {
                  id: 1,
                  code: ResultCode.OK,
                  data: { expiresAt: Date.now() + 20_000, reservationToken: 'tok' },
                }
              }
              return { id: 2, code: ResultCode.OK, data: {} }
            }),
          ),
        sendOk: () => Effect.die(new Error('not used')),
      }

      const moves = yield* makeMoves(OPTIONS, { rooms, nodes, commands, endpoints, debugLog, metrics })
      return { rooms, moves }
    }),
  )

  return {
    rooms: deps.rooms,
    moves: deps.moves,
    sent,
    manual: (input) =>
      Effect.runPromise(
        deps.moves.executeManual(input).pipe(
          Effect.map((value) => ({ ok: true as const, moves: [...value.moves] })),
          Effect.catch((error: { code: number; message: string }) =>
            Effect.succeed({ ok: false as const, code: error.code, message: error.message }),
          ),
        ),
      ),
  }
}

const player = (index: number, level?: number) => ({
  playerId: `p${index}`,
  ...(level === undefined ? {} : { level }),
})

describe('manual move bypasses planner policy', () => {
  it('moves players whose levels differ', async () => {
    const harness = await build([player(1, 42), player(2, 7)])
    const result = await harness.manual({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      playerIds: ['p1', 'p2'],
    })
    expect(result.ok).toBe(true)
    expect(harness.sent.map((entry) => entry.command)).toContain('move.commit')
  })

  it('moves players whose level is not known yet', async () => {
    const harness = await build([player(1, undefined)])
    const result = await harness.manual({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      playerIds: ['p1'],
    })
    expect(result.ok).toBe(true)
    // Identity could not be captured, so the source is told presence only.
    const commit = harness.sent.find((entry) => entry.command === 'move.commit')
    expect(commit?.payload['expectedParticipants']).toBeUndefined()
  })

  it('sends the identity snapshot when it is complete', async () => {
    const harness = await build([player(1, 42)])
    await harness.manual({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    const commit = harness.sent.find((entry) => entry.command === 'move.commit')
    expect(commit?.payload['expectedParticipants']).toEqual([
      { playerId: 'p1', sessionId: 's0', levelId: 42, lvSeq: 1 },
    ])
  })

  it('splits a full room into wire-legal batches', async () => {
    const players = Array.from({ length: ROOM_CAPACITY }, (_, index) => player(index, 42))
    const harness = await build(players)
    const result = await harness.manual({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      playerIds: players.map((entry) => entry.playerId),
    })
    expect(result.ok).toBe(true)
    if (!result.ok) return
    expect(result.moves).toHaveLength(2)

    // Seven per native move is the wire ceiling, so the batches are 7 and 1.
    const commits = harness.sent.filter((entry) => entry.command === 'move.commit')
    expect(commits.map((entry) => (entry.payload['playerIds'] as string[]).length)).toEqual([7, 1])
  })

  it('labels the transaction as manual so the source skips its own policy', async () => {
    const harness = await build([player(1, 42)])
    await harness.manual({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: ['p1'] })
    const commit = harness.sent.find((entry) => entry.command === 'move.commit')
    expect(commit?.payload['reason']).toBe('manual')
  })

  it('refuses a player who is not in the source room', async () => {
    const harness = await build([player(1, 42)])
    const result = await harness.manual({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      playerIds: ['ghost'],
    })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.STALE_PLAN)
  })

  it('refuses an unknown room', async () => {
    const harness = await build([player(1, 42)])
    const result = await harness.manual({
      sourceRoomId: 'nope',
      targetRoomId: 'r2',
      playerIds: ['p1'],
    })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.code).toBe(ResultCode.NOT_FOUND)
  })

  it('refuses an empty or repeated group', async () => {
    const harness = await build([player(1, 42)])
    const empty = await harness.manual({ sourceRoomId: 'r1', targetRoomId: 'r2', playerIds: [] })
    expect(empty.ok).toBe(false)
    const repeated = await harness.manual({
      sourceRoomId: 'r1',
      targetRoomId: 'r2',
      playerIds: ['p1', 'p1'],
    })
    expect(repeated.ok).toBe(false)
  })
})
