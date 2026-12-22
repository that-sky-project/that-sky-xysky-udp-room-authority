import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { makeAllocation, type AllocationDeps, type AllocationOptions } from '../src/allocation/allocation.js'
import { makeAllocationHolds } from '../src/allocation/holds.js'
import { makeEndpointResolver } from '../src/allocation/endpoint-resolver.js'
import { makeRoomStore } from '../src/domain/room-store.js'
import { makeNodeRegistry } from '../src/node/node-registry.js'
import type { NodeCommandsShape } from '../src/node/node-commands.js'
import { CommandError, type Ack } from '../src/node/pending-commands.js'

const OPTIONS: AllocationOptions = {
  candidateRoomLimit: 64,
  assignmentTtlMs: 30_000,
  maxAttempts: 3,
  requestTimeoutMs: 1_000,
  retryBaseMs: 1,
  retryMaxMs: 10,
  protectedLevels: new Set(),
}

interface Harness {
  readonly deps: AllocationDeps
  readonly sent: Array<{ nodeId: string; command: string; payload: Record<string, unknown> }>
  readonly run: (request: {
    playerId: string
    level?: number
    region?: string
  }) => Promise<{ ok: true; value: unknown } | { ok: false; error: CommandError }>
}

interface HarnessOptions {
  readonly nodes?: number
  readonly playersPerRoom?: number
  readonly level?: number
  readonly leaseMs?: number
  readonly ackCode?: number
  readonly ackData?: Record<string, unknown>
  readonly protectedLevels?: number[]
}

const setup = async (over: HarnessOptions = {}): Promise<Harness> => {
  const sent: Harness['sent'] = []
  const nodeCount = over.nodes ?? 1
  const players = over.playersPerRoom ?? 0

  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
      const nodes = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const holds = yield* makeAllocationHolds({ shadowTtlMs: 5_000 })
      const endpoints = yield* makeEndpointResolver({ timeoutMs: 200, maxConcurrent: 4 })

      for (let index = 0; index < nodeCount; index += 1) {
        const nodeId = `n${index}`
        yield* nodes.register({ nodeId, connectedAt: 1, remoteAddress: '127.0.0.1', protocolVersion: 1 })
        yield* rooms.putRoom({
          roomId: `r${index}`,
          nodeId,
          advertisedHost: '1.2.3.4',
          udpPort: 7777 + index,
          isDomainHost: false,
          physicalPlayers: players,
          version: 1,
        })
        for (let player = 0; player < players; player += 1) {
          yield* rooms.putPlayer({
            playerId: `existing-${index}-${player}`,
            roomId: `r${index}`,
            nodeId,
            ...(over.level === undefined ? {} : { level: over.level }),
          })
        }
      }

      const commands: NodeCommandsShape = {
        send: (input) =>
          Effect.sync(() => {
            sent.push({ nodeId: input.nodeId, command: input.command, payload: { ...input.payload } })
          }).pipe(
            Effect.map(
              (): Ack => ({
                id: 1,
                code: over.ackCode ?? ResultCode.OK,
                ...(over.ackData === undefined
                  ? { data: { expiresAt: Date.now() + (over.leaseMs ?? 20_000) } }
                  : { data: over.ackData }),
              }),
            ),
          ),
        sendOk: () => Effect.die(new Error('not used')),
      }

      return { rooms, nodes, holds, endpoints, commands }
    }),
  )

  const allocation = await Effect.runPromise(
    makeAllocation(
      { ...OPTIONS, ...(over.protectedLevels === undefined ? {} : { protectedLevels: new Set(over.protectedLevels) }) },
      deps,
    ),
  )

  return {
    deps,
    sent,
    run: (request) =>
      Effect.runPromise(
        allocation.allocate(request).pipe(
          Effect.map((value) => ({ ok: true as const, value })),
          Effect.catch((error: CommandError) => Effect.succeed({ ok: false as const, error })),
        ),
      ),
  }
}

describe('placement', () => {
  it('hands a new player a room and a resolved address', async () => {
    const harness = await setup()
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(true)
    if (result.ok) {
      expect(result.value).toMatchObject({ roomId: 'r0', nodeId: 'n0', udpHost: '1.2.3.4' })
    }
  })

  it('asks the node to hold the seat with the room version', async () => {
    const harness = await setup()
    await harness.run({ playerId: 'p1', level: 42 })
    expect(harness.sent).toHaveLength(1)
    expect(harness.sent[0]).toMatchObject({
      nodeId: 'n0',
      command: 'room.reserve',
      payload: { roomId: 'r0', playerId: 'p1', expectedVersion: 1 },
    })
  })

  it('returns the lease the node granted, not a local guess', async () => {
    const lease = Date.now() + 12_345
    const harness = await setup({ ackData: { expiresAt: lease } })
    const result = await harness.run({ playerId: 'p1' })
    expect(result.ok).toBe(true)
    if (result.ok) expect((result.value as { expiresAt: number }).expiresAt).toBe(lease)
  })

  it('hands back the room a player already occupies without reserving', async () => {
    const harness = await setup({ playersPerRoom: 1 })
    const result = await harness.run({ playerId: 'existing-0-0', level: 42 })
    expect(result.ok).toBe(true)
    if (result.ok) expect((result.value as { roomId: string }).roomId).toBe('r0')
    expect(harness.sent).toHaveLength(0)
  })

  it('reuses a confirmed hold instead of taking a second seat', async () => {
    const harness = await setup()
    const first = await harness.run({ playerId: 'p1', level: 42 })
    const second = await harness.run({ playerId: 'p1', level: 42 })
    expect(first.ok).toBe(true)
    expect(second.ok).toBe(true)
    expect(harness.sent).toHaveLength(1)
  })
})

describe('failure paths', () => {
  it('reports no capacity when every room is full', async () => {
    const harness = await setup({ playersPerRoom: 8 })
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.NO_CAPACITY)
  })

  it('reports no capacity when there are no rooms at all', async () => {
    const harness = await setup({ nodes: 0 })
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.NO_CAPACITY)
  })

  it('surfaces a node refusal', async () => {
    const harness = await setup({ ackCode: ResultCode.CONFLICT })
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.CONFLICT)
  })

  it('refuses a lease that is already expired', async () => {
    const harness = await setup({ ackData: { expiresAt: Date.now() - 1_000 } })
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.PROTOCOL_ERROR)
  })

  it('refuses a lease that is missing entirely', async () => {
    const harness = await setup({ ackData: {} })
    const result = await harness.run({ playerId: 'p1', level: 42 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.PROTOCOL_ERROR)
  })

  it('releases the shadow hold after a refusal', async () => {
    const harness = await setup({ ackCode: ResultCode.CONFLICT })
    await harness.run({ playerId: 'p1', level: 42 })
    const held = await Effect.runPromise(harness.deps.holds.get('p1', Date.now()))
    expect(held).toBeUndefined()
  })

  it('rejects an empty player id', async () => {
    const harness = await setup()
    const result = await harness.run({ playerId: '' })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.BAD_REQUEST)
  })

  it('does not retry a permanent refusal on another room', async () => {
    const harness = await setup({ nodes: 2, ackCode: ResultCode.CONFLICT })
    await harness.run({ playerId: 'p1', level: 42 })
    expect(harness.sent).toHaveLength(1)
  })

  it('retries a retryable refusal on another room', async () => {
    const harness = await setup({ nodes: 2, ackCode: ResultCode.NO_CAPACITY })
    await harness.run({ playerId: 'p1', level: 42 })
    expect(harness.sent.length).toBeGreaterThanOrEqual(2)
  })
})

describe('protected levels', () => {
  const PROTECTED = 3905084854

  it('refuses to place an unprotected player into a protected room', async () => {
    const harness = await setup({ level: PROTECTED, playersPerRoom: 1, protectedLevels: [PROTECTED] })
    const result = await harness.run({ playerId: 'p1', level: 7 })
    expect(result.ok).toBe(false)
    if (!result.ok) expect(result.error.code).toBe(ResultCode.NO_CAPACITY)
  })

  it('does not allocate a protected level even with an empty room', async () => {
    const harness = await setup({ protectedLevels: [PROTECTED] })
    const result = await harness.run({ playerId: 'p1', level: PROTECTED })
    expect(result).toMatchObject({ ok: false, error: { code: ResultCode.NO_CAPACITY } })
    expect(harness.sent).toEqual([])
  })

  it('does not reuse a known location in a protected room', async () => {
    const harness = await setup({ level: PROTECTED, playersPerRoom: 1, protectedLevels: [PROTECTED] })
    const result = await harness.run({ playerId: 'existing-0-0' })
    expect(result).toMatchObject({ ok: false, error: { code: ResultCode.NO_CAPACITY } })
    expect(harness.sent).toEqual([])
  })
})

describe('coalescing', () => {
  it('sends one reservation for concurrent requests by the same player', async () => {
    const harness = await setup()
    const [first, second] = await Promise.all([
      harness.run({ playerId: 'p1', level: 42 }),
      harness.run({ playerId: 'p1', level: 42 }),
    ])
    expect(first.ok).toBe(true)
    expect(second.ok).toBe(true)
    expect(harness.sent).toHaveLength(1)
  })

  it('allows different players to reserve independently', async () => {
    const harness = await setup({ nodes: 2 })
    await Promise.all([
      harness.run({ playerId: 'p1', level: 42 }),
      harness.run({ playerId: 'p2', level: 42 }),
    ])
    expect(harness.sent).toHaveLength(2)
  })
})
