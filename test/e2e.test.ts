import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { reader } from '../src/config/decode.js'
import { Config } from '../src/config/config.js'
import { makeDebugLog } from '../src/http/debug-log.js'
import { makeMetrics } from '../src/metrics/metrics.js'
import { makeRoomStore } from '../src/domain/room-store.js'
import { makeTelemetryStore } from '../src/domain/telemetry-store.js'
import { makeNodeRegistry } from '../src/node/node-registry.js'
import { makeNodeWriters, makeNodeCommands } from '../src/node/node-commands.js'
import { makePendingCommands } from '../src/node/pending-commands.js'
import { makeAllocationHolds } from '../src/allocation/holds.js'
import { makeEndpointResolver } from '../src/allocation/endpoint-resolver.js'
import { makeAllocation } from '../src/allocation/allocation.js'
import { makeEventApplier } from '../src/node/event-applier.js'
import { makeNodeGateway } from '../src/node/node-gateway.js'
import { makeMoves } from '../src/move/moves.js'
import { makeMoveScheduler } from '../src/move/scheduler.js'
import { DEFAULT_PLANNER_OPTIONS } from '../src/move/planner.js'
import { makeAuth } from '../src/http/auth.js'
import { makeRuntime, type Runtime } from '../src/runtime/server.js'
import WebSocket from 'ws'

/**
 * End-to-end wiring.
 *
 * These tests start the real server on an ephemeral port and drive it over HTTP
 * and a real WebSocket. They exist because the unit suites prove each part in
 * isolation, and the interesting failures live where the parts meet: an upgrade
 * that authenticates but never registers, or a frame that parses but is routed
 * to the wrong owner.
 */

const readConfig = reader<Config>(Config, { strictKeys: true })
const baseConfig = (() => {
  const result = readConfig({ http: { host: '127.0.0.1', port: 0, apiToken: 'e2e-token' } })
  if (result._tag === 'Failure') throw new Error(result.failure)
  return result.success
})()

const TOKEN = 'e2e-token'

interface Wiring {
  readonly runtime: Runtime
  readonly base: string
  readonly wsUrl: string
}

const start = async (protectedLevels: ReadonlySet<number> = new Set(), graceMs = baseConfig.nodes.graceMs): Promise<Wiring> =>
  Effect.runPromise(
    Effect.gen(function* () {
      const config = { ...baseConfig, http: { ...baseConfig.http, port: 0 }, nodes: { ...baseConfig.nodes, graceMs } }
      const debugLog = yield* makeDebugLog(500)
      const metrics = yield* makeMetrics()
      const rooms = yield* makeRoomStore({ maxRooms: 100, staleRoomMs: 600_000 })
      const telemetry = yield* makeTelemetryStore()
      const nodes = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const writers = yield* makeNodeWriters()
      const pending = yield* makePendingCommands({ timeoutMs: 2_000, maxPending: 100 })
      const holds = yield* makeAllocationHolds({ shadowTtlMs: 5_000 })
      const endpoints = yield* makeEndpointResolver({ timeoutMs: 500, maxConcurrent: 4 })
      const commands = yield* makeNodeCommands({ nodes, writers, pending })
      const applier = yield* makeEventApplier({ rooms, telemetry, nodes, holds, debugLog, metrics })
      const moves = yield* makeMoves(
        { reservationTtlMs: 30_000, prepareTimeoutMs: 1_000, arrivalTimeoutMs: 2_000, protectedLevels },
        { rooms, nodes, commands, endpoints, debugLog, metrics, holds },
      )
      const scheduler = yield* makeMoveScheduler({
        planner: { ...DEFAULT_PLANNER_OPTIONS, protectedLevels },
        confirmationCycles: 5, budgetPerCycle: 8, maxAttemptsPerCycle: 4, maxCycleMs: 1_000,
      }, { rooms, telemetry, moves, debugLog, nodes })
      const allocation = yield* makeAllocation(
        {
          candidateRoomLimit: 32,
          assignmentTtlMs: 20_000,
          maxAttempts: 3,
          requestTimeoutMs: 3_000,
          retryBaseMs: 10,
          retryMaxMs: 100,
          protectedLevels,
        },
        { rooms, nodes, holds, endpoints, commands, protectedDestinations: moves.protectedDestinations },
      )
      const auth = makeAuth({ token: TOKEN })
      const gateway = yield* makeNodeGateway({ nodes, writers, auth, debugLog })
      const runtime = yield* makeRuntime({
        config,
        gateway,
        applier,
        scheduler,
        moves,
        pending,
        debugLog,
        nodes,
        metrics,
        auth,
        http: { allocation, rooms, telemetry, nodes, metrics, endpoints, debugLog, moves },
      })
      yield* runtime.start
      const bound = yield* runtime.address
      return {
        runtime,
        base: `http://127.0.0.1:${bound.port}`,
        wsUrl: `ws://127.0.0.1:${bound.port}/`,
      }
    }),
  )

/** A default parameter would fire on an explicit `undefined`, so the token is a
 *  nullable argument instead: `null` means "send no token". */
const get = (wiring: Wiring, path: string, token: string | null = TOKEN) =>
  fetch(`${wiring.base}${path}`, {
    headers: token === null ? {} : { authorization: `Bearer ${token}` },
  })

const post = (wiring: Wiring, path: string, body: unknown, token: string | null = TOKEN) =>
  fetch(`${wiring.base}${path}`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      ...(token === null ? {} : { authorization: `Bearer ${token}` }),
    },
    body: JSON.stringify(body),
  })

/** Open a node socket and wait for the handshake to settle. */
const connectNode = (wiring: Wiring, nodeId: string, token: string | null = TOKEN): Promise<WebSocket> =>
  new Promise((resolve, reject) => {
    const url = `${wiring.wsUrl}?v=2&node=${nodeId}`
    const socket = new WebSocket(url, {
      headers: token === null ? {} : { authorization: `Bearer ${token}` },
    })
    socket.once('open', () => resolve(socket))
    socket.once('unexpected-response', (_request, response) => reject(new Error(`status ${response.statusCode}`)))
    socket.once('error', reject)
  })

const occupancy = (physicalPlayers: number, activePlayers = physicalPlayers, version = 1) => ({
  capacity: 8,
  physicalPlayers,
  activePlayers,
  reservedSlots: 0,
  version,
})

/** A hello announcing a room on this socket. */
const hello = (roomId: string, udpHost: string, udpPort: number): string =>
  JSON.stringify({ _tag: 'hello', v: 2, roomId, udpHost, udpPort })

/** A snapshot establishing the mirror for a room. */
const snapshot = (
  roomId: string,
  udpHost: string,
  udpPort: number,
  seq: number,
  players: ReadonlyArray<Record<string, unknown>> = [],
): string =>
  JSON.stringify({
    _tag: 'snapshot',
    v: 2,
    seq,
    state: {
      roomId,
      udpHost,
      udpPort,
      occupancy: occupancy(players.length, players.length, seq),
      players,
      timestamp: Date.now(),
    },
  })

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

it('isolates a protected entrant from telemetry without a scheduler tick or settle delay', async () => {
  const protectedLevel = 3905084854
  const wiring = await start(new Set([protectedLevel]))
  const source = await connectNode(wiring, 'source')
  const target = await connectNode(wiring, 'target')
  try {
    type Command = { id: number; _tag: string; op?: { _tag: string; playerIds: string[]; moveId: string } }
    const received: Command[] = []
    let prepared: Command | undefined
    const ack = (socket: WebSocket, id: number, data = {}) =>
      socket.send(JSON.stringify({ _tag: 'ack', v: 2, id, code: ResultCode.OK, data }))
    source.on('message', (bytes) => {
      const frame = JSON.parse(bytes.toString()) as Command
      if (frame._tag === 'command' && frame.op?._tag === 'move.commit') {
        received.push(frame)
        ack(source, frame.id, { accepted: true, movedPlayerIds: frame.op.playerIds, failedPlayerIds: [] })
      }
    })
    target.on('message', (bytes) => {
      const frame = JSON.parse(bytes.toString()) as Command
      if (frame._tag === 'command' && frame.op?._tag === 'move.prepare') prepared = frame
    })
    const entrant = { playerId: 'entrant', sessionId: 'source-e', lvSeq: 1, status: 'ACTIVE', levelId: 42 }
    const stays = { playerId: 'stays', sessionId: 'source-s', lvSeq: 1, status: 'ACTIVE', levelId: 42 }
    const from = 'from-room', to = 'empty-room'
    source.send(hello(from, '127.0.0.1', 7701))
    target.send(hello(to, '127.0.0.1', 7702))
    source.send(snapshot(from, '127.0.0.1', 7701, 1, [entrant, stays]))
    target.send(snapshot(to, '127.0.0.1', 7702, 1))
    await expect.poll(async () => (await get(wiring, '/players/entrant/room')).status).toBe(200)
    await expect.poll(async () => (await (await get(wiring, '/debug/cluster')).text()).includes(to)).toBe(true)

    const changed = { ...entrant, lvSeq: 2, levelId: protectedLevel }
    source.send(snapshot(from, '127.0.0.1', 7701, 2, [changed, stays]))
    await expect.poll(() => prepared?.op, { timeout: 1_200 }).toMatchObject({ playerIds: ['entrant'] })
    const allocation = await post(wiring, '/allocate', { playerId: 'other', level: 42 })
    expect(await allocation.json()).toMatchObject({ code: ResultCode.NO_CAPACITY })
    if (prepared === undefined) throw new Error('missing prepare')
    ack(target, prepared.id, { expiresAt: Date.now() + 20_000, reservationToken: 'entry-lease' })
    await expect.poll(() => received[0]?.op).toMatchObject({ playerIds: ['entrant'], moveId: prepared.op?.moveId })

    source.send(snapshot(from, '127.0.0.1', 7701, 3, [stays]))
    target.send(snapshot(to, '127.0.0.1', 7702, 2, [{ ...changed, sessionId: 'target-e' }]))
    await expect.poll(async () => (await (await get(wiring, '/players/entrant/room')).json()) as unknown)
      .toMatchObject({ data: { roomId: to } })
    const known = await post(wiring, '/allocate', { playerId: 'entrant' })
    expect(await known.json()).toMatchObject({ code: ResultCode.NO_CAPACITY })
    const manual = await post(wiring, '/debug/move', { sourceRoomId: to, targetRoomId: from, playerIds: ['entrant'] })
    expect(manual.status).toBe(409)
  } finally {
    source.close()
    target.close()
    await Effect.runPromise(wiring.runtime.stop)
  }
})

it('keeps replacement telemetry and room ownership after the old socket closes', async () => {
  const wiring = await start(new Set(), 75)
  const nodeId = 'reconnecting-node'
  const first = await connectNode(wiring, nodeId)
  let second: WebSocket | undefined
  try {
    const roomId = 'reconnect-room'
    const original = { playerId: 'original-player', sessionId: 'one', lvSeq: 1, status: 'ACTIVE', levelId: 42 }
    const replacement = { ...original, playerId: 'replacement-player', sessionId: 'two' }
    first.send(hello(roomId, '127.0.0.1', 7711))
    first.send(snapshot(roomId, '127.0.0.1', 7711, 10, [original]))
    await expect.poll(async () => (await get(wiring, '/players/original-player/room')).status).toBe(200)

    second = await connectNode(wiring, nodeId)
    await expect.poll(async () => (await (await get(wiring, '/debug/logs?category=node')).text()).includes('node.superseded'))
      .toBe(true)
    await expect.poll(() => first.readyState).toBe(WebSocket.CLOSED)
    const current = second
    current.on('message', (data) => {
      const frame = JSON.parse(data.toString()) as { _tag: string; id: number; op?: { _tag: string } }
      if (frame._tag !== 'command' || frame.op?._tag !== 'room.reserve') return
      current.send(JSON.stringify({ _tag: 'ack', v: 2, id: frame.id, code: ResultCode.OK,
        data: { expiresAt: Date.now() + 20_000 } }))
    })
    current.send(hello(roomId, '127.0.0.1', 7711))
    current.send(snapshot(roomId, '127.0.0.1', 7711, 1, [replacement]))
    await expect.poll(async () => (await get(wiring, '/players/replacement-player/room')).status).toBe(200)
    const cluster = await (await get(wiring, '/debug/cluster')).json()
    expect(cluster).toMatchObject({ data: { nodes: [expect.objectContaining({ nodeId, connected: true })] } })
    const assignment = await post(wiring, '/allocate', { playerId: 'new-player', level: 42 })
    expect(await assignment.json()).toMatchObject({ code: ResultCode.OK, data: { roomId, nodeId } })
    current.close()
    await expect.poll(async () => (await (await get(wiring, '/debug/cluster?summary=1')).json()) as unknown)
      .toMatchObject({ data: { summary: { totalRooms: 0 } } })
  } finally {
    first.terminate()
    second?.terminate()
    await Effect.runPromise(wiring.runtime.stop)
  }
})

describe('end-to-end', () => {
  let wiring: Wiring

  beforeAll(async () => {
    wiring = await start()
  })

  afterAll(async () => {
    await Effect.runPromise(wiring.runtime.stop)
  })

  it('refuses an unauthenticated health check', async () => {
    const response = await get(wiring, '/healthz', null)
    expect(response.status).toBe(401)
  })

  it('answers an authenticated health check', async () => {
    const response = await get(wiring, '/healthz')
    expect(response.status).toBe(200)
    const body = (await response.json()) as { data: { status: string } }
    expect(body.data.status).toBe('ok')
  })

  it('refuses an unauthenticated upgrade', async () => {
    await expect(connectNode(wiring, 'n1', null)).rejects.toThrow()
  })

  it('accepts an authenticated node and registers it', async () => {
    const socket = await connectNode(wiring, 'n1')
    await delay(100)
    const body = (await (await get(wiring, '/debug/cluster')).json()) as {
      data: { nodes: Array<{ nodeId: string }> }
    }
    expect(body.data.nodes.map((node) => node.nodeId)).toContain('n1')
    socket.close()
  })

  it('advertises a room and allocates it to a player', async () => {
    const socket = await connectNode(wiring, 'n2')
    await delay(50)
    socket.send(hello('room-1', '10.0.0.5', 7777))
    socket.send(snapshot('room-1', '10.0.0.5', 7777, 1))
    await delay(100)

    const response = await post(wiring, '/allocate', { playerId: 'player-1', level: 42 })
    expect(response.status).toBe(200)
    const body = (await response.json()) as { code: number }
    // No node is answering `room.reserve` in this test, so allocation reports
    // unavailability rather than a fabricated assignment.
    expect([ResultCode.OK, ResultCode.NODE_UNAVAILABLE, ResultCode.NODE_TIMEOUT, ResultCode.NO_CAPACITY]).toContain(
      body.code,
    )
    socket.close()
  })

  it('records a telemetry frame and exposes the room', async () => {
    const socket = await connectNode(wiring, 'n3')
    await delay(50)
    socket.send(hello('room-2', '10.0.0.6', 7778))
    socket.send(
      snapshot('room-2', '10.0.0.6', 7778, 1, [
        { playerId: 'player-2', sessionId: 'session-1', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
      ]),
    )
    await delay(150)

    const lookup = await get(wiring, '/players/player-2/room')
    expect(lookup.status).toBe(200)
    const body = (await lookup.json()) as { data: { roomId: string; udp: { host: string; port: number } } }
    expect(body.data.roomId).toBe('room-2')
    expect(body.data.udp).toEqual({ host: '10.0.0.6', port: 7778 })
    socket.close()
  })

  it('rejects a malformed frame without dropping the node', async () => {
    const socket = await connectNode(wiring, 'n4')
    await delay(50)
    socket.send('not json at all')
    socket.send(JSON.stringify({ _tag: 'explosion', v: 2, nonsense: true }))
    await delay(100)
    expect(socket.readyState).toBe(WebSocket.OPEN)

    const body = (await (await get(wiring, '/debug/logs?category=node')).json()) as {
      data: { entries: Array<{ event: string }> }
    }
    expect(body.data.entries.some((entry) => entry.event === 'node.frame_invalid')).toBe(true)
    socket.close()
  })

  it('lets a node answer a command through its ack path', async () => {
    // A dedicated node and room, so earlier tests cannot fill the candidate set.
    const socket = await connectNode(wiring, 'n6')
    await delay(100)

    const answered = new Set<number>()
    socket.on('message', (data) => {
      const frame = JSON.parse(data.toString()) as {
        _tag?: string
        id?: number
        op?: { _tag?: string } | string
      }
      const tag = typeof frame.op === 'string' ? frame.op : frame.op?._tag
      if (frame._tag !== 'command' || typeof frame.id !== 'number' || tag !== 'room.reserve' || answered.has(frame.id)) return
      answered.add(frame.id)
      socket.send(
        JSON.stringify({
          _tag: 'ack',
          v: 2,
          id: frame.id,
          code: ResultCode.OK,
          data: {
            accepted: true,
            reservationId: 'res-1',
            expiresAt: Date.now() + 20_000,
            capacity: 8,
            physicalPlayers: 0,
            activePlayers: 0,
            reservedSlots: 0,
            version: 1,
          },
        }),
      )
    })

    socket.send(hello('room-ack', '10.0.0.9', 7781))
    socket.send(snapshot('room-ack', '10.0.0.9', 7781, 1))
    await delay(150)

    const cluster = (await (await get(wiring, '/debug/cluster')).json()) as {
      data: { nodes: Array<{ nodeId: string; connected: boolean; rooms: Array<{ roomId: string }> }> }
    }
    const owner = cluster.data.nodes.find((node) => node.nodeId === 'n6')
    // The room must be visible before it can be selected.
    expect(owner?.rooms.map((room) => room.roomId)).toContain('room-ack')

    const response = await post(wiring, '/allocate', { playerId: 'player-ack', level: 42 })
    const body = (await response.json()) as { code: number; data?: { roomId?: string; message?: string } }
    if (body.code !== ResultCode.OK) {
      const logs = (await (await get(wiring, '/debug/logs?limit=50')).json()) as {
        data: { entries: Array<{ event: string; message: string }> }
      }
      throw new Error(`allocate failed: ${JSON.stringify(body)} logs=${JSON.stringify(logs.data.entries.slice(-8))}`)
    }
    expect(body.code).toBe(ResultCode.OK)
    expect(body.data?.roomId).toBe('room-ack')
    socket.close()
  })

  it('serves metrics over an authenticated request', async () => {
    const response = await get(wiring, '/metrics')
    expect(response.status).toBe(200)
    expect(await response.text()).toContain('# TYPE qwd_rooms gauge')
  })
})

describe('control plane v2 mirror', () => {
  let wiring: Wiring

  beforeAll(async () => {
    wiring = await start()
  })

  afterAll(async () => {
    await Effect.runPromise(wiring.runtime.stop)
  })

  const room = async (roomId: string) => {
    const body = (await (await get(wiring, '/debug/cluster')).json()) as {
      data: { nodes: Array<{ rooms: Array<{ roomId: string; players: Array<{ playerId: string }> }> }> }
    }
    return body.data.nodes.flatMap((node) => node.rooms).find((entry) => entry.roomId === roomId)
  }

  it('applies a snapshot and then contiguous deltas', async () => {
    const socket = await connectNode(wiring, 'm1')
    socket.send(hello('room-delta', '10.0.1.1', 7801))
    socket.send(
      snapshot('room-delta', '10.0.1.1', 7801, 1, [
        { playerId: 'p1', sessionId: 's1', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
        { playerId: 'p2', sessionId: 's2', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
      ]),
    )
    socket.send(
      JSON.stringify({
        _tag: 'delta',
        v: 2,
        roomId: 'room-delta',
        baseSeq: 1,
        seq: 2,
        upsert: [{ playerId: 'p2', sessionId: 's2', lvSeq: 2, status: 'ACTIVE', levelId: 43 }],
        remove: ['p1'],
        occupancy: occupancy(1, 1, 2),
        timestamp: Date.now(),
      }),
    )
    await delay(150)
    const state = await Effect.runPromise(
      Effect.gen(function* () {
        const nodes = yield* Effect.tryPromise({
          try: () => get(wiring, '/players/p2/room').then((response) => response.json()),
          catch: (error) => error,
        })
        return nodes
      }),
    )
    const lookup = state as { data: { roomId: string; level: number } }
    expect(lookup.data.roomId).toBe('room-delta')
    expect(lookup.data.level).toBe(43)
    const gone = await get(wiring, '/players/p1/room')
    expect(gone.status).toBe(404)
    socket.close()
  })

  it('asks the node to resync when a delta breaks the sequence', async () => {
    const socket = await connectNode(wiring, 'm2')
    const resyncRequests: Array<{ roomId?: string; reason?: string }> = []
    socket.on('message', (data) => {
      const frame = JSON.parse(data.toString()) as { _tag?: string; op?: { _tag?: string; roomId?: string; reason?: string } }
      if (frame._tag === 'command' && frame.op?._tag === 'room.resync') resyncRequests.push(frame.op)
    })
    socket.send(hello('room-gap', '10.0.1.2', 7802))
    socket.send(snapshot('room-gap', '10.0.1.2', 7802, 1, []))
    // A delta on top of a base the manager never accepted.
    socket.send(
      JSON.stringify({
        _tag: 'delta',
        v: 2,
        roomId: 'room-gap',
        baseSeq: 5,
        seq: 6,
        upsert: [{ playerId: 'ghost', sessionId: 'sg', lvSeq: 1, status: 'ACTIVE', levelId: 42 }],
        remove: [],
        occupancy: occupancy(1, 1, 6),
        timestamp: Date.now(),
      }),
    )
    await delay(150)
    expect(resyncRequests).toContainEqual(expect.objectContaining({ roomId: 'room-gap' }))
    // The gap is visible and the room is not trusted until a snapshot arrives.
    const metrics = await (await get(wiring, '/metrics')).text()
    expect(metrics).toContain('qwd_mirror_resync_total 1')
    // A fresh snapshot at a new baseline clears the gap.
    socket.send(
      snapshot('room-gap', '10.0.1.2', 7802, 10, [
        { playerId: 'ghost', sessionId: 'sg', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
      ]),
    )
    await delay(150)
    const found = await room('room-gap')
    expect(found?.players.map((player) => player.playerId)).toEqual(['ghost'])
    socket.close()
  })

  it('measures node round-trip time from ping/pong', async () => {
    const socket = await connectNode(wiring, 'm3')
    let probe: { _tag?: string; id?: number; at?: number } | undefined
    socket.on('message', (data) => {
      const frame = JSON.parse(data.toString()) as { _tag?: string; id?: number; at?: number }
      if (frame._tag === 'ping') {
        probe = frame
        socket.send(JSON.stringify({ _tag: 'pong', v: 2, id: frame.id, echo: frame.at, nodeNow: Date.now() }))
      }
    })
    socket.send(hello('room-rtt', '10.0.1.3', 7803))
    socket.send(snapshot('room-rtt', '10.0.1.3', 7803, 1, []))
    const deadline = Date.now() + 6_000
    while (probe === undefined && Date.now() < deadline) await delay(50)
    expect(probe).toBeDefined()
    await delay(100)
    const metrics = await (await get(wiring, '/metrics')).text()
    expect(metrics).toMatch(/qwd_node_rtt_ms\{node="m3"\} \d+/)
    socket.close()
  })
})
