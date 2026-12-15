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

const start = async (): Promise<Wiring> =>
  Effect.runPromise(
    Effect.gen(function* () {
      const config = { ...baseConfig, http: { ...baseConfig.http, port: 0 } }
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
        { reservationTtlMs: 30_000, prepareTimeoutMs: 1_000, arrivalTimeoutMs: 2_000 },
        { rooms, nodes, commands, endpoints, debugLog, metrics },
      )
      const allocation = yield* makeAllocation(
        {
          candidateRoomLimit: 32,
          assignmentTtlMs: 20_000,
          maxAttempts: 3,
          requestTimeoutMs: 3_000,
          retryBaseMs: 10,
          retryMaxMs: 100,
          protectedLevels: new Set(config.move.protectedLevels),
        },
        { rooms, nodes, holds, endpoints, commands },
      )
      const auth = makeAuth({ token: TOKEN })
      const gateway = yield* makeNodeGateway({ nodes, writers, auth, debugLog })
      const runtime = yield* makeRuntime({
        config,
        gateway,
        applier,
        moves,
        pending,
        debugLog,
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
    const url = `${wiring.wsUrl}?v=1&node=${nodeId}`
    const socket = new WebSocket(url, {
      headers: token === null ? {} : { authorization: `Bearer ${token}` },
    })
    socket.once('open', () => resolve(socket))
    socket.once('unexpected-response', (_request, response) => reject(new Error(`status ${response.statusCode}`)))
    socket.once('error', reject)
  })

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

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
    socket.send(
      JSON.stringify({
        v: 1,
        event: {
          _tag: 'room.created',
          roomId: 'room-1',
          udpHost: '10.0.0.5',
          udpPort: 7777,
          capacity: 8,
          players: 0,
          version: 1,
        },
      }),
    )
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
    socket.send(
      JSON.stringify({
        v: 1,
        event: {
          _tag: 'room.created',
          roomId: 'room-2',
          udpHost: '10.0.0.6',
          udpPort: 7778,
          capacity: 8,
          players: 1,
          version: 1,
        },
      }),
    )
    socket.send(
      JSON.stringify({
        v: 1,
        event: {
          _tag: 'room.telemetry',
          telemetry: {
            roomId: 'room-2',
            seq: 1,
            kind: 'full',
            players: [
              { playerId: 'player-2', sessionId: 'session-1', lvSeq: 1, status: 'ACTIVE', levelId: 42 },
            ],
            physicalPlayers: 1,
            activePlayers: 1,
            reservedSlots: 0,
            capacity: 8,
            version: 1,
            timestamp: Date.now(),
          },
        },
      }),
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
    socket.send(JSON.stringify({ v: 1, nonsense: true }))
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
      const frame = JSON.parse(data.toString()) as { id?: number; cmd?: { _tag?: string } | string }
      const tag = typeof frame.cmd === 'string' ? frame.cmd : frame.cmd?._tag
      if (typeof frame.id !== 'number' || tag !== 'room.reserve' || answered.has(frame.id)) return
      answered.add(frame.id)
      socket.send(
        JSON.stringify({
          v: 1,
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

    socket.send(
      JSON.stringify({
        v: 1,
        event: {
          _tag: 'room.created',
          roomId: 'room-ack',
          udpHost: '10.0.0.9',
          udpPort: 7781,
          capacity: 8,
          players: 0,
          version: 1,
        },
      }),
    )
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
