import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { createHttpApp, type HttpDeps } from '../src/http/routes.js'
import { makeAuth } from '../src/http/auth.js'
import { makeDebugLog } from '../src/http/debug-log.js'
import { makeMetrics } from '../src/metrics/metrics.js'
import { makeRoomStore } from '../src/domain/room-store.js'
import { makeNodeRegistry } from '../src/node/node-registry.js'
import { makeEndpointResolver } from '../src/allocation/endpoint-resolver.js'
import { makeTelemetryStore } from '../src/domain/telemetry-store.js'
import { reader } from '../src/config/decode.js'
import { Config } from '../src/config/config.js'

const config = (() => {
  const result = reader<Config>(Config, { strictKeys: true })({})
  if (result._tag === 'Failure') throw new Error(result.failure)
  return result.success
})()

const TOKEN = 'test-token'

const build = async (over: { token?: string; shuttingDown?: boolean } = {}) => {
  const token = over.token ?? TOKEN
  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const rooms = yield* makeRoomStore({ maxRooms: 10, staleRoomMs: 600_000 })
      const nodes = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const metrics = yield* makeMetrics()
      const debugLog = yield* makeDebugLog(100)
      const endpoints = yield* makeEndpointResolver({ timeoutMs: 200, maxConcurrent: 4 })
      const telemetry = yield* makeTelemetryStore()
      yield* nodes.register({ nodeId: 'n1', connectedAt: 1, remoteAddress: '127.0.0.1', protocolVersion: 1 })
      yield* rooms.putRoom({
        roomId: 'r1',
        nodeId: 'n1',
        advertisedHost: '1.2.3.4',
        udpPort: 7777,
        isDomainHost: false,
        physicalPlayers: 1,
        version: 1,
      })
      yield* rooms.putPlayer({ playerId: 'p1', roomId: 'r1', nodeId: 'n1', level: 42 })
      return { rooms, nodes, metrics, debugLog, endpoints, telemetry }
    }),
  )

  const httpDeps: HttpDeps = {
    config: { ...config, http: { ...config.http, apiToken: token } },
    auth: makeAuth({ token }),
    allocation: {
      allocate: () =>
        Effect.succeed({
          roomId: 'r1',
          nodeId: 'n1',
          udpHost: '1.2.3.4' as never,
          udpPort: 7777 as never,
          expiresAt: Date.now() + 20_000,
        }),
    },
    rooms: deps.rooms,
    telemetry: deps.telemetry,
    nodes: deps.nodes,
    metrics: deps.metrics,
    endpoints: deps.endpoints,
    debugLog: deps.debugLog,
    moves: {} as never,
    isShuttingDown: () => over.shuttingDown ?? false,
  }

  return { app: createHttpApp(httpDeps), deps }
}

const authed = (init: RequestInit = {}): RequestInit => ({
  ...init,
  headers: { ...(init.headers ?? {}), authorization: `Bearer ${TOKEN}` },
})

describe('authentication', () => {
  const protectedRoutes: ReadonlyArray<[string, RequestInit?]> = [
    ['/healthz'],
    ['/metrics'],
    ['/debug/logs'],
    ['/debug/cluster'],
    ['/players/p1/room'],
    ['/allocate', { method: 'POST', body: '{"playerId":"p1"}' }],
    ['/players/rooms', { method: 'POST', body: '{"playerIds":["p1"]}' }],
  ]

  for (const [path, init] of protectedRoutes) {
    it(`refuses ${path} without a token`, async () => {
      const { app } = await build()
      const response = await app.request(path, init ?? {})
      expect(response.status).toBe(401)
      const body = (await response.json()) as { code: number }
      expect(body.code).toBe(ResultCode.UNAUTHORIZED)
    })
  }

  it('accepts a bearer token', async () => {
    const { app } = await build()
    const response = await app.request('/healthz', authed())
    expect(response.status).toBe(200)
  })

  it('accepts the dedicated token header', async () => {
    const { app } = await build()
    const response = await app.request('/healthz', { headers: { 'x-api-token': TOKEN } })
    expect(response.status).toBe(200)
  })

  it('refuses a wrong token', async () => {
    const { app } = await build()
    const response = await app.request('/healthz', { headers: { authorization: 'Bearer nope' } })
    expect(response.status).toBe(401)
  })

  it('never echoes the supplied token in the error', async () => {
    const { app } = await build()
    const response = await app.request('/healthz', { headers: { authorization: 'Bearer secret-guess' } })
    const text = await response.text()
    expect(text).not.toContain('secret-guess')
  })

  it('refuses an unknown route before revealing whether it exists', async () => {
    const { app } = await build()
    const response = await app.request('/nope')
    expect(response.status).toBe(401)
  })

  it('reports 503 while shutting down', async () => {
    const { app } = await build({ shuttingDown: true })
    const response = await app.request('/healthz', authed())
    expect(response.status).toBe(503)
    expect((await response.json() as { code: number }).code).toBe(ResultCode.NODE_UNAVAILABLE)
  })
})

describe('health and metrics', () => {
  it('reports node and room counts', async () => {
    const { app } = await build()
    const body = (await (await app.request('/healthz', authed())).json()) as {
      data: { status: string; nodes: { total: number; healthy: number }; rooms: number }
    }
    expect(body.data.status).toBe('ok')
    expect(body.data.nodes).toEqual({ total: 1, healthy: 1 })
    expect(body.data.rooms).toBe(1)
  })

  it('renders Prometheus text', async () => {
    const { app } = await build()
    const response = await app.request('/metrics', authed())
    expect(response.headers.get('content-type')).toContain('text/plain')
    const text = await response.text()
    expect(text).toContain('# TYPE qwd_rooms gauge')
    expect(text).toContain('qwd_rooms 1')
  })
})

describe('player lookup', () => {
  it('returns the room a player occupies', async () => {
    const { app } = await build()
    const body = (await (await app.request('/players/p1/room', authed())).json()) as {
      data: { roomId: string; udp: { host: string; port: number }; level: number; capacity: number }
    }
    expect(body.data.roomId).toBe('r1')
    expect(body.data.udp).toEqual({ host: '1.2.3.4', port: 7777 })
    expect(body.data.level).toBe(42)
    expect(body.data.capacity).toBe(8)
  })

  it('answers 404 for an unknown player', async () => {
    const { app } = await build()
    const response = await app.request('/players/ghost/room', authed())
    expect(response.status).toBe(404)
  })

  it('answers a batch with null for unknown players', async () => {
    const { app } = await build()
    const response = await app.request(
      '/players/rooms',
      authed({
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerIds: ['p1', 'ghost'] }),
      }),
    )
    const body = (await response.json()) as { data: { rooms: Record<string, unknown> } }
    expect(body.data.rooms['p1']).toMatchObject({ roomId: 'r1' })
    expect(body.data.rooms['ghost']).toBeNull()
  })

  it('refuses an empty batch', async () => {
    const { app } = await build()
    const response = await app.request(
      '/players/rooms',
      authed({
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerIds: [] }),
      }),
    )
    expect(response.status).toBe(400)
  })
})

describe('allocation', () => {
  it('answers 200 with a code body', async () => {
    const { app } = await build()
    const response = await app.request(
      '/allocate',
      authed({
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerId: 'p1', level: 42 }),
      }),
    )
    expect(response.status).toBe(200)
    const body = (await response.json()) as { code: number; data: { roomId: string } }
    expect(body.code).toBe(ResultCode.OK)
    expect(body.data.roomId).toBe('r1')
  })

  it('rejects an unknown field so a client typo is visible', async () => {
    const { app } = await build()
    const response = await app.request(
      '/allocate',
      authed({
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerId: 'p1', levle: 42 }),
      }),
    )
    const body = (await response.json()) as { code: number }
    expect(body.code).toBe(ResultCode.BAD_REQUEST)
  })

  it('rejects malformed JSON', async () => {
    const { app } = await build()
    const response = await app.request(
      '/allocate',
      authed({ method: 'POST', headers: { 'content-type': 'application/json' }, body: '{' }),
    )
    const body = (await response.json()) as { code: number }
    expect(body.code).toBe(ResultCode.BAD_REQUEST)
  })

  it('rejects an oversized body', async () => {
    const { app } = await build()
    const big = JSON.stringify({ playerId: 'p1', region: 'x'.repeat(300 * 1024) })
    const response = await app.request(
      '/allocate',
      authed({ method: 'POST', headers: { 'content-type': 'application/json' }, body: big }),
    )
    expect(response.status).toBe(413)
  })
})

describe('debug surface', () => {
  it('lists recorded events', async () => {
    const { app, deps } = await build()
    await Effect.runPromise(
      deps.debugLog.record({
        category: 'allocation',
        event: 'allocation.assigned',
        message: 'p1 -> r1',
        roomId: 'r1',
        playerIds: ['p1'],
      }),
    )
    const body = (await (await app.request('/debug/logs', authed())).json()) as {
      data: { entries: Array<{ event: string }>; nextSince: number }
    }
    expect(body.data.entries.map((entry) => entry.event)).toEqual(['allocation.assigned'])
    expect(body.data.nextSince).toBe(1)
  })

  it('summarises the cluster', async () => {
    const { app } = await build()
    const body = (await (await app.request('/debug/cluster?summary=1', authed())).json()) as {
      data: { summary: { totalRooms: number; totalPlayers: number } }
    }
    expect(body.data.summary).toEqual({ totalRooms: 1, occupiedRooms: 1, totalPlayers: 1 })
  })

  it('lists rooms and their players', async () => {
    const { app } = await build()
    const body = (await (await app.request('/debug/cluster', authed())).json()) as {
      data: { nodes: Array<{ nodeId: string; rooms: Array<{ roomId: string; players: unknown[] }> }> }
    }
    const node = body.data.nodes[0]
    expect(node?.nodeId).toBe('n1')
    expect(node?.rooms[0]?.roomId).toBe('r1')
    expect(node?.rooms[0]?.players).toHaveLength(1)
  })

  it('answers 404 for an unknown route', async () => {
    const { app } = await build()
    const response = await app.request('/nothing-here', authed())
    expect(response.status).toBe(404)
  })
})
