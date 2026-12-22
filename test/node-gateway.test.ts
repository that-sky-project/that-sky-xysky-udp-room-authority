import { describe, expect, it, vi } from 'vitest'
import { Effect } from 'effect'
import { makeNodeRegistry, type NodeRegistryShape } from '../src/node/node-registry.js'
import { makeNodeWriters } from '../src/node/node-commands.js'
import { makeAuth } from '../src/http/auth.js'
import { makeDebugLog } from '../src/http/debug-log.js'
import {
  makeNodeGateway,
  parseNodeId,
  parseProtocolVersion,
  type NodeGatewayHandlers,
  type NodeGatewayShape,
  type NodeSession,
} from '../src/node/node-gateway.js'

const TOKEN = 'node-token'

interface Harness {
  readonly gateway: NodeGatewayShape
  readonly registry: NodeRegistryShape
  /** Authorize and open a socket, or throw with the refusal. */
  readonly connect: (input: {
    url: string
    authorization?: string
    handlers?: Partial<NodeGatewayHandlers>
    onSuperseded?: () => void
  }) => Promise<NodeSession>
  readonly authorize: (input: {
    url: string
    authorization?: string
    tokenHeader?: string
  }) => Promise<{ allowed: boolean; status?: number; message?: string; nodeId?: string }>
}

const handlers: NodeGatewayHandlers = {
  onAck: () => Effect.void,
  onInvalid: () => Effect.void,
  onFrame: () => Effect.void,
  onConnect: () => Effect.void,
  onDisconnect: () => Effect.void,
}

const build = async (token = TOKEN): Promise<Harness> => {
  const deps = await Effect.runPromise(
    Effect.gen(function* () {
      const registry = yield* makeNodeRegistry({
        staleMs: 60_000,
        backpressureLimitBytes: 1_000_000,
        circuitOpenMs: 1_000,
        failureThreshold: 5,
      })
      const writers = yield* makeNodeWriters()
      const debugLog = yield* makeDebugLog(100)
      const auth = makeAuth({ token })
      const gateway = yield* makeNodeGateway({ nodes: registry, writers, auth, debugLog })
      return { registry, gateway }
    }),
  )

  const authorize = async (input: { url: string; authorization?: string; tokenHeader?: string }) => {
    const decision = await Effect.runPromise(
      deps.gateway.authorize({
        url: input.url,
        authorization: input.authorization,
        tokenHeader: input.tokenHeader,
        remoteAddress: '10.0.0.1',
      }),
    )
    return {
      allowed: decision.allowed,
      ...(decision.status === undefined ? {} : { status: decision.status }),
      ...(decision.message === undefined ? {} : { message: decision.message }),
      ...(decision.session === undefined ? {} : { nodeId: decision.session.nodeId }),
    }
  }

  return {
    gateway: deps.gateway,
    registry: deps.registry,
    authorize,
    connect: async (input) => {
      const decision = await Effect.runPromise(
        deps.gateway.authorize({
          url: input.url,
          authorization: input.authorization ?? `Bearer ${TOKEN}`,
          tokenHeader: undefined,
          remoteAddress: '10.0.0.1',
        }),
      )
      if (!decision.allowed || decision.session === undefined) {
        throw new Error(`refused: ${decision.status ?? 0} ${decision.message ?? ''}`)
      }
      await Effect.runPromise(
        deps.gateway.open({
          session: decision.session,
          writer: { write: () => Effect.void, bufferedBytes: () => 0 },
          handlers: { ...handlers, ...input.handlers },
          ...(input.onSuperseded === undefined ? {} : { onSuperseded: input.onSuperseded }),
        }),
      )
      return decision.session
    },
  }
}

describe('node id parsing', () => {
  const url = (query: string) => new URL(`ws://manager.local/${query}`)

  it('returns undefined when no id is supplied', () => {
    expect(parseNodeId(url(''))).toBeUndefined()
  })

  it('accepts a well-formed id', () => {
    expect(parseNodeId(url('?node=alpha-1'))).toBe('alpha-1')
  })

  it('reports a malformed id instead of repairing it', () => {
    expect(parseNodeId(url('?node=../../etc'))).toBeNull()
    expect(parseNodeId(url('?node=a%20b'))).toBeNull()
  })

  it('defaults the protocol version', () => {
    expect(parseProtocolVersion(url(''))).toBe(2)
    expect(parseProtocolVersion(url('?v=2'))).toBe(2)
    expect(parseProtocolVersion(url('?v=1'))).toBeUndefined()
    expect(parseProtocolVersion(url('?v=0'))).toBeUndefined()
    expect(parseProtocolVersion(url('?v=abc'))).toBeUndefined()
  })
})

describe('upgrade authorization', () => {
  it('refuses an upgrade with no token', async () => {
    const harness = await build()
    expect(await harness.authorize({ url: 'ws://manager.local/?node=alpha' })).toMatchObject({
      allowed: false,
      status: 401,
    })
  })

  it('refuses an upgrade with a wrong token', async () => {
    const harness = await build()
    const decision = await harness.authorize({
      url: 'ws://manager.local/?node=alpha',
      authorization: 'Bearer wrong',
    })
    expect(decision.allowed).toBe(false)
  })

  it('accepts the token header as well as the bearer form', async () => {
    const harness = await build()
    const decision = await harness.authorize({
      url: 'ws://manager.local/?node=alpha',
      tokenHeader: TOKEN,
    })
    expect(decision.allowed).toBe(true)
  })

  it('refuses a path other than the root', async () => {
    const harness = await build()
    expect(
      await harness.authorize({ url: 'ws://manager.local/other', authorization: `Bearer ${TOKEN}` }),
    ).toMatchObject({ allowed: false, status: 404 })
  })

  it('refuses a malformed node id', async () => {
    const harness = await build()
    expect(
      await harness.authorize({
        url: 'ws://manager.local/?node=bad%20id',
        authorization: `Bearer ${TOKEN}`,
      }),
    ).toMatchObject({ allowed: false, status: 400 })
  })

  it('generates an id when none is supplied', async () => {
    const harness = await build()
    const decision = await harness.authorize({
      url: 'ws://manager.local/',
      authorization: `Bearer ${TOKEN}`,
    })
    expect(decision.allowed).toBe(true)
    expect(decision.nodeId).toMatch(/^connection-\d+$/)
  })
})

describe('session lifecycle', () => {
  it('registers a node on open', async () => {
    const harness = await build()
    const session = await harness.connect({ url: 'ws://manager.local/?node=alpha' })
    expect(session.nodeId).toBe('alpha')
    const health = await Effect.runPromise(harness.registry.node('alpha'))
    expect(health?.connected).toBe(true)
  })

  it('hands off the same id even when both upgrades occur in one millisecond', async () => {
    const harness = await build()
    const now = Date.now()
    const clock = vi.spyOn(Date, 'now').mockReturnValue(now)
    const retired = vi.fn()
    try {
      const first = await harness.connect({ url: 'ws://manager.local/?node=alpha', onSuperseded: retired })
      const second = await harness.connect({ url: 'ws://manager.local/?node=alpha' })
      expect(second.connectedAt).toBeGreaterThan(first.connectedAt)
      expect(retired).toHaveBeenCalledTimes(1)
      expect(harness.gateway.isCurrent(first)).toBe(false)
      expect(await Effect.runPromise(harness.gateway.close(first, 'late close'))).toBe(false)
      expect(await Effect.runPromise(harness.registry.node('alpha'))).toMatchObject({ connectedAt: second.connectedAt })
      expect(harness.gateway.isCurrent(second)).toBe(true)
    } finally {
      clock.mockRestore()
    }
  })

  it('keeps one active session per node id', async () => {
    const harness = await build()
    await harness.connect({ url: 'ws://manager.local/?node=alpha' })
    await harness.connect({ url: 'ws://manager.local/?node=alpha' })
    const sessions = await Effect.runPromise(harness.gateway.sessions())
    expect(sessions).toHaveLength(1)
    expect(sessions[0]?.nodeId).toBe('alpha')
  })

  it('unregisters a node on close', async () => {
    const harness = await build()
    const session = await harness.connect({ url: 'ws://manager.local/?node=alpha' })
    expect(await Effect.runPromise(harness.gateway.close(session, 'socket closed'))).toBe(true)
    expect(await Effect.runPromise(harness.registry.node('alpha'))).toBeUndefined()
  })

  it('ignores a close for an unknown node', async () => {
    const harness = await build()
    const ghost = { nodeId: 'ghost', connectedAt: 1, remoteAddress: '127.0.0.1', protocolVersion: 2 }
    expect(await Effect.runPromise(harness.gateway.close(ghost, 'socket closed'))).toBe(false)
    expect(await Effect.runPromise(harness.gateway.sessions())).toHaveLength(0)
  })

  it('never lets an unauthenticated socket register', async () => {
    const harness = await build()
    const decision = await harness.authorize({
      url: 'ws://manager.local/?node=alpha',
      authorization: 'Bearer nope',
    })
    expect(decision.allowed).toBe(false)
    expect(await Effect.runPromise(harness.registry.node('alpha'))).toBeUndefined()
  })
})
