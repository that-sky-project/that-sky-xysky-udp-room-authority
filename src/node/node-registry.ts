import { Context, Effect, Layer, Ref } from 'effect'
import { ResultCode } from '@that-sky/qwd-protocol'
import { CommandError } from './pending-commands.js'

/**
 * Node liveness and command admission.
 *
 * The manager must decide, many times per second, whether a node may be sent a
 * command. Four independent conditions can each say no:
 *
 *   - the socket is gone
 *   - the node is draining or its heartbeat has lapsed
 *   - its send buffer is full, so writing would only build a backlog
 *   - its circuit is open after repeated command failures
 *
 * Keeping them separate matters because they recover differently: a heartbeat
 * returns on its own, backpressure clears when the node drains its buffer, and a
 * circuit closes only after the cooldown. Collapsing them into one "healthy"
 * boolean, as the previous implementation did, meant a tripped circuit looked
 * identical to a dead socket in the logs.
 */

export interface NodeHealth {
  readonly nodeId: string
  /** Connection epoch: changes on every accepted socket. */
  readonly connectedAt: number
  readonly remoteAddress: string
  readonly protocolVersion: number
  readonly connected: boolean
  readonly draining: boolean
  /** True when the node advertises a DNS name rather than an address. */
  readonly isDomainNode: boolean
  /** Last time any event was accepted from this node. */
  readonly lastSeenAt: number
  /** Bytes queued in the socket. */
  readonly backpressureBytes: number
  /** Consecutive failed commands, reset by any success. */
  readonly consecutiveFailures: number
  /** When an open circuit becomes usable again, zero when closed. */
  readonly circuitOpenUntil: number
  /** Rooms the node currently owns, as far as the manager knows. */
  readonly roomCount: number
  /** Occupancy the node last reported. */
  readonly load: number
  /** Last measured ping round-trip time, in milliseconds; 0 until measured. */
  readonly rttMs: number
}

export interface NodeRegistryOptions {
  /** A node silent for longer than this is not a command target. */
  readonly staleMs: number
  /** Writing is refused above this socket buffer size. */
  readonly backpressureLimitBytes: number
  /** How long a tripped circuit stays open. */
  readonly circuitOpenMs: number
  /** Consecutive failures that trip a circuit. */
  readonly failureThreshold: number
}

/** Why a node cannot accept a command right now. */
export type AdmissionReason =
  | 'not_connected'
  | 'draining'
  | 'stale'
  | 'backpressure'
  | 'circuit_open'

export interface Admission {
  readonly allowed: boolean
  readonly reason?: AdmissionReason | undefined
}

const ALLOWED: Admission = { allowed: true }

export interface NodeRegistryShape {
  readonly register: (input: {
    readonly nodeId: string
    readonly connectedAt: number
    readonly remoteAddress: string
    readonly protocolVersion: number
  }) => Effect.Effect<NodeHealth>
  readonly unregister: (nodeId: string, connectedAt?: number) => Effect.Effect<NodeHealth | undefined>
  readonly node: (nodeId: string) => Effect.Effect<NodeHealth | undefined>
  readonly nodes: () => Effect.Effect<ReadonlyArray<NodeHealth>>
  /** Nodes that may currently receive commands, newest first. */
  readonly admittable: (now: number) => Effect.Effect<ReadonlyArray<NodeHealth>>
  /** Decide whether one command may be sent right now. */
  readonly admission: (nodeId: string, now: number) => Effect.Effect<Admission>
  /** Turn a refused admission into the error a caller should see. */
  readonly requireCommand: (nodeId: string, now: number, connectedAt?: number) => Effect.Effect<void, CommandError>
  readonly noteEvent: (nodeId: string, facts: {
    readonly load?: number | undefined
    readonly isDomainNode?: boolean | undefined
    readonly draining?: boolean | undefined
  }) => Effect.Effect<void>
  readonly noteBackpressure: (nodeId: string, bytes: number, connectedAt?: number) => Effect.Effect<void>
  readonly noteSuccess: (nodeId: string, connectedAt?: number) => Effect.Effect<void>
  readonly noteFailure: (nodeId: string, now: number, connectedAt?: number) => Effect.Effect<void>
  /** Record the round-trip time measured by a ping/pong exchange. */
  readonly noteRtt: (nodeId: string, rttMs: number, connectedAt?: number) => Effect.Effect<void>
  readonly setRoomCount: (nodeId: string, count: number) => Effect.Effect<void>
  /** Report nodes whose heartbeat lapsed. */
  readonly lapsed: (now: number) => Effect.Effect<ReadonlyArray<string>>
}

export class NodeRegistry extends Context.Service<NodeRegistry, NodeRegistryShape>()('qwd/NodeRegistry') {}

export const makeNodeRegistry = (options: NodeRegistryOptions) =>
  Effect.gen(function* () {
    const ref = yield* Ref.make<ReadonlyMap<string, NodeHealth>>(new Map())

    const update = (nodeId: string, change: (node: NodeHealth) => NodeHealth, connectedAt?: number) =>
      Ref.update(ref, (value) => {
        const current = value.get(nodeId)
        if (current === undefined || (connectedAt !== undefined && current.connectedAt !== connectedAt)) return value
        return new Map(value).set(nodeId, change(current))
      })

    const node: NodeRegistryShape['node'] = (nodeId) => Effect.map(Ref.get(ref), (value) => value.get(nodeId))

    const nodes: NodeRegistryShape['nodes'] = () => Effect.map(Ref.get(ref), (value) => [...value.values()])

    const admittable: NodeRegistryShape['admittable'] = (now) =>
      Effect.map(Ref.get(ref), (value) =>
        [...value.values()].filter((entry) => admit(entry, options, now).allowed),
      )

    const admission: NodeRegistryShape['admission'] = (nodeId, now) =>
      Effect.map(Ref.get(ref), (value) => {
        const entry = value.get(nodeId)
        if (entry === undefined) return { allowed: false, reason: 'not_connected' as const }
        return admit(entry, options, now)
      })

    const requireCommand: NodeRegistryShape['requireCommand'] = (nodeId, now, connectedAt) =>
      Effect.gen(function* () {
        const entry = yield* node(nodeId)
        const verdict = entry === undefined || (connectedAt !== undefined && entry.connectedAt !== connectedAt)
          ? { allowed: false, reason: 'not_connected' as const }
          : admit(entry, options, now)
        if (verdict.allowed) return
        return yield* new CommandError({
          message: `node ${nodeId} cannot accept commands (${verdict.reason})`,
          code: verdict.reason === 'backpressure' ? ResultCode.NODE_UNAVAILABLE : ResultCode.NODE_UNAVAILABLE,
          nodeId,
        })
      })

    const register: NodeRegistryShape['register'] = (input) =>
      Ref.modify(ref, (value: ReadonlyMap<string, NodeHealth>): readonly [NodeHealth, ReadonlyMap<string, NodeHealth>] => {
          const previous = value.get(input.nodeId)
          const next: NodeHealth = {
            nodeId: input.nodeId,
            connectedAt: input.connectedAt,
            remoteAddress: input.remoteAddress,
            protocolVersion: input.protocolVersion,
            connected: true,
            // A reconnect clears every reason the node was unusable before.
            draining: false,
            isDomainNode: false,
            lastSeenAt: Date.now(),
            backpressureBytes: 0,
            consecutiveFailures: 0,
            circuitOpenUntil: 0,
            roomCount: previous?.roomCount ?? 0,
            load: previous?.load ?? 0,
            rttMs: 0,
          }
          return [next, new Map(value).set(input.nodeId, next)]
        })

    const unregister: NodeRegistryShape['unregister'] = (nodeId, connectedAt) =>
      Ref.modify(ref, (value: ReadonlyMap<string, NodeHealth>): readonly [NodeHealth | undefined, ReadonlyMap<string, NodeHealth>] => {
        const current = value.get(nodeId)
        if (current === undefined || (connectedAt !== undefined && current.connectedAt !== connectedAt)) return [undefined, value]
        const next = new Map(value)
        next.delete(nodeId)
        return [current, next]
      })

    const noteEvent: NodeRegistryShape['noteEvent'] = (nodeId, facts) =>
      update(nodeId, (entry) => ({
        ...entry,
        lastSeenAt: Date.now(),
        ...(facts.load !== undefined ? { load: facts.load } : {}),
        ...(facts.isDomainNode !== undefined ? { isDomainNode: facts.isDomainNode } : {}),
        ...(facts.draining !== undefined ? { draining: facts.draining } : {}),
      }))

    const noteBackpressure: NodeRegistryShape['noteBackpressure'] = (nodeId, bytes, connectedAt) =>
      update(nodeId, (entry) => ({
        ...entry,
        backpressureBytes: bytes,
        // Saturated backpressure opens the circuit for the cooldown, so a burst
        // of sends does not turn into one rejected command per message.
        circuitOpenUntil:
          bytes >= options.backpressureLimitBytes
            ? Math.max(entry.circuitOpenUntil, Date.now() + options.circuitOpenMs)
            : entry.circuitOpenUntil,
      }), connectedAt)

    const noteSuccess: NodeRegistryShape['noteSuccess'] = (nodeId, connectedAt) =>
      update(nodeId, (entry) => ({
        ...entry,
        consecutiveFailures: 0,
        circuitOpenUntil: 0,
        lastSeenAt: Date.now(),
      }), connectedAt)

    const noteFailure: NodeRegistryShape['noteFailure'] = (nodeId, now, connectedAt) =>
      update(nodeId, (entry) => {
        const consecutiveFailures = entry.consecutiveFailures + 1
        return {
          ...entry,
          consecutiveFailures,
          circuitOpenUntil:
            consecutiveFailures >= options.failureThreshold
              ? Math.max(entry.circuitOpenUntil, now + options.circuitOpenMs)
              : entry.circuitOpenUntil,
        }
      }, connectedAt)

    const noteRtt: NodeRegistryShape['noteRtt'] = (nodeId, rttMs, connectedAt) =>
      update(nodeId, (entry) => ({ ...entry, rttMs: Math.max(0, rttMs), lastSeenAt: Date.now() }), connectedAt)

    const setRoomCount: NodeRegistryShape['setRoomCount'] = (nodeId, count) =>
      update(nodeId, (entry) => ({ ...entry, roomCount: count }))

    const lapsed: NodeRegistryShape['lapsed'] = (now) =>
      Effect.map(Ref.get(ref), (value) =>
        [...value.values()]
          .filter((entry) => entry.connected && now - entry.lastSeenAt > options.staleMs)
          .map((entry) => entry.nodeId),
      )

    return {
      register,
      unregister,
      node,
      nodes,
      admittable,
      admission,
      requireCommand,
      noteEvent,
      noteBackpressure,
      noteSuccess,
      noteFailure,
      noteRtt,
      setRoomCount,
      lapsed,
    } satisfies NodeRegistryShape
  })

/**
 * The single admission rule.
 *
 * Order matters only for the reported reason: a disconnected node is always
 * reported as disconnected, never as backpressured.
 */
const admit = (entry: NodeHealth, options: NodeRegistryOptions, now: number): Admission => {
  if (!entry.connected) return { allowed: false, reason: 'not_connected' }
  if (entry.draining) return { allowed: false, reason: 'draining' }
  if (entry.circuitOpenUntil > now) return { allowed: false, reason: 'circuit_open' }
  if (entry.backpressureBytes >= options.backpressureLimitBytes) {
    return { allowed: false, reason: 'backpressure' }
  }
  if (now - entry.lastSeenAt > options.staleMs) return { allowed: false, reason: 'stale' }
  return ALLOWED
}

export const nodeRegistryLayer = (options: NodeRegistryOptions) =>
  Layer.effect(NodeRegistry, makeNodeRegistry(options))

export { admit }
