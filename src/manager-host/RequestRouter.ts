import { UdpEndpointResolver, type UdpResolutionScope } from './UdpEndpointResolver.js'
import type { CrossCoordinator } from './CrossCoordinator.js'
import { applyCapacityFacts, readCapacityFacts } from './CapacityFacts.js'
import type { DebugEventInput, DebugEventLog } from './DebugEventLog.js'
import type { NodeRegistry } from './NodeRegistry.js'
import type { PolicyEngine } from './PolicyEngine.js'
import type { ReservationTracker } from './ReservationTracker.js'
import type { RoomCache, RoomLevelFacts } from './RoomCache.js'
import type { Logger } from '../infra/logger/logger.js'
import { asUnixMs, type PlayerId, type RoomId, type UdpHost } from '../types/branded.js'
import type {
  IAllocationReply,
  IAllocationRequest,
  RoomAssignment,
  RoomSnapshot,
  INodeAck
} from '../types/contracts.js'
import { ErrorCode, HermesError, isHermesError } from '../types/errors.js'

export interface RequestRouterOptions {
  nodeStaleMs: number
  assignmentTtlMs: number
  candidateRoomLimit: number
  preferredFillTarget: number
  requestTimeoutMs?: number
  retryBaseMs?: number
  retryMaxMs?: number
  maxAttempts?: number
  endpoints?: UdpEndpointResolver
}

interface AllocationFlight {
  controller: AbortController
  waiters: number
  promise: Promise<IAllocationReply>
}

const EMPTY_LEVEL_FACTS: RoomLevelFacts = {
  levels: new Set<number>(),
  unknown: 0,
  tracked: 0
}

export class RequestRouter {
  private stopped = false
  private readonly flights = new Map<PlayerId, AllocationFlight>()
  private readonly endpoints: UdpEndpointResolver
  private readonly ownsEndpoints: boolean
  private readonly backoff = new Map<RoomId, { failures: number; until: number }>()

  public constructor (
    private readonly rooms: RoomCache,
    private readonly nodes: NodeRegistry,
    private readonly policy: PolicyEngine,
    private readonly reservations: ReservationTracker,
    private readonly coordinator: CrossCoordinator,
    private readonly options: RequestRouterOptions,
    private readonly moveReserved: (roomId: RoomId) => number = () => 0,
    private readonly log?: Logger,
    /** Structured operational history surfaced by GET /debug/logs. */
    private readonly events?: DebugEventLog,
    /** Shared occupancy includes allocation and migration holds exactly once. */
    private readonly effectivePlayersOf?: (room: RoomSnapshot) => number,
    private readonly playerLevelOf?: (playerId: PlayerId) => number | undefined
  ) {
    this.ownsEndpoints = !options.endpoints
    this.endpoints = options.endpoints ?? new UdpEndpointResolver()
  }

  public async allocate (
    request: IAllocationRequest,
    signal?: AbortSignal
  ): Promise<IAllocationReply> {
    try {
      if (this.stopped || signal?.aborted) throw this.cancelled()
      let flight = this.flights.get(request.playerId)
      if (!flight) {
        const controller = new AbortController()
        const timeout = setTimeout(
          () => controller.abort(new HermesError(ErrorCode.NODE_TIMEOUT, 'allocation deadline exceeded')),
          this.options.requestTimeoutMs ?? 10_000
        )
        flight = { controller, waiters: 0, promise: undefined as unknown as Promise<IAllocationReply> }
        const current = flight
        this.flights.set(request.playerId, current)
        current.promise = this.requestRoom(request, controller.signal).finally(() => {
          clearTimeout(timeout)
          if (this.flights.get(request.playerId) === current) this.flights.delete(request.playerId)
        })
      }
      return await this.waitFor(flight, signal)
    } catch (error) {
      if (isHermesError(error)) {
        return {
          code: error.code,
          data: { message: error.message, details: error.details }
        }
      }
      return {
        code: ErrorCode.INTERNAL,
        data: {
          message: error instanceof Error ? error.message : String(error)
        }
      }
    }
  }

  public stop(): void {
    if (this.stopped) return
    this.stopped = true
    for (const flight of this.flights.values()) flight.controller.abort(this.cancelled())
    if (this.ownsEndpoints) this.endpoints.stop()
    this.backoff.clear()
  }

  private async requestRoom (
    request: IAllocationRequest,
    signal?: AbortSignal,
    scope: UdpResolutionScope = this.endpoints.createScope(signal),
    retries = 0
  ): Promise<IAllocationReply> {
    if (retries >= 3) throw new HermesError(ErrorCode.STALE_PLAN, 'allocation room changed repeatedly during address resolution')
    const playerId = request.playerId
    const level = this.requestLevel(request)
    const trackedFacts = this.rooms.levelFactsByRoom()
    const factsFor = (
      room: RoomSnapshot,
      tracked: Map<RoomId, RoomLevelFacts> = trackedFacts,
      excludeHolder?: PlayerId
    ): RoomLevelFacts => {
      const base = tracked.get(room.roomId)
      const held = this.reservations.levelFacts(room.roomId, excludeHolder)
      const inbound = this.moveReserved(room.roomId)
      if (!base && held.tracked === 0 && inbound === 0) return EMPTY_LEVEL_FACTS
      const levels = new Set<number>(base?.levels ?? [])
      for (const levelId of held.levels) levels.add(levelId)
      return {
        levels,
        unknown: (base?.unknown ?? 0) + held.unknown + inbound,
        tracked: (base?.tracked ?? 0) + held.tracked + inbound
      }
    }
    const knownLocation = this.rooms.getPlayerLocation(playerId)
    const protectedLevel = level !== undefined && this.policy.isProtectedLevel(level)
    if (knownLocation && !protectedLevel) {
      const room = this.rooms.getRoom(knownLocation.roomId)
      if (room) {
        const endpoint = await scope.resolve(room)
        if (this.rooms.getPlayerLocation(playerId)?.roomId !== room.roomId || !this.sameEndpoint(room)) {
          return this.requestRoom(request, signal, scope, retries + 1)
        }
        const udpHost = endpoint.udpHost
        this.log?.info(
          {
            playerId,
            roomId: room.roomId,
            reason: 'known_location',
            players: room.players
          },
          'room allocated'
        )
        this.record({
          category: 'allocation',
          event: 'allocation.known',
          message: `player ${playerId} already belongs to room ${room.roomId}`,
          roomId: room.roomId,
          playerIds: [playerId],
          data: {
            reason: 'known_location',
            players: room.players,
            capacity: room.capacity
          }
        })
        return { code: ErrorCode.OK, data: this.assignmentFor(room, udpHost) }
      }
    }

    const held = this.reservations.confirmedHoldFor(playerId)
    if (held) {
      const room = this.rooms.getRoom(held.roomId)
      if (room) {
        const { udpHost } = await scope.resolve(room)
        if (!this.sameEndpoint(room)) return this.requestRoom(request, signal, scope, retries + 1)
        if (this.reservations.confirmedHoldFor(playerId) === held &&
            this.policy.allowsLevel(level, factsFor(room, trackedFacts, playerId), room)) {
          this.record({
            category: 'allocation', event: 'allocation.reused',
            message: `player ${playerId} reuses acknowledged room ${room.roomId}`,
            roomId: room.roomId, nodeId: room.nodeId, playerIds: [playerId],
            data: { reason: 'acknowledged_reservation', expiresAt: held.expiresAt }
          })
          return { code: ErrorCode.OK, data: this.assignmentFor(room, udpHost, held.expiresAt) }
        }
      }
      this.reservations.release(playerId)
    }

    const nodeHealth = new Map(
      this.nodes
        .listHealthy(this.options.nodeStaleMs)
        .map(node => [node.nodeId as string, node])
    )
    const context = {
      playerId,
      region: request.region,
      level,
      preferences: request.preferences
    }

    const candidates = this.rooms.listCandidateRooms({
      region: request.region,
      preferredFillTarget: this.options.preferredFillTarget,
      limit: this.options.candidateRoomLimit
    })
    for (const [roomId, state] of this.backoff) {
      if (state.until <= Date.now()) this.backoff.delete(roomId)
    }
    let attempts = 0
    let degraded: { room: RoomSnapshot; udpHost: UdpHost; expiresAt: number } | undefined

    while (candidates.length > 0 && attempts < (this.options.maxAttempts ?? 8)) {
      if (signal?.aborted) throw signal.reason ?? this.cancelled()
      const selection = this.policy.selectRoom(
        context,
        candidates,
        nodeHealth,
        room => this.effectivePlayersOf?.(room) ??
          (this.reservations.effectivePlayers(room) + this.moveReserved(room.roomId)),
        factsFor,
        room => (this.backoff.get(room.roomId)?.until ?? 0) <= Date.now()
      )
      if (!selection) break

      const index = candidates.findIndex(
        room => room.roomId === selection.room.roomId
      )
      if (index >= 0) candidates.splice(index, 1)

      if (!this.reservations.tryAcquire(selection.room, playerId, level)) continue

      attempts += 1
      try {
        const { udpHost } = await scope.resolve(selection.room)
        if (!this.sameEndpoint(selection.room)) throw new HermesError(ErrorCode.STALE_PLAN, 'allocation target endpoint changed')
        const current = this.rooms.getRoom(selection.room.roomId) ?? selection.room
        if (this.policy.hasProtectedLevels &&
            !this.policy.allowsLevel(level, factsFor(current, this.rooms.levelFactsByRoom(), playerId), current)) {
          throw new HermesError(ErrorCode.STALE_PLAN, 'allocation target level composition changed')
        }
        if (this.reservations.roomFor(playerId) !== selection.room.roomId) throw new HermesError(ErrorCode.STALE_PLAN, 'allocation hold expired during DNS')
        const connectedAt = this.nodes.getTransport?.(selection.room.nodeId)?.connectedAt
        const ack = await this.withSignal(this.coordinator.reserveRoom(
          selection.room,
          playerId,
          signal
        ), signal)
        if (!this.sameEndpoint(selection.room) || this.nodes.getTransport?.(selection.room.nodeId)?.connectedAt !== connectedAt) {
          throw new HermesError(ErrorCode.STALE_PLAN, 'allocation target changed while reserving')
        }
        this.applyFacts(selection.room, ack)
        if (ack.code !== ErrorCode.OK) {
          throw new HermesError(
            ack.code,
            ack.message ?? 'node rejected room reservation',
            ack.data
          )
        }
        if (protectedLevel && selection.levelTier === 0) {
          const nodeFacts = readCapacityFacts(ack.data)
          const nodeEmpty = nodeFacts !== undefined &&
            nodeFacts.physicalPlayers === 0 &&
            (nodeFacts.reservedSlots ?? 0) <= 1
          if (!nodeEmpty) {
            this.reservations.release(playerId)
            this.record({
              category: 'allocation',
              event: 'allocation.protected_retry',
              message: `protected level ${level} preferred an empty room; node reports room ${selection.room.roomId} not empty`,
              roomId: selection.room.roomId,
              nodeId: selection.room.nodeId,
              playerIds: [playerId],
              data: {
                level,
                physicalPlayers: nodeFacts?.physicalPlayers ?? null,
                reservedSlots: nodeFacts?.reservedSlots ?? null,
                nodeFactsMissing: nodeFacts === undefined
              }
            })
            const fallbackRoom = this.rooms.getRoom(selection.room.roomId) ?? selection.room
            const rawExpiresAt = (ack.data as Record<string, unknown> | undefined)?.expiresAt
            if (degraded === undefined && typeof rawExpiresAt === 'number' &&
                !this.hasProtectedOccupant(fallbackRoom)) {
              degraded = { room: fallbackRoom, udpHost, expiresAt: rawExpiresAt }
            }
            continue
          }
        }
        const data = ack.data as Record<string, unknown> | undefined
        const expiresAt = data?.expiresAt
        if (typeof expiresAt !== 'number' ||
            !this.reservations.acknowledge(playerId, selection.room.roomId, expiresAt)) {
          throw new HermesError(ErrorCode.PROTOCOL_ERROR, 'reservation ACK has no valid unexpired lease', ack.data)
        }
        this.backoff.delete(selection.room.roomId)

        const assignedFacts = factsFor(selection.room)
        this.log?.info(
          {
            playerId,
            roomId: selection.room.roomId,
            reason: 'policy_score',
            score: Math.round(selection.score),
            players: selection.room.players,
            capacity: selection.room.capacity,
            level: context.level ?? null,
            rawLevel: request.level ?? null,
            roomLevels: [...assignedFacts.levels],
            unknownLevelPlayers: assignedFacts.unknown,
            candidates: candidates.length + 1
          },
          'room allocated'
        )
        this.record({
          category: 'allocation',
          event: 'allocation.assigned',
          message: `player ${playerId} -> room ${
            selection.room.roomId
          } (score ${Math.round(selection.score)})`,
          roomId: selection.room.roomId,
          nodeId: selection.room.nodeId,
          playerIds: [playerId],
          data: {
            reason: 'policy_score',
            score: Math.round(selection.score),
            players: selection.room.players,
            capacity: selection.room.capacity,
            level: context.level ?? null,
            rawLevel: request.level ?? null,
            roomLevels: [...assignedFacts.levels],
            unknownLevelPlayers: assignedFacts.unknown,
            candidates: candidates.length + 1
          }
        })
        return {
          code: ErrorCode.OK,
          data: this.assignmentFor(selection.room, udpHost, expiresAt)
        }
      } catch (error) {
        this.reservations.release(playerId)
        if (signal?.aborted) throw signal.reason ?? this.cancelled()
        if (isHermesError(error) && [ErrorCode.NODE_UNAVAILABLE, ErrorCode.NODE_TIMEOUT,
          ErrorCode.NO_CAPACITY, ErrorCode.STALE_PLAN].includes(error.code)) {
          this.deferTarget(selection.room.roomId)
          continue
        }
        throw error
      }
    }

    if (degraded !== undefined && protectedLevel) {
      const room = this.rooms.getRoom(degraded.room.roomId) ?? degraded.room
      if (this.sameEndpoint(degraded.room) && degraded.expiresAt > Date.now() &&
          !this.hasProtectedOccupant(room)) {
        this.record({
          category: 'allocation',
          event: 'allocation.degraded',
          message: `player ${playerId} -> degraded mixed-level room ${room.roomId} (no empty room available)`,
          roomId: room.roomId,
          nodeId: room.nodeId,
          playerIds: [playerId],
          data: { level: level ?? null, rawLevel: request.level ?? null,
            players: room.players, capacity: room.capacity, expiresAt: degraded.expiresAt }
        })
        return {
          code: ErrorCode.OK,
          data: this.assignmentFor(room, degraded.udpHost, degraded.expiresAt)
        }
      }
    }

    this.log?.warn(
      {
        playerId,
        candidates: candidates.length,
        rooms: this.rooms.listRooms().length,
        level: request.level ?? null
      },
      'allocation found no usable room'
    )
    this.record({
      category: 'allocation',
      event: 'allocation.none',
      message: `no usable room for player ${playerId}`,
      playerIds: [playerId],
      data: {
        level: context.level ?? null,
        rawLevel: request.level ?? null,
        candidates: candidates.length,
        rooms: this.rooms.listRooms().length,
        reservations: this.reservations.size()
      }
    })
    throw new HermesError(
      ErrorCode.NO_CAPACITY,
      'no room capacity is currently available'
    )
  }

  private hasProtectedOccupant (room: RoomSnapshot): boolean {
    for (const levelId of this.rooms.levelFactsByRoom().get(room.roomId)?.levels ?? []) {
      if (this.policy.isProtectedLevel(levelId)) return true
    }
    return false
  }
  private requestLevel (request: IAllocationRequest): number | undefined {
    if (request.level !== undefined && request.level > 0) return request.level
    const known = this.rooms.getPlayerLocation(request.playerId)?.level ??
      this.playerLevelOf?.(request.playerId)
    return known !== undefined && known > 0 ? known : undefined
  }

  private cancelled (): HermesError {
    return new HermesError(ErrorCode.NODE_UNAVAILABLE, 'allocation caller cancelled')
  }

  private async waitFor (flight: AllocationFlight, signal?: AbortSignal): Promise<IAllocationReply> {
    flight.waiters += 1
    try {
      return await this.withSignal(flight.promise, signal)
    } finally {
      flight.waiters -= 1
      if (flight.waiters === 0) flight.controller.abort(this.cancelled())
    }
  }

  private async withSignal<T> (promise: Promise<T>, signal?: AbortSignal): Promise<T> {
    if (!signal) return promise
    if (signal.aborted) throw signal.reason ?? this.cancelled()
    let onAbort: () => void = () => {}
    const aborted = new Promise<never>((_resolve, reject) => {
      onAbort = () => reject(signal.reason ?? this.cancelled())
      signal.addEventListener('abort', onAbort, { once: true })
    })
    try {
      return await Promise.race([promise, aborted])
    } finally {
      signal.removeEventListener('abort', onAbort)
    }
  }

  private deferTarget (roomId: RoomId): void {
    const previous = this.backoff.get(roomId)
    const failures = Math.min(16, (previous?.failures ?? 0) + 1)
    const delay = Math.min(this.options.retryMaxMs ?? 30_000,
      (this.options.retryBaseMs ?? 2_000) * 2 ** (failures - 1))
    this.backoff.delete(roomId)
    this.backoff.set(roomId, { failures, until: Date.now() + delay })
    // Bound retained rejection history even in very large room fleets.
    if (this.backoff.size > 4096) this.backoff.delete(this.backoff.keys().next().value!)
  }

  private applyFacts(room: RoomSnapshot, ack: INodeAck): void {
    applyCapacityFacts(this.rooms, room, ack.data)
  }

  private record (event: DebugEventInput): void {
    this.events?.record(event)
  }

  private sameEndpoint (room: RoomSnapshot): boolean {
    const current = this.rooms.getRoom(room.roomId)
    return current !== undefined && current.nodeId === room.nodeId &&
      current.udpHost === room.udpHost && current.udpPort === room.udpPort
  }

  private assignmentFor (
    room: RoomSnapshot,
    udpHost: UdpHost,
    leaseExpiresAt?: number
  ): RoomAssignment {
    const expiresAt = asUnixMs(leaseExpiresAt ?? (Date.now() + this.options.assignmentTtlMs))
    return {
      roomId: room.roomId,
      nodeId: room.nodeId,
      udpHost,
      udpPort: room.udpPort,
      expiresAt
    }
  }
}
