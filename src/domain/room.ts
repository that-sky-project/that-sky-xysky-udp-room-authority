import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
import type { ResolvedUdpEndpoint } from '@that-sky/qwd-protocol'

/**
 * A room as the manager believes it to be.
 *
 * Everything here is derived from what a node reported. The manager never
 * invents a player, a level or an endpoint: when a fact is missing the field is
 * `undefined`, and policy code decides what an unknown is worth rather than
 * pretending it is zero.
 */
export interface RoomSnapshot {
  readonly roomId: string
  readonly nodeId: string
  /** The endpoint a node advertised; may be a hostname. */
  readonly advertisedHost: string
  readonly udpPort: number
  /** True when the advertised host is a DNS name that needs resolving. */
  readonly isDomainHost: boolean
  /** Players a node reports as physically present. */
  readonly physicalPlayers: number
  /** Seats the node reports as reserved but not yet physically occupied. */
  readonly reservedSlots: number
  /** Mirror revision this snapshot was built from. */
  readonly version: number
  /**
   * Node connection epoch (the socket's `connectedAt`) this snapshot belongs
   * to. Zero for facts that do not come from a socket.
   */
  readonly epoch: number
  /**
   * Monotonic local counter bumped on every accepted write. Used to detect that
   * a snapshot changed while an asynchronous step (DNS, a node round trip) was
   * in flight, which is cheaper and more reliable than comparing every field.
   */
  readonly revision: number
  /** Last time the manager accepted any fact about this room. */
  readonly updatedAt: number
  /** A node asked to stop receiving players. */
  readonly draining: boolean
  readonly region?: string | undefined
}

/** Where the manager believes one player is. */
export interface PlayerLocation {
  readonly playerId: string
  readonly roomId: string
  readonly nodeId: string
  readonly sessionId?: string | undefined
  readonly lvSeq?: number | undefined
  /** Unknown while the player is between levels. */
  readonly level?: number | undefined
  /** Node-reported: this player currently holds level authority. */
  readonly isHost?: boolean | undefined
  readonly updatedAt: number
  /** Set when a leave was seen; the location lingers briefly for late frames. */
  readonly leavingAt?: number | undefined
}

/**
 * How long a departure remains visible.
 *
 * A leave arrives before the final telemetry frame that still lists the player.
 * Keeping the location briefly lets a late frame be recognised as stale instead
 * of re-inserting someone who has gone.
 */
export const DEPARTURE_GRACE_MS = 5_000

/** True when a location has outlived its departure grace. */
export const isDeparted = (location: PlayerLocation, now: number): boolean =>
  location.leavingAt !== undefined && now - location.leavingAt > DEPARTURE_GRACE_MS

/**
 * An endpoint pinned to a specific revision of a room.
 *
 * An allocator resolves a hostname, which takes time. By the time the address
 * comes back the room may have moved to another node or changed its port. A
 * lease carries the revision it was resolved against so the caller can detect
 * that and start over instead of handing a client a dead address.
 */
export interface EndpointLease {
  readonly roomId: string
  readonly nodeId: string
  readonly revision: number
  readonly endpoint: ResolvedUdpEndpoint
}

/** Did the room change since this lease was taken? */
export const isLeaseCurrent = (lease: EndpointLease, current: RoomSnapshot | undefined): boolean =>
  current !== undefined &&
  current.roomId === lease.roomId &&
  current.nodeId === lease.nodeId &&
  current.revision === lease.revision

/** Reject any capacity the protocol does not permit. */
export const isValidPlayerCount = (value: number): boolean =>
  Number.isSafeInteger(value) && value >= 0 && value <= ROOM_CAPACITY
