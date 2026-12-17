import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'

/**
 * Room occupancy as the manager sees it.
 *
 * A room snapshot reports one number: how many players a node has physically
 * admitted. That number is *not* the whole truth, because two kinds of promise
 * are outstanding:
 *
 *   - an allocation hold: a player has been told to join and has not arrived
 *   - a move reservation: a migration has claimed slots that have not landed
 *
 * The previous implementation recomputed "effective players" independently in
 * the allocator, the planner and the move executor, and those three formulas
 * disagreed about rounding. Every reader now calls one function, so the
 * allocator can never hand out a slot the planner believes is taken.
 */

/** A promise that occupies a slot without being a physical player yet. */
export interface OutstandingHold {
  readonly roomId: string
  readonly playerId: string
  /** The level this holder is expected to bring, when known. */
  readonly levelId?: number | undefined
  /** When the promise lapses. */
  readonly expiresAt: number
}

export interface OccupancyInput {
  /** Players a node reports as physically present. */
  readonly physicalPlayers: number
  /**
   * Seats a node itself reports as reserved (move prepares and allocation
   * leases it has not yet admitted). Local holds cover the same promises while
   * they are in flight, so the two counts are folded once, not summed.
   */
  readonly reservedSlots?: number | undefined
  /** Holds promised for this room. */
  readonly holds: readonly OutstandingHold[]
  readonly now: number
}

export interface Occupancy {
  /** Physical players; never above capacity. */
  readonly physical: number
  /** Holds that have not lapsed. */
  readonly reserved: number
  /**
   * Slots a new request may still use. This is the only number an allocator or
   * planner should compare against.
   */
  readonly available: number
  /** Physical plus reserved, clamped to capacity. */
  readonly effective: number
  /** Level ids present physically or expected from a hold. */
  readonly levels: ReadonlySet<number>
  /** Occupants whose level is unknown (no telemetry yet). */
  readonly unknownLevels: number
}

/**
 * Fold physical occupancy and outstanding holds into one view.
 *
 * A hold that has lapsed contributes nothing: expiry is evaluated at read time
 * rather than at write time, so a stopped timer can never keep a slot pinned.
 * Duplicate holds for the same player count once, because a player occupies one
 * seat no matter how many promises were made about them.
 */
export const occupancyOf = (input: OccupancyInput): Occupancy => {
  const physical = clampToCapacity(input.physicalPlayers)
  const nodeReserved = clampToCapacity(input.reservedSlots ?? 0)
  const seenPlayers = new Set<string>()
  const levels = new Set<number>()
  let unknownLevels = 0
  let holdReserved = 0

  for (const hold of input.holds) {
    if (hold.expiresAt <= input.now) continue
    if (seenPlayers.has(hold.playerId)) continue
    // A hold for somebody already physically inside the room is a bookkeeping
    // leftover, not an extra seat.
    seenPlayers.add(hold.playerId)
    holdReserved += 1
    if (hold.levelId === undefined) unknownLevels += 1
    else levels.add(hold.levelId)
  }

  // A confirmed local hold and the node's reservation describe the same seat.
  // Taking the larger of the two keeps a shadow hold visible without counting
  // a confirmed hold twice.
  const reserved = Math.min(ROOM_CAPACITY, Math.max(nodeReserved, holdReserved))
  const effective = Math.min(ROOM_CAPACITY, physical + reserved)
  return {
    physical,
    reserved: Math.max(0, effective - physical),
    available: Math.max(0, ROOM_CAPACITY - effective),
    effective,
    levels,
    unknownLevels,
  }
}

const clampToCapacity = (value: number): number =>
  Number.isFinite(value) ? Math.max(0, Math.min(ROOM_CAPACITY, Math.trunc(value))) : 0

/**
 * Add the levels a room's physical occupants are known to be on.
 *
 * Telemetry and holds are collected by different components, so this merges
 * them into the single composition a policy decision needs.
 */
export const withPhysicalLevels = (
  occupancy: Occupancy,
  physicalLevels: ReadonlySet<number>,
  physicalUnknown: number,
): Occupancy => {
  const levels = new Set(occupancy.levels)
  for (const level of physicalLevels) levels.add(level)
  return { ...occupancy, levels, unknownLevels: occupancy.unknownLevels + physicalUnknown }
}

export { ROOM_CAPACITY }
