import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'

/**
 * Room activity.
 *
 * Merging two rooms is only worth doing when the result is better than leaving
 * them apart, and "better" needs a number. This module produces that number from
 * observations a node already reports: how full a room is, how recently its
 * players were seen, whether they are moving, and whether they are near each
 * other.
 *
 * The output is deliberately two values:
 *
 *   - `activity` — how alive the room is; high means leave it alone
 *   - `mergePressure` — how much the room would benefit from being merged into
 *     another; high means it is a candidate source
 *
 * They are not opposites. A full room of idle players has low activity and low
 * pressure: nothing to gain. An almost-empty room of players who left has low
 * activity and high pressure: merge it away.
 */

export interface ActivityWeights {
  readonly occupancy: number
  readonly freshness: number
  readonly movement: number
  readonly social: number
  readonly spatial: number
}

export const DEFAULT_ACTIVITY_WEIGHTS: ActivityWeights = {
  occupancy: 0.2,
  freshness: 0.25,
  movement: 0.2,
  social: 0.15,
  spatial: 0.2,
}

/** One player's observation, reduced to what the model needs. */
export interface ActivityPlayer {
  readonly playerId: string
  /** Level this player is on; bonds only count between same-level players. */
  readonly levelId?: number | undefined
  readonly receivedAt: number
  /** When the node last observed this player's state. */
  readonly stateAt?: number | undefined
  /** Smoothed speed in game units per second. */
  readonly velocity?: number | undefined
  readonly position?: readonly [number, number, number] | undefined
  /** Per-peer affinity in [0,1]. */
  readonly affinity?: Readonly<Record<string, number>> | undefined
}

export interface RoomActivity {
  readonly occupancy: number
  readonly freshness: number
  readonly movement: number
  readonly social: number
  readonly spatial: number
  readonly activity: number
  readonly mergePressure: number
}

const clamp01 = (value: number): number => (Number.isFinite(value) ? Math.max(0, Math.min(1, value)) : 0)

/** Reference speed at which a player counts as fully active. */
const MOVEMENT_REFERENCE = 5

/** How fast a room's freshness decays; roughly the telemetry interval. */
const FRESHNESS_HALF_LIFE_MS = 2_000

/** Length scale for proximity, in game units. */
const DEFAULT_DISTANCE_RADIUS = 30

/** Maximum age of a position for it to count as current. */
const POSITION_FRESH_MS = 5_000

export interface ActivityInput {
  readonly occupancy: number
  readonly players: ReadonlyArray<ActivityPlayer>
  readonly now: number
  readonly distanceRadius?: number | undefined
}

/**
 * Compute the model for one room.
 *
 * With no players every component is zero. That is not a special case for its
 * own sake: an empty room has nothing to observe, and reporting a fabricated
 * freshness would make it look alive.
 */
export const roomActivity = (input: ActivityInput): RoomActivity => {
  const { players, now } = input
  const occupancy = clamp01(input.occupancy / ROOM_CAPACITY)
  if (players.length === 0) {
    return { occupancy, freshness: 0, movement: 0, social: 0, spatial: 0, activity: 0, mergePressure: 0 }
  }

  const freshness = average(players.map((player) => freshnessOf(player, now)))
  const movement = average(players.map((player) => clamp01((player.velocity ?? 0) / MOVEMENT_REFERENCE)))
  const social = averagePairwise(players, (a, b) => affinityBetween(a, b))
  const spatial = averagePairwise(
    players,
    (a, b) => proximity(a, b, now, input.distanceRadius ?? DEFAULT_DISTANCE_RADIUS) ?? 0,
  )

  const weights = DEFAULT_ACTIVITY_WEIGHTS
  const activity =
    freshness *
    (weights.occupancy * occupancy +
      weights.freshness * freshness +
      weights.movement * movement +
      weights.social * social +
      weights.spatial * spatial)

  // A room with nothing in it has no pressure; nothing can be gained by merging.
  const occupied = occupancy > 0 ? 1 : 0
  // Cohesion reduces pressure: a tight group is worth keeping together even in
  // a quiet room, so merging it away would break something that works.
  const cohesion = clamp01(0.5 * social + 0.5 * spatial)
  const mergePressure =
    occupied * ((1 - freshness) * 0.65 + (1 - occupancy) * 0.2 + (1 - activity) * 0.15) * (1 - 0.35 * cohesion)

  return {
    occupancy,
    freshness,
    movement,
    social,
    spatial,
    activity,
    mergePressure: clamp01(mergePressure),
  }
}

/** How recently this player's state was observed, as a decaying weight. */
export const freshnessOf = (player: ActivityPlayer, now: number): number => {
  const observedAt = player.stateAt ?? player.receivedAt
  const age = Math.max(0, now - observedAt)
  return Math.exp((-Math.LN2 * age) / FRESHNESS_HALF_LIFE_MS)
}

/** Symmetric affinity, so a one-sided bond still counts. */
export const affinityBetween = (a: ActivityPlayer, b: ActivityPlayer): number =>
  clamp01(Math.max(a.affinity?.[b.playerId] ?? 0, b.affinity?.[a.playerId] ?? 0))

/** Distance between two players, or `undefined` when it cannot be measured. */
export const distanceBetween = (
  a: ActivityPlayer,
  b: ActivityPlayer,
  now: number,
): number | undefined => {
  if (a.position === undefined || b.position === undefined) return undefined
  if (!isFresh(a, now) || !isFresh(b, now)) return undefined
  return Math.hypot(
    a.position[0] - b.position[0],
    a.position[1] - b.position[1],
    a.position[2] - b.position[2],
  )
}

/** Exponential proximity in [0,1]; `undefined` when it cannot be measured. */
export const proximity = (
  a: ActivityPlayer,
  b: ActivityPlayer,
  now: number,
  radius: number,
): number | undefined => {
  const distance = distanceBetween(a, b, now)
  return distance === undefined ? undefined : Math.exp(-distance / radius)
}

const isFresh = (player: ActivityPlayer, now: number): boolean =>
  now - (player.stateAt ?? player.receivedAt) <= POSITION_FRESH_MS

const average = (values: ReadonlyArray<number>): number =>
  values.length === 0 ? 0 : values.reduce((sum, value) => sum + value, 0) / values.length

const averagePairwise = (
  players: ReadonlyArray<ActivityPlayer>,
  measure: (a: ActivityPlayer, b: ActivityPlayer) => number,
): number => {
  if (players.length < 2) return 0
  let total = 0
  let count = 0
  for (let i = 0; i < players.length; i += 1) {
    for (let j = i + 1; j < players.length; j += 1) {
      const a = players[i]
      const b = players[j]
      if (a === undefined || b === undefined) continue
      // Bond/cohesion only exists between players on the same level. A room
      // can temporarily hold two levels while isolation is pending; an
      // affinity across those levels must not make the room look cohesive or
      // keep a player glued to somebody who lives in another map.
      if (a.levelId !== undefined && b.levelId !== undefined && a.levelId !== b.levelId) continue
      total += measure(a, b)
      count += 1
    }
  }
  return count === 0 ? 0 : total / count
}
