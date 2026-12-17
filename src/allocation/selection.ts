import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
import type { Occupancy } from '../domain/occupancy.js'

/**
 * Room selection.
 *
 * Given the rooms that could physically accept a player, choose one. The policy
 * is intentionally a pure function over facts: it takes the candidate rooms,
 * their occupancy and their level composition, and returns a ranked decision.
 * Nothing here performs IO, so the ranking can be tested exhaustively and the
 * allocator cannot accidentally depend on how a room was fetched.
 *
 * Two things outrank everything else:
 *
 *   1. a room holding a *protected* level must not receive anyone else
 *   2. a waiting player should land with their own level rather than create a
 *      mixed room the isolation planner then has to split
 *
 * Only after those are satisfied does fill balance matter.
 */

export interface SelectionCandidate {
  readonly roomId: string
  readonly nodeId: string
  /** Live occupancy including holds. */
  readonly occupancy: Occupancy
  /** Level ids physically present or promised. */
  readonly levels: ReadonlySet<number>
  /** Occupants whose level is unknown. */
  readonly unknownLevels: number
  /** Node load in [0,1] as reported by the node. */
  readonly nodeLoad: number
  /** Same region as the request, when both sides declare one. */
  readonly sameRegion: boolean
  /** Local backoff: this room recently refused an attempt. */
  readonly deferred: boolean
}

export interface SelectionContext {
  /** Level the player reported, when known. */
  readonly level: number | undefined
  /** Levels that quarantine whatever room they are in. */
  readonly protectedLevels: ReadonlySet<number>
}

export interface PolicyWeights {
  /** Fill target: how full a room should be before it is preferred. */
  readonly preferredFillTarget: number
  /** Score penalty per unit of fill distance from the target. */
  readonly fillDistanceWeight: number
  /** Score penalty per free slot left over, encouraging packing. */
  readonly freeSlotWeight: number
  /** Bonus for a room in the player's region. */
  readonly sameRegionBonus: number
  /** Penalty scaled by node load. */
  readonly loadPenaltyWeight: number
  /** Bonus for a room already on the player's level. */
  readonly sameLevelBonus: number
  /** Penalty for a room on a different known level. */
  readonly wrongLevelPenalty: number
  /** Penalty when the player's level is unknown and the room is not empty. */
  readonly unknownLevelPenalty: number
}

export const DEFAULT_WEIGHTS: PolicyWeights = {
  preferredFillTarget: 6,
  fillDistanceWeight: 8,
  freeSlotWeight: 0.5,
  sameRegionBonus: 12,
  loadPenaltyWeight: 10,
  sameLevelBonus: 20,
  wrongLevelPenalty: 80,
  unknownLevelPenalty: 50,
}

/**
 * How acceptable a room is for a player, from best to worst.
 *
 * A tier is checked before any score is computed, so a high-scoring wrong room
 * can never outrank a lower-scoring correct one.
 */
export type LevelTier = 0 | 1 | 2

export interface Decision {
  readonly kind: 'selected'
  readonly roomId: string
  readonly score: number
  readonly tier: LevelTier
}

export type SelectionOutcome =
  | Decision
  | {
      readonly kind: 'none'
      readonly reason: 'no_room' | 'all_full' | 'all_deferred' | 'level_blocked' | 'no_matching_level'
    }

export interface Evaluation {
  readonly candidate: SelectionCandidate
  readonly tier: LevelTier
  readonly score: number
}

const hasProtectedLevel = (
  candidate: SelectionCandidate,
  protectedLevels: ReadonlySet<number>,
): boolean => {
  for (const level of candidate.levels) if (protectedLevels.has(level)) return true
  return false
}

/**
 * Place a room in a tier for this player.
 *
 * - tier 0: the default, no protected complication
 * - tier 1: a protected player joining a room that is empty or already
 *   protected-free and single-level; allowed, but worse than a clean room
 * - `undefined`: this room must not receive this player at all
 */
/**
 * Whether a room's current occupancy can accept a player of `level` without
 * creating a mixed (crossed) room.
 *
 * Only a genuinely empty room accepts any level (including unknown). Otherwise
 * the room must be provably single-level on the player's own level and contain
 * no occupants with unknown levels.
 */
export const occupancyAllowsLevel = (
  occupancy: Occupancy,
  level: number | undefined,
): boolean => {
  const isEmpty =
    occupancy.effective === 0 &&
    occupancy.levels.size === 0 &&
    occupancy.unknownLevels === 0
  if (isEmpty) return true
  if (level === undefined) return false
  if (occupancy.unknownLevels > 0) return false
  return occupancy.levels.size === 1 && occupancy.levels.has(level)
}

export const levelTierOf = (
  candidate: SelectionCandidate,
  context: SelectionContext,
): LevelTier | undefined => {
  const protectedPlayer = context.level !== undefined && context.protectedLevels.has(context.level)
  const roomProtected = hasProtectedLevel(candidate, context.protectedLevels)
  const isEmpty =
    candidate.occupancy.effective === 0 &&
    candidate.levels.size === 0 &&
    candidate.unknownLevels === 0

  if (context.protectedLevels.size > 0) {
    if (protectedPlayer) {
      // A protected player is only ever placed in a room with no protected
      // occupant, and only when the room's composition is fully known: an
      // unknown occupant might be on the protected level.
      if (roomProtected) return undefined
      if (candidate.occupancy.effective === 0) return 0
      if (candidate.unknownLevels > 0) return undefined
      if (candidate.levels.size > 1) return undefined
      return candidate.levels.size > 0 ? 1 : undefined
    }
    // A non-protected player may never enter a room that already holds a
    // protected level, under any circumstances.
    if (roomProtected) return undefined
  }

  // A player without a level can only be placed into a genuinely empty room:
  // anywhere else risks creating a mixed ("crossed") room.
  if (context.level === undefined) return isEmpty ? 0 : undefined
  // A player with a known level only joins an empty room or a room that is
  // provably on that same single level. Mixed rooms, rooms on another level
  // and rooms with unknown occupants are not valid destinations.
  if (isEmpty) return 0
  if (candidate.unknownLevels > 0) return undefined
  if (candidate.levels.size === 1 && candidate.levels.has(context.level)) return 0
  return undefined
}

/** Score a candidate; higher is better. */
export const scoreCandidate = (
  candidate: SelectionCandidate,
  context: SelectionContext,
  weights: PolicyWeights,
): number => {
  const fillAfterJoin = candidate.occupancy.effective + 1
  const fillDistance = Math.abs(weights.preferredFillTarget - fillAfterJoin)
  const freeSlots = ROOM_CAPACITY - candidate.occupancy.effective
  const regionScore = candidate.sameRegion ? weights.sameRegionBonus : 0
  const loadPenalty = candidate.nodeLoad * weights.loadPenaltyWeight
  const levelScore = levelBonus(candidate, context, weights)

  return (
    100 -
    fillDistance * weights.fillDistanceWeight -
    freeSlots * weights.freeSlotWeight +
    regionScore -
    loadPenalty +
    levelScore
  )
}

const levelBonus = (
  candidate: SelectionCandidate,
  context: SelectionContext,
  weights: PolicyWeights,
): number => {
  const { level } = context
  if (level === undefined) {
    // An unknown player should go somewhere empty rather than force a mixed
    // room that the isolation planner will have to undo.
    return candidate.levels.size > 0 ? -weights.unknownLevelPenalty : 0
  }
  if (candidate.levels.size === 0) return 0
  return candidate.levels.has(level) ? weights.sameLevelBonus : -weights.wrongLevelPenalty
}

/** Evaluate every candidate and keep the best by tier, then by score. */
export const evaluateCandidates = (
  candidates: ReadonlyArray<SelectionCandidate>,
  context: SelectionContext,
  weights: PolicyWeights = DEFAULT_WEIGHTS,
): ReadonlyArray<Evaluation> => {
  const evaluations: Evaluation[] = []
  for (const candidate of candidates) {
    if (candidate.occupancy.available <= 0) continue
    const tier = levelTierOf(candidate, context)
    if (tier === undefined) continue
    evaluations.push({ candidate, tier, score: scoreCandidate(candidate, context, weights) })
  }
  // A room in backoff is still a candidate: a cluster may have exactly one room
  // left, and refusing to consider it turns a transient node error into "no
  // capacity". Ordering it last keeps the preferred rooms first.
  return evaluations.sort((left, right) => {
    if (left.candidate.deferred !== right.candidate.deferred) {
      return left.candidate.deferred ? 1 : -1
    }
    if (left.tier !== right.tier) return left.tier - right.tier
    if (right.score !== left.score) return right.score - left.score
    // A stable final tiebreak keeps allocation deterministic across runs, which
    // is what makes a room-flapping bug reproducible instead of intermittent.
    return left.candidate.roomId < right.candidate.roomId ? -1 : 1
  })
}

export const selectRoom = (
  candidates: ReadonlyArray<SelectionCandidate>,
  context: SelectionContext,
  weights: PolicyWeights = DEFAULT_WEIGHTS,
): SelectionOutcome => {
  if (candidates.length === 0) return { kind: 'none', reason: 'no_room' }
  const evaluations = evaluateCandidates(candidates, context, weights)
  if (evaluations.length === 0) {
    const reason = candidates.every((candidate) => candidate.occupancy.available <= 0)
      ? 'all_full'
      : 'level_blocked'
    return { kind: 'none', reason }
  }
  const best = evaluations[0]
  if (best === undefined) return { kind: 'none', reason: 'no_room' }
  return { kind: 'selected', roomId: best.candidate.roomId, score: best.score, tier: best.tier }
}
