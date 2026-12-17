import { MAX_MOVE_GROUP, ROOM_CAPACITY, type PlayerStatus } from '@that-sky/qwd-protocol'
import { roomActivity, type ActivityPlayer, type RoomActivity } from './activity.js'

/**
 * Migration planning.
 *
 * Two kinds of migration exist and they have different rules:
 *
 *   - **level isolation** is mandatory: a room must hold one level, so a
 *     minority level is moved out even from a healthy room
 *   - **merge** is optional: a quiet room is merged into a busier one, and only
 *     when the numbers say the outcome is better than leaving it alone
 *
 * Both produce the same plan shape, but only the optional kind needs a gain
 * threshold; isolation runs on correctness alone.
 *
 * A plan is a *suggestion*. The coordinator re-validates every fact before it
 * acts, because planning and execution are separated by an await.
 */

export interface MovePlan {
  readonly playerIds: ReadonlyArray<string>
  readonly sourceRoomId: string
  readonly targetRoomId: string
  readonly reason: MoveReason
  /** Estimated improvement; isolation plans report zero because they are mandatory. */
  readonly gain: number
  /** The level being moved, for isolation plans. */
  readonly levelId?: number | undefined
}

export type MoveReason =
  | 'level_isolation'
  | 'level_consolidation'
  | 'low_activity_merge'
  | 'player_rebalance'
  /** Operator-initiated move, not produced by the planner. */
  | 'manual'

export interface PlannerOptions {
  /** Same-level players within this distance travel together. */
  readonly clusterRadius: number
  /** Length scale for proximity in the activity model. */
  readonly distanceRadius: number
  /** A room becomes a source above this pressure. */
  readonly mergePressureThreshold: number
  /** An optional plan must beat this to run. */
  readonly minimumGain: number
  /** Extra gain penalty per cluster mate left behind. */
  readonly clusterSplitPenalty: number
  /** A player who just changed level is excluded for this long. */
  readonly levelChangeCooldownMs: number
  /** A player who just joined is excluded for this long. */
  readonly joinSettleMs: number
  /** Smallest minority group still moved out of a mixed room. */
  readonly isolationMinPlayers: number
  /** The retained level must be at least this much larger than the moved one. */
  readonly isolationMinAdvantage: number
  /** Rooms at or below this occupancy are merged when they share a level. */
  readonly sparseRoomThreshold: number
  /** Levels that quarantine their room. */
  readonly protectedLevels: ReadonlySet<number>
}

export const DEFAULT_PLANNER_OPTIONS: PlannerOptions = {
  clusterRadius: 12,
  distanceRadius: 30,
  mergePressureThreshold: 0.25,
  minimumGain: 0.15,
  clusterSplitPenalty: 0.05,
  levelChangeCooldownMs: 6_000,
  joinSettleMs: 6_000,
  isolationMinPlayers: 1,
  isolationMinAdvantage: 0,
  sparseRoomThreshold: 2,
  protectedLevels: new Set(),
}

/** Everything the planner needs to know about one room. */
export interface PlanRoom {
  readonly roomId: string
  readonly occupancy: number
  readonly capacity: number
  readonly draining: boolean
  readonly players: ReadonlyArray<PlannablePlayer>
  /** Physical occupants, including those excluded from movement. */
  readonly physical: ReadonlyArray<PlannablePlayer>
}

export interface PlannablePlayer extends ActivityPlayer {
  readonly sessionId?: string | undefined
  readonly lvSeq?: number | undefined
  readonly levelId?: number | undefined
  readonly status?: PlayerStatus | undefined
  /** When this player last changed level, if known. */
  readonly levelChangedAt?: number | undefined
  /** When this player last joined a room, if known. */
  readonly roomJoinedAt?: number | undefined
}

/** A player's eligibility to be moved at all. */
export interface Eligibility {
  readonly movable: boolean
  readonly reason?:
    | 'settling'
    | 'not_active'
    | 'unknown_level'
    | 'missing_identity'
    | 'protected_level'
    | 'stale'
    | undefined
}

/**
 * Decide whether one player may be moved right now.
 *
 * A player who is loading, mid-move or flapping between levels is not a move
 * candidate: their observed state describes a transition, not a state.
 */
export const eligibilityOf = (
  player: PlannablePlayer,
  options: PlannerOptions,
  now: number,
): Eligibility => {
  if (now - player.receivedAt > 10_000 || player.receivedAt > now) {
    return { movable: false, reason: 'stale' }
  }
  if (player.status !== undefined && player.status !== 'ACTIVE') {
    return { movable: false, reason: 'not_active' }
  }
  if (player.sessionId === undefined || player.lvSeq === undefined) {
    return { movable: false, reason: 'missing_identity' }
  }
  if (player.levelId === undefined) return { movable: false, reason: 'unknown_level' }
  if (options.protectedLevels.has(player.levelId)) {
    return { movable: false, reason: 'protected_level' }
  }
  if ((player.levelChangedAt ?? 0) + options.levelChangeCooldownMs > now) {
    return { movable: false, reason: 'settling' }
  }
  if ((player.roomJoinedAt ?? 0) + options.joinSettleMs > now) {
    return { movable: false, reason: 'settling' }
  }
  return { movable: true }
}

/** True when a room holds a level that must not be disturbed. */
export const hasProtectedLevel = (room: PlanRoom, protectedLevels: ReadonlySet<number>): boolean =>
  room.physical.some((player) => player.levelId !== undefined && protectedLevels.has(player.levelId))

/**
 * Group a room's movable players by level.
 *
 * The returned map only contains players that passed `eligibilityOf`, so a
 * caller never has to re-filter.
 */
export const movableByLevel = (
  room: PlanRoom,
  options: PlannerOptions,
  now: number,
): Map<number, PlannablePlayer[]> => {
  const groups = new Map<number, PlannablePlayer[]>()
  for (const player of room.players) {
    if (!eligibilityOf(player, options, now).movable) continue
    const level = player.levelId
    if (level === undefined) continue
    const group = groups.get(level) ?? []
    group.push(player)
    groups.set(level, group)
  }
  return groups
}

/** Levels physically present in a room, including unmovable occupants. */
export const levelsIn = (room: PlanRoom): Set<number> => {
  const levels = new Set<number>()
  for (const player of room.physical) {
    if (player.levelId !== undefined) levels.add(player.levelId)
  }
  return levels
}

/**
 * Choose which level a mixed room keeps.
 *
 * The largest group keeps the room; ties go to the group that changed level
 * most recently, because that group just arrived and moving it again would undo
 * a deliberate transition.
 */
export const retainedLevel = (room: PlanRoom): number | undefined => {
  const counts = new Map<number, { count: number; newestChange: number }>()
  for (const player of room.physical) {
    if (player.levelId === undefined) continue
    const entry = counts.get(player.levelId) ?? { count: 0, newestChange: 0 }
    entry.count += 1
    entry.newestChange = Math.max(entry.newestChange, player.levelChangedAt ?? 0)
    counts.set(player.levelId, entry)
  }
  let best: { level: number; count: number; newestChange: number } | undefined
  for (const [level, entry] of counts) {
    if (
      best === undefined ||
      entry.count > best.count ||
      (entry.count === best.count && entry.newestChange >= best.newestChange)
    ) {
      best = { level, ...entry }
    }
  }
  return best?.level
}

/**
 * Split a group into the largest subset that may travel together.
 *
 * A move carries at most seven players. Beyond that the group is truncated by
 * level order, which is stable and therefore reproducible.
 */
export const boundGroup = (players: ReadonlyArray<PlannablePlayer>): ReadonlyArray<PlannablePlayer> =>
  players.length <= MAX_MOVE_GROUP ? players : players.slice(0, MAX_MOVE_GROUP)

/** Rooms a plan may target. */
export interface TargetRoom {
  readonly room: PlanRoom
  readonly activity: RoomActivity
  readonly freeSlots: number
}

export type PlanOutcome =
  | { readonly kind: 'plan'; readonly plan: MovePlan }
  | { readonly kind: 'none'; readonly reason: string }

/**
 * Plan isolation moves for one room.
 *
 * A room with one level produces nothing. A room with several produces one plan
 * per minority level, each pairing the group with the best destination: a room
 * already on that level, otherwise an empty one. Mixed rooms are never a
 * target, so repeated application converges.
 */
export const planIsolation = (
  source: PlanRoom,
  targets: ReadonlyArray<TargetRoom>,
  options: PlannerOptions,
  now: number,
): ReadonlyArray<MovePlan> => {
  const plans: MovePlan[] = []
  const protectedRoom = hasProtectedLevel(source, options.protectedLevels)
  const levels = levelsIn(source)

  if (!protectedRoom && levels.size < 2) return plans

  const keep = protectedRoom ? undefined : retainedLevel(source)
  const groups = movableByLevel(source, options, now)
  const claimedTargets = new Set<string>()

  for (const [levelId, players] of groups) {
    if (keep !== undefined && levelId === keep) continue
    if (protectedRoom) {
      // In a quarantined room every non-protected level is moved out.
      if (options.protectedLevels.has(levelId)) continue
    } else if (players.length < options.isolationMinPlayers) {
      continue
    }

    const group = boundGroup(players)
    if (group.length === 0) continue
    // A hard bond (>= 0.9 either way) is a commitment: the peer must travel
    // too or neither moves. A group that would leave a bonded mate behind is
    // never planned — the source node would reject the commit anyway.
    if (bondedPeerOutside(group.map((player) => player.playerId), source.physical) !== undefined) continue

    const destination = pickIsolationTarget(levelId, source.roomId, targets, claimedTargets, group.length)
    if (destination === undefined) continue
    claimedTargets.add(destination.room.roomId)
    plans.push({
      playerIds: group.map((player) => player.playerId),
      sourceRoomId: source.roomId,
      targetRoomId: destination.room.roomId,
      reason: protectedRoom ? 'level_isolation' : 'level_isolation',
      gain: 0,
      levelId,
    })
  }
  return plans
}

/** Best destination for a level that must leave a room. */
const pickIsolationTarget = (
  levelId: number,
  sourceRoomId: string,
  targets: ReadonlyArray<TargetRoom>,
  claimed: ReadonlySet<string>,
  size: number,
): TargetRoom | undefined => {
  const usable = targets.filter(
    (target) => target.room.roomId !== sourceRoomId && !claimed.has(target.room.roomId) && target.freeSlots >= size,
  )
  const levelOf = (target: TargetRoom): number | undefined => {
    const levels = levelsIn(target.room)
    return levels.size === 1 ? [...levels][0] : undefined
  }
  // An empty room first: it accepts the level without creating a mixed room,
  // and leaves capacity for the room's other level elsewhere.
  const empty = usable.find((target) => target.room.occupancy === 0)
  if (empty !== undefined) return empty
  // Otherwise a room already on the moving level, which keeps the composition
  // single-level.
  return usable.find((target) => levelOf(target) === levelId)
}

/**
 * Plan an optional merge for one quiet room.
 *
 * Returns nothing unless the room's pressure clears the threshold, a better
 * destination exists, and the estimated gain clears the minimum. `gain` is
 * measured as improvement in activity minus the cost of splitting a cluster.
 */
export const planMerge = (
  source: PlanRoom,
  sourceActivity: RoomActivity,
  targets: ReadonlyArray<TargetRoom>,
  options: PlannerOptions,
  now: number,
): PlanOutcome => {
  if (source.draining) return { kind: 'none', reason: 'draining' }
  if (hasProtectedLevel(source, options.protectedLevels)) {
    return { kind: 'none', reason: 'protected_level' }
  }
  if (sourceActivity.mergePressure < options.mergePressureThreshold) {
    return { kind: 'none', reason: 'pressure_below_threshold' }
  }
  if (source.players.length === 0) return { kind: 'none', reason: 'empty' }
  if (source.players.length > ROOM_CAPACITY) return { kind: 'none', reason: 'oversized' }

  const groups = movableByLevel(source, options, now)
  if (groups.size === 0) return { kind: 'none', reason: 'no_movable_player' }

  let best: MovePlan | undefined
  for (const [levelId, players] of groups) {
    const target = pickMergeTarget(source.roomId, levelId, targets, sourceActivity, options, now)
    if (target === undefined) continue

    const movable = boundGroup(players.slice(0, target.freeSlots))
    if (movable.length === 0) continue
    // Same rule as isolation: a merge must not separate a hard-bonded pair.
    if (bondedPeerOutside(movable.map((player) => player.playerId), source.physical) !== undefined) continue

    const clusterMembers = clusterOf(movable, source.players, options, now)
    const split = splitCount(movable, clusterMembers)
    const capacityGain = (target.room.occupancy - sourceActivity.occupancy) * 0.45
    const staleGain = (1 - sourceActivity.freshness) * 0.35
    const cohesionGain = target.activity.activity * 0.2
    const sizeCost = 0.06 * movable.length
    const splitCost = split * options.clusterSplitPenalty
    const gain = capacityGain + staleGain + cohesionGain - sizeCost - splitCost

    if (gain <= (best?.gain ?? options.minimumGain)) continue
    best = {
      playerIds: movable.map((player) => player.playerId),
      sourceRoomId: source.roomId,
      targetRoomId: target.room.roomId,
      reason: movable.length > 1 ? 'low_activity_merge' : 'player_rebalance',
      gain,
      levelId,
    }
  }

  return best === undefined
    ? { kind: 'none', reason: 'no_gain' }
    : { kind: 'plan', plan: best }
}

/**
 * Best destination for an optional merge.
 *
 * A merge must not create a mixed room, so the target has to be either empty or
 * uniformly on the moving level.
 */
const pickMergeTarget = (
  sourceRoomId: string,
  levelId: number,
  targets: ReadonlyArray<TargetRoom>,
  sourceActivity: RoomActivity,
  options: PlannerOptions,
  now: number,
): TargetRoom | undefined => {
  const usable = targets.filter((target) => {
    if (target.room.roomId === sourceRoomId) return false
    if (target.room.draining) return false
    if (target.freeSlots <= 0) return false
    if (hasProtectedLevel(target.room, options.protectedLevels)) return false
    if (target.activity.activity <= sourceActivity.activity + 0.05) return false
    const levels = levelsIn(target.room)
    if (levels.size === 0) return true
    return levels.size === 1 && levels.has(levelId)
  })
  return usable.sort((a, b) => b.activity.activity - a.activity.activity)[0]
}

/** Same-level players within the cluster radius of any group member. */
export const clusterOf = (
  group: ReadonlyArray<PlannablePlayer>,
  all: ReadonlyArray<PlannablePlayer>,
  options: PlannerOptions,
  now: number,
): Set<string> => {
  const members = new Set<string>()
  for (const player of group) {
    if (player.position === undefined) continue
    for (const peer of all) {
      if (peer.levelId !== player.levelId || peer.position === undefined) continue
      const distance = Math.hypot(
        player.position[0] - peer.position[0],
        player.position[1] - peer.position[1],
        player.position[2] - peer.position[2],
      )
      if (distance <= options.clusterRadius) members.add(peer.playerId)
    }
  }
  return members
}

/** Cluster mates a move would leave behind. */
export const splitCount = (
  group: ReadonlyArray<PlannablePlayer>,
  clusterMembers: ReadonlySet<string>,
): number => {
  const moving = new Set(group.map((player) => player.playerId))
  let leftBehind = 0
  for (const member of clusterMembers) if (!moving.has(member)) leftBehind += 1
  return leftBehind
}

/** Build the activity model for a room from its plan view. */
export const activityOf = (room: PlanRoom, now: number, distanceRadius?: number): RoomActivity =>
  roomActivity({
    occupancy: room.occupancy,
    players: room.players,
    now,
    ...(distanceRadius === undefined ? {} : { distanceRadius }),
  })

/**
 * True when a move would separate a hard-bonded pair.
 *
 * A bond of 0.9 or more is a commitment: the peer must travel too or neither
 * moves. This is checked against the *physical* roster, so a peer who is
 * loading or mid-move still blocks the split.
 */
export const bondedPeerOutside = (
  group: ReadonlyArray<string>,
  physical: ReadonlyArray<PlannablePlayer>,
): string | undefined => {
  const moving = new Set(group)
  for (const player of physical) {
    for (const peer of physical) {
      if (peer.playerId === player.playerId) continue
      if (moving.has(player.playerId) === moving.has(peer.playerId)) continue
      const affinity = Math.max(
        player.affinity?.[peer.playerId] ?? 0,
        peer.affinity?.[player.playerId] ?? 0,
      )
      if (affinity >= 0.9) return moving.has(player.playerId) ? peer.playerId : player.playerId
    }
  }
  return undefined
}
