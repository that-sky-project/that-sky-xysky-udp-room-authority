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
  /**
   * Ranked fallback destinations when the preferred target is full, changed or
   * refuses the reservation. The scheduler walks these in order instead of
   * retrying the same unusable room every cycle.
   */
  readonly alternativeTargets?: ReadonlyArray<string> | undefined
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
  /** After an automatic move, the same player is not moved again for this long. */
  readonly remigrateCooldownMs?: number | undefined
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
  remigrateCooldownMs: 20_000,
  isolationMinPlayers: 1,
  isolationMinAdvantage: 0,
  sparseRoomThreshold: 2,
  protectedLevels: new Set(),
}

/** Everything the planner needs to know about one room. */
export interface PlanRoom {
  readonly roomId: string
  readonly occupancy: number
  /** Seats the node reports as reserved but not yet physically occupied. */
  readonly reservedSlots?: number | undefined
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
  readonly pendingLevelSplit?: boolean | undefined
  /** When this player last joined a room, if known. */
  readonly roomJoinedAt?: number | undefined
  /** When the scheduler last completed a move for this player. */
  readonly movedAt?: number | undefined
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
  protectedSplit = false,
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
  if (protectedSplit) return { movable: true }
  if (options.protectedLevels.has(player.levelId)) {
    return { movable: false, reason: 'protected_level' }
  }
  if ((player.levelChangedAt ?? 0) + options.levelChangeCooldownMs > now) {
    return { movable: false, reason: 'settling' }
  }
  if ((player.roomJoinedAt ?? 0) + options.joinSettleMs > now) {
    return { movable: false, reason: 'settling' }
  }
  if ((player.movedAt ?? 0) + (options.remigrateCooldownMs ?? 0) > now) {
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
  protectedSplit = false,
): Map<number, PlannablePlayer[]> => {
  const groups = new Map<number, PlannablePlayer[]>()
  for (const player of room.players) {
    if (!eligibilityOf(player, options, now, protectedSplit).movable) continue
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

/** Slots physically free on a room after both players and node reservations. */
export const availableSlots = (room: PlanRoom): number =>
  Math.max(0, Math.min(ROOM_CAPACITY, room.capacity) - room.occupancy - (room.reservedSlots ?? 0))

/** Free slots a target can actually offer right now. */
const effectiveFreeSlots = (target: TargetRoom): number =>
  Math.max(0, Math.min(target.freeSlots, availableSlots(target.room)))

const byRoomId = (left: TargetRoom, right: TargetRoom): number =>
  left.room.roomId < right.room.roomId ? -1 : left.room.roomId > right.room.roomId ? 1 : 0

export type PlanOutcome =
  | { readonly kind: 'plan'; readonly plan: MovePlan }
  | { readonly kind: 'none'; readonly reason: string }

/**
 * A room whose composition was just disturbed by a level change is settling.
 *
 * The changed player is already blocked by `eligibilityOf`, but the rest of
 * the room must wait too: otherwise the group that stayed behind would be
 * moved out immediately, undoing the player's deliberate map transition and
 * causing exactly the kind of cross-map churn that looks like "串线".
 */
export const compositionSettling = (
  room: PlanRoom,
  options: PlannerOptions,
  now: number,
): boolean =>
  room.physical.some(
    (player) =>
      player.levelChangedAt !== undefined &&
      player.levelChangedAt + options.levelChangeCooldownMs > now,
  )

/**
 * Plan isolation moves for one room.
 *
 * A room with one level produces nothing. A room with several produces one plan
 * per minority level, each pairing the group with the best destination: a room
 * already on that level (preferring the fullest one that can hold the whole
 * group), otherwise an empty one. Mixed rooms are never a target, so repeated
 * application converges.
 *
 * The split is mandatory, but which level keeps the room is flexible: the
 * largest level is preferred, and if every minority group lacks a destination
 * the planner retries by keeping another level so the room still converges.
 */
export const planIsolation = (
  source: PlanRoom,
  targets: ReadonlyArray<TargetRoom>,
  options: PlannerOptions,
  now: number,
): ReadonlyArray<MovePlan> => {
  if (source.draining) return []
  const protectedRoom = hasProtectedLevel(source, options.protectedLevels)
  const levels = levelsIn(source)

  if (protectedRoom && source.occupancy > 1 && source.physical.length > 1) {
    const entrants = source.physical.filter((player) => player.pendingLevelSplit &&
      player.levelId !== undefined && options.protectedLevels.has(player.levelId))
    if (entrants.length > 0) {
      const destinations = targets.filter((target) => target.room.roomId !== source.roomId &&
        !target.room.draining && target.room.occupancy === 0 && target.room.physical.length === 0 &&
        (target.room.reservedSlots ?? 0) === 0 && effectiveFreeSlots(target) > 0).sort(byRoomId)
      const plans: MovePlan[] = []
      for (const entrant of entrants) {
        if (!eligibilityOf(entrant, options, now, true).movable ||
          bondedPeerOutside([entrant.playerId], source.physical) !== undefined) continue
        const destination = destinations[plans.length]
        if (destination === undefined) break
        const alternatives = destinations.slice(plans.length + 1).map(({ room }) => room.roomId)
        plans.push({
          playerIds: [entrant.playerId],
          sourceRoomId: source.roomId,
          targetRoomId: destination.room.roomId,
          reason: 'level_isolation',
          levelId: entrant.levelId,
          gain: 0,
          ...(alternatives.length ? { alternativeTargets: alternatives } : {}),
        })
      }
      return plans
    }
  }

  if (levels.size < 2) return []
  if (!protectedRoom && compositionSettling(source, options, now)) return []

  const physicalByLevel = new Map<number, PlannablePlayer[]>()
  for (const player of source.physical) {
    if (player.levelId === undefined) continue
    const list = physicalByLevel.get(player.levelId) ?? []
    list.push(player)
    physicalByLevel.set(player.levelId, list)
  }
  const movable = movableByLevel(source, options, now, protectedRoom)

  /** The complete travelling group for one level, or undefined when it cannot move as one batch. */
  const completeGroup = (levelId: number): ReadonlyArray<PlannablePlayer> | undefined => {
    const allAtLevel = physicalByLevel.get(levelId) ?? []
    const players = movable.get(levelId) ?? []
    if (players.length === 0 || players.length !== allAtLevel.length) return undefined
    // A single wire move carries at most seven players; never split a group.
    if (players.length > MAX_MOVE_GROUP) return undefined
    // A hard bond (>= 0.9 either way) is a commitment: the peer must travel
    // too or neither moves.
    if (bondedPeerOutside(players.map((player) => player.playerId), source.physical) !== undefined) {
      return undefined
    }
    return players
  }

  const plansFor = (movingLevels: ReadonlyArray<number>): { plans: MovePlan[]; blocked: number } => {
    const plans: MovePlan[] = []
    let blocked = 0
    const claimedTargets = new Set<string>()
    for (const levelId of movingLevels) {
      const group = completeGroup(levelId)
      if (group === undefined) continue
      const destinations = isolationTargets(levelId, source.roomId, targets, claimedTargets, group.length, options)
      const destination = destinations[0]
      if (destination === undefined) {
        blocked += 1
        continue
      }
      claimedTargets.add(destination.room.roomId)
      const alternativeTargets = destinations
        .slice(1)
        .filter((entry) => !claimedTargets.has(entry.room.roomId))
        .map((entry) => entry.room.roomId)
      plans.push({
        playerIds: group.map((player) => player.playerId),
        sourceRoomId: source.roomId,
        targetRoomId: destination.room.roomId,
        reason: 'level_isolation',
        gain: 0,
        levelId,
        ...(alternativeTargets.length > 0 ? { alternativeTargets } : {}),
      })
    }
    return { plans, blocked }
  }

  if (protectedRoom) {
    // In a quarantined room every non-protected level is moved out.
    const moving = [...physicalByLevel.keys()].filter((levelId) => !options.protectedLevels.has(levelId))
    return plansFor(moving).plans
  }

  const keep = retainedLevel(source)
  const movingFor = (keptLevel: number): number[] =>
    [...physicalByLevel.keys()].filter((levelId) => levelId !== keptLevel)

  const preferred = keep === undefined ? { plans: [], blocked: 0 } : plansFor(movingFor(keep))
  if (preferred.plans.length > 0) return preferred.plans
  // Only search for another level to keep when a complete group was blocked
  // by destination availability. If the minority group is awaiting its settle
  // window or crosses the batch/bond limit, the room must wait.
  if (preferred.blocked === 0) return []

  // The largest level could not release its minorities (for example its
  // target rooms are full). Retry keeping another level so the room can still
  // be split instead of staying mixed forever.
  const fallbackKeeps = [...physicalByLevel.entries()]
    .filter(([levelId]) => levelId !== keep)
    .sort((left, right) => right[1].length - left[1].length || left[0] - right[0])
    .map(([levelId]) => levelId)
  for (const fallbackKeep of fallbackKeeps) {
    const plans = plansFor(movingFor(fallbackKeep)).plans
    if (plans.length > 0) return plans
  }
  return []
}

/**
 * Ranked destinations for a level that must leave a room.
 *
 * A room already on the moving level is preferred, and among those the one
 * holding the most players that still has room for the whole group. An empty
 * room is the fallback, because it never creates a mixed room either, but it
 * does start a new room. Full rooms (including node-reserved slots), draining
 * rooms, protected rooms and mixed rooms are never destinations.
 */
const isolationTargets = (
  levelId: number,
  sourceRoomId: string,
  targets: ReadonlyArray<TargetRoom>,
  claimed: ReadonlySet<string>,
  size: number,
  options: PlannerOptions,
): ReadonlyArray<TargetRoom> => {
  const usable = targets.filter(
    (target) =>
      target.room.roomId !== sourceRoomId &&
      !claimed.has(target.room.roomId) &&
      !target.room.draining &&
      !hasProtectedLevel(target.room, options.protectedLevels) &&
      effectiveFreeSlots(target) >= size,
  )
  const sameLevel = usable
    .filter((target) => {
      // Every physical occupant must be known to be on the moving level: a
      // room with an unknown-level occupant could become mixed right after
      // the move and bounce the group out again.
      const occupants = target.room.physical
      return occupants.length > 0 && occupants.every((player) => player.levelId === levelId)
    })
    .sort((left, right) => {
      if (right.room.occupancy !== left.room.occupancy) return right.room.occupancy - left.room.occupancy
      if (right.activity.activity !== left.activity.activity) return right.activity.activity - left.activity.activity
      return byRoomId(left, right)
    })
  const empty = usable
    .filter((target) => target.room.occupancy === 0 && levelsIn(target.room).size === 0 && target.room.physical.length === 0)
    .sort(byRoomId)
  return [...sameLevel, ...empty]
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
  if (compositionSettling(source, options, now)) {
    return { kind: 'none', reason: 'settling' }
  }
  // A sparse room (at or below the configured threshold) is consolidated with
  // a same-level room regardless of activity pressure: a lone player after a
  // map change should not stay in a separate room.
  const sparse = source.occupancy <= options.sparseRoomThreshold
  const pressureOk = sparse || sourceActivity.mergePressure >= options.mergePressureThreshold
  if (source.players.length === 0) return { kind: 'none', reason: 'empty' }
  if (source.players.length > ROOM_CAPACITY) return { kind: 'none', reason: 'oversized' }

  const groups = movableByLevel(source, options, now)
  if (groups.size === 0) return { kind: 'none', reason: 'no_movable_player' }

  let best: MovePlan | undefined
  for (const [levelId, players] of groups) {
    // Merge must also carry every player on this level together; a partially
    // movable group waits until the rest settles.
    const allAtLevel = source.physical.filter((player) => player.levelId === levelId)
    if (allAtLevel.length !== players.length) continue
    // A merge moves a whole level group as one batch. Splitting a group —
    // especially a bonded/hand-holding pair — is exactly the "one of us got
    // crossed over" failure. A group larger than one wire batch simply waits.
    if (players.length > MAX_MOVE_GROUP) continue
    const destinations = mergeTargets(
      source.roomId,
      levelId,
      targets,
      sourceActivity,
      options,
      source,
      sparse || !pressureOk,
      players.length,
    )
    if (destinations.length === 0) continue

    let chosen: { target: TargetRoom; movable: ReadonlyArray<PlannablePlayer>; gain: number } | undefined
    for (const target of destinations) {
      const free = effectiveFreeSlots(target)
      // Check capacity for the whole group before planning anything.
      if (free < players.length) continue
      const movable = players.slice(0, MAX_MOVE_GROUP)
      if (movable.length === 0) continue
      // Same rule as isolation: a merge must not separate a hard-bonded pair.
      if (bondedPeerOutside(movable.map((player) => player.playerId), source.physical) !== undefined) continue

      const clusterMembers = clusterOf(movable, source.players, options, now)
      const split = splitCount(movable, clusterMembers)
      // Packing gain: how many players come together in one room. Using
      // min(source, target) treats a 3-player room and a 5-player room the
      // same as 5->3, instead of rejecting a valid merge merely because the
      // target currently holds fewer players than the source.
      const capacityGain =
        Math.min(ROOM_CAPACITY, source.occupancy + target.room.occupancy) -
        Math.max(source.occupancy, target.room.occupancy)
      const packingGain = Math.max(0, capacityGain) * 0.45
      const staleGain = (1 - sourceActivity.freshness) * 0.35
      const cohesionGain = target.activity.activity * 0.2
      const sizeCost = 0.1 * movable.length
      const splitCost = split * options.clusterSplitPenalty
      const gain = packingGain + staleGain + cohesionGain - sizeCost - splitCost
      if (gain > (chosen?.gain ?? options.minimumGain)) chosen = { target, movable, gain }
    }
    if (chosen === undefined && (sparse || !pressureOk) && players.length > 0) {
      // Consolidation fallback: the gain formula can be too conservative for
      // quiet or freshly populated rooms, but two same-level rooms whose
      // combined occupancy fits capacity should merge. Pick a same-level room
      // with at least as many occupants (for equal occupancy, the
      // lexicographically smaller room id, so both directions cannot plan at
      // the same time).
      const consolidation = destinations.find((target) => {
        const free = effectiveFreeSlots(target)
        if (free < players.length) return false
        if (target.room.occupancy < source.occupancy) return false
        if (target.room.occupancy === source.occupancy && target.room.roomId <= source.roomId) return false
        if (bondedPeerOutside(players.map((player) => player.playerId), source.physical) !== undefined) return false
        return true
      })
      if (consolidation !== undefined) {
        chosen = { target: consolidation, movable: players.slice(0, MAX_MOVE_GROUP), gain: options.minimumGain + 0.0001 }
      }
    }
    if (chosen === undefined) continue
    const fallback = chosen.gain <= options.minimumGain
    if (!fallback && chosen.gain <= (best?.gain ?? options.minimumGain)) continue
    const alternatives = destinations
      .filter((target) => target.room.roomId !== chosen.target.room.roomId && effectiveFreeSlots(target) >= players.length)
      .map((target) => target.room.roomId)
    best = {
      playerIds: chosen.movable.map((player) => player.playerId),
      sourceRoomId: source.roomId,
      targetRoomId: chosen.target.room.roomId,
      reason: chosen.movable.length > 1 ? 'low_activity_merge' : 'player_rebalance',
      gain: chosen.gain,
      levelId,
      ...(alternatives.length > 0 ? { alternativeTargets: alternatives } : {}),
    }
  }

  return best === undefined
    ? { kind: 'none', reason: 'no_gain' }
    : { kind: 'plan', plan: best }
}

/**
 * Ranked destinations for an optional merge.
 *
 * A merge must not create a mixed room, so the target has to be either empty or
 * uniformly on the moving level. A full room (including seats reserved on the
 * node) is never a destination, and neither is a room smaller than the source
 * (moving into a smaller room is fragmentation, not a merge).
 */
const mergeTargets = (
  sourceRoomId: string,
  levelId: number,
  targets: ReadonlyArray<TargetRoom>,
  sourceActivity: RoomActivity,
  options: PlannerOptions,
  source: PlanRoom,
  relaxActivity: boolean,
  groupSize: number,
): ReadonlyArray<TargetRoom> => {
  const usable = targets.filter((target) => {
    if (target.room.roomId === sourceRoomId) return false
    if (target.room.draining) return false
    // The target must fit the whole travelling group. A 5-person room and a
    // 4-person room can never merge (5 + 4 > 8); filtering the target here
    // lets the planner move on and look for another same-level room that can.
    if (effectiveFreeSlots(target) < groupSize) return false
    if (hasProtectedLevel(target.room, options.protectedLevels)) return false
    // Never move a room into a smaller room; the fuller room keeps its
    // occupants and the smaller one merges into it.
    if (target.room.occupancy < source.occupancy) return false
    // Equal-sized rooms merge only in one deterministic direction, so both
    // rooms never plan to move into each other in the same cycle.
    if (
      target.room.occupancy === source.occupancy &&
      target.room.roomId < sourceRoomId
    ) {
      return false
    }
    // Sparse rooms consolidate with any same-level room, even if the target
    // is currently quieter (its players may simply not have fresh states).
    if (!relaxActivity && target.activity.activity <= sourceActivity.activity + 0.05) return false
    // Never merge into an empty room: moving players from one (nearly) empty
    // room to another is pure churn and starts a new room that is likely to
    // become mixed when somebody else joins. Isolation may still use an empty
    // room as a fallback, because a mixed room must be split.
    const levels = levelsIn(target.room)
    if (levels.size === 0) return false
    return target.room.physical.every((player) => player.levelId === levelId)
  })
  return usable.sort((left, right) => {
    if (right.activity.activity !== left.activity.activity) {
      return right.activity.activity - left.activity.activity
    }
    if (right.room.occupancy !== left.room.occupancy) return right.room.occupancy - left.room.occupancy
    return byRoomId(left, right)
  })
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
      // A bond only binds players who share a level. After a map change the
      // old cross-map affinity edge must not block moving the rest of the
      // party (or the player who changed level).
      if (
        player.levelId !== undefined &&
        peer.levelId !== undefined &&
        player.levelId !== peer.levelId
      ) {
        continue
      }
      const affinity = Math.max(
        player.affinity?.[peer.playerId] ?? 0,
        peer.affinity?.[player.playerId] ?? 0,
      )
      if (affinity >= 0.9) return moving.has(player.playerId) ? peer.playerId : player.playerId
    }
  }
  return undefined
}
