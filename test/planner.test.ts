import { describe, expect, it } from 'vitest'
import {
  DEFAULT_PLANNER_OPTIONS,
  activityOf,
  bondedPeerOutside,
  clusterOf,
  eligibilityOf,
  levelsIn,
  movableByLevel,
  planIsolation,
  planMerge,
  retainedLevel,
  splitCount,
  type PlanRoom,
  type PlannablePlayer,
  type TargetRoom,
} from '../src/move/planner.js'

const NOW = 1_000_000

const player = (over: Partial<PlannablePlayer> & { playerId: string }): PlannablePlayer => ({
  receivedAt: NOW - 100,
  sessionId: 's1',
  lvSeq: 1,
  levelId: 1,
  status: 'ACTIVE',
  ...over,
})

const room = (over: Partial<PlanRoom> & { roomId: string }): PlanRoom => {
  const players = over.players ?? []
  return {
    roomId: over.roomId,
    occupancy: over.occupancy ?? players.length,
    reservedSlots: over.reservedSlots,
    capacity: 8,
    draining: over.draining ?? false,
    players,
    physical: over.physical ?? players,
  }
}

const target = (roomValue: PlanRoom, over: Partial<TargetRoom> = {}): TargetRoom => ({
  room: roomValue,
  activity: activityOf(roomValue, NOW),
  freeSlots: 8 - roomValue.occupancy,
  ...over,
})

const OPTIONS = { ...DEFAULT_PLANNER_OPTIONS, protectedLevels: new Set<number>() }

describe('eligibility', () => {
  it('allows a settled active player with a known level', () => {
    expect(eligibilityOf(player({ playerId: 'p1' }), OPTIONS, NOW)).toEqual({ movable: true })
  })

  it('refuses a player still inside the join settle window', () => {
    const verdict = eligibilityOf(player({ playerId: 'p1', roomJoinedAt: NOW - 100 }), OPTIONS, NOW)
    expect(verdict).toMatchObject({ movable: false, reason: 'settling' })
  })

  it('refuses a player still inside the level change window', () => {
    const verdict = eligibilityOf(player({ playerId: 'p1', levelChangedAt: NOW - 100 }), OPTIONS, NOW)
    expect(verdict.reason).toBe('settling')
  })

  it('allows a player past both windows', () => {
    const verdict = eligibilityOf(
      player({ playerId: 'p1', roomJoinedAt: NOW - 60_000, levelChangedAt: NOW - 60_000 }),
      OPTIONS,
      NOW,
    )
    expect(verdict.movable).toBe(true)
  })

  it('refuses a moving player', () => {
    expect(eligibilityOf(player({ playerId: 'p1', status: 'MOVING' }), OPTIONS, NOW).reason).toBe(
      'not_active',
    )
  })

  it('refuses a stale observation', () => {
    expect(eligibilityOf(player({ playerId: 'p1', receivedAt: NOW - 60_000 }), OPTIONS, NOW).reason).toBe(
      'stale',
    )
  })

  it('refuses a player without a session identity', () => {
    expect(
      eligibilityOf(player({ playerId: 'p1', sessionId: undefined }), OPTIONS, NOW).reason,
    ).toBe('missing_identity')
  })

  it('refuses a player on an unknown level', () => {
    expect(eligibilityOf(player({ playerId: 'p1', levelId: undefined }), OPTIONS, NOW).reason).toBe(
      'unknown_level',
    )
  })

  it('refuses a player on a protected level', () => {
    const options = { ...OPTIONS, protectedLevels: new Set([3905084854]) }
    expect(
      eligibilityOf(player({ playerId: 'p1', levelId: 3905084854 }), options, NOW).reason,
    ).toBe('protected_level')
  })
})

describe('level composition', () => {
  it('reports every level physically present', () => {
    const value = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 2 }),
        player({ playerId: 'p3', levelId: 2 }),
      ],
    })
    expect(levelsIn(value)).toEqual(new Set([1, 2]))
  })

  it('keeps the largest group', () => {
    const value = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 2 }),
        player({ playerId: 'p3', levelId: 2 }),
      ],
    })
    expect(retainedLevel(value)).toBe(2)
  })

  it('breaks a tie in favour of the group that just arrived', () => {
    const value = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1, levelChangedAt: NOW - 100_000 }),
        player({ playerId: 'p2', levelId: 2, levelChangedAt: NOW - 1_000 }),
      ],
    })
    expect(retainedLevel(value)).toBe(2)
  })

  it('groups only movable players', () => {
    const value = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 1, status: 'MOVING' }),
      ],
    })
    expect(movableByLevel(value, OPTIONS, NOW).get(1)?.map((entry) => entry.playerId)).toEqual(['p1'])
  })
})

describe('isolation', () => {
  it('plans nothing for a single-level room', () => {
    const source = room({ roomId: 'r1', players: [player({ playerId: 'p1', levelId: 1 })] })
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], OPTIONS, NOW)
    expect(plans).toEqual([])
  })

  it('moves the minority level out of a mixed room', () => {
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 2 }),
        player({ playerId: 'p3', levelId: 2 }),
      ],
    })
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], OPTIONS, NOW)
    expect(plans).toHaveLength(1)
    expect(plans[0]).toMatchObject({ playerIds: ['p1'], targetRoomId: 'r2', levelId: 1 })
  })

  it('prefers an empty target so the composition stays single-level', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1 }), player({ playerId: 'p2', levelId: 2 })],
    })
    const empty = target(room({ roomId: 'empty' }))
    const sameLevel = target(room({ roomId: 'same', players: [player({ playerId: 'p9', levelId: 2 })] }))
    const plans = planIsolation(source, [sameLevel, empty], OPTIONS, NOW)
    expect(plans[0]?.targetRoomId).toBe('empty')
  })

  it('falls back to a target already on the moving level', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1 }), player({ playerId: 'p2', levelId: 2 })],
    })
    const occupiedOther = target(
      room({ roomId: 'other', players: [player({ playerId: 'p7', levelId: 3 })] }),
    )
    const sameLevel = target(room({ roomId: 'same', players: [player({ playerId: 'p9', levelId: 1 })] }))
    const plans = planIsolation(source, [occupiedOther, sameLevel], OPTIONS, NOW)
    expect(plans[0]?.targetRoomId).toBe('same')
  })

  it('never targets a mixed room', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1 }), player({ playerId: 'p2', levelId: 2 })],
    })
    const mixed = target(
      room({
        roomId: 'mixed',
        players: [player({ playerId: 'p8', levelId: 1 }), player({ playerId: 'p9', levelId: 3 })],
      }),
    )
    const plans = planIsolation(source, [mixed], OPTIONS, NOW)
    expect(plans).toHaveLength(0)
  })

  it('moves every non-protected level out of a quarantined room', () => {
    const options = { ...OPTIONS, protectedLevels: new Set([3905084854]) }
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 3905084854 }),
        player({ playerId: 'p2', levelId: 1 }),
        player({ playerId: 'p3', levelId: 2 }),
      ],
    })
    const plans = planIsolation(
      source,
      [target(room({ roomId: 'r2' })), target(room({ roomId: 'r3' }))],
      options,
      NOW,
    )
    expect(plans.map((plan) => plan.levelId).sort()).toEqual([1, 2])
  })

  it('splits the protected entrant immediately and only into an unoccupied, unreserved room', () => {
    const levelId = 3905084854
    const options = { ...OPTIONS, protectedLevels: new Set([levelId]) }
    const entrant = player({ playerId: 'entrant', levelId, pendingLevelSplit: true, levelChangedAt: NOW,
      roomJoinedAt: NOW, movedAt: NOW })
    const source = room({ roomId: 'r1', players: [entrant, player({ playerId: 'stay', levelId: 1 })] })
    const blocked = [
      target(room({ roomId: 'protected', players: [player({ playerId: 'direct', levelId })] })),
      target(room({ roomId: 'reserved', reservedSlots: 1 })),
      target(room({ roomId: 'ordinary', players: [player({ playerId: 'ordinary', levelId: 1 })] })),
    ]
    expect(planIsolation(source, blocked, options, NOW)).toEqual([])
    expect(planIsolation(source, [...blocked, target(room({ roomId: 'empty' }))], options, NOW)).toEqual([
      expect.objectContaining({ playerIds: ['entrant'], levelId, targetRoomId: 'empty', reason: 'level_isolation' }),
    ])
    expect(planIsolation(room({ roomId: 'r1', players: [entrant] }),
      [target(room({ roomId: 'empty' }))], options, NOW)).toEqual([])
    const directPeer = player({ playerId: 'direct-peer', levelId })
    expect(planIsolation(room({ roomId: 'r1', players: [entrant, directPeer] }),
      [target(room({ roomId: 'empty' }))], options, NOW)).toMatchObject([{ playerIds: ['entrant'] }])
    expect(planIsolation(room({ roomId: 'r1', players: [directPeer, { ...entrant, pendingLevelSplit: false }] }),
      [target(room({ roomId: 'empty' }))], options, NOW)).toEqual([])
  })

  it('does not move a protected resident without an in-room level change', () => {
    const options = { ...OPTIONS, protectedLevels: new Set([3905084854]) }
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 3905084854 }),
        player({ playerId: 'p2', levelId: 1 }),
      ],
    })
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], options, NOW)
    expect(plans.flatMap((plan) => plan.playerIds)).not.toContain('p1')
  })

  it('uses one target per plan', () => {
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 2 }),
        player({ playerId: 'p3', levelId: 2 }),
        player({ playerId: 'p4', levelId: 3 }),
        player({ playerId: 'p5', levelId: 3 }),
      ],
    })
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], OPTIONS, NOW)
    const targets = plans.map((plan) => plan.targetRoomId)
    expect(new Set(targets).size).toBe(targets.length)
  })

  it('moves a hard-bonded pair together', () => {
    const a = player({ playerId: 'p1', levelId: 1 })
    const b = player({ playerId: 'p2', levelId: 1 })
    ;(a as { affinity?: Record<string, number> }).affinity = { p2: 1 }
    const source = room({
      roomId: 'r1',
      players: [a, b, player({ playerId: 'p3', levelId: 2 }), player({ playerId: 'p4', levelId: 2 }), player({ playerId: 'p5', levelId: 2 })],
    })
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], OPTIONS, NOW)
    expect(plans).toHaveLength(1)
    expect(plans[0]?.playerIds.slice().sort()).toEqual(['p1', 'p2'])
  })

  it('ignores a cross-level bond after a map change', () => {
    const a = player({ playerId: 'p1', levelId: 1 })
    const b = player({ playerId: 'p2', levelId: 2 })
    ;(a as { affinity?: Record<string, number> }).affinity = { p2: 1 }
    const source = room({ roomId: 'r1', players: [a, b] })
    // The affinity predates a map change: p2 is now on another level, so it
    // must not stop p1 from being isolated out of the mixed room.
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], OPTIONS, NOW)
    expect(plans).toHaveLength(1)
    expect(plans[0]?.playerIds).toEqual(['p1'])
  })
})

describe('merge', () => {
  const quiet = () =>
    room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 })],
    })

  it('refuses a busy room with no destination to consolidate into', () => {
    const source = room({
      roomId: 'r1',
      players: Array.from({ length: 7 }, (_, index) => player({ playerId: `p${index}`, levelId: 1 })),
    })
    const outcome = planMerge(source, activityOf(source, NOW), [], OPTIONS, NOW)
    expect(outcome).toEqual({ kind: 'none', reason: 'no_gain' })
  })

  it('refuses a protected room', () => {
    const options = { ...OPTIONS, protectedLevels: new Set([1]) }
    const source = quiet()
    const outcome = planMerge(source, activityOf(source, NOW), [], options, NOW)
    expect(outcome).toMatchObject({ kind: 'none', reason: 'protected_level' })
  })

  it('refuses a draining room', () => {
    const source = { ...quiet(), draining: true }
    const outcome = planMerge(source, activityOf(source, NOW), [], OPTIONS, NOW)
    expect(outcome).toMatchObject({ kind: 'none', reason: 'draining' })
  })

  it('plans a merge into a busier same-level room', () => {
    const source = quiet()
    const destination = room({
      roomId: 'r2',
      players: [
        player({ playerId: 'p8', levelId: 1, velocity: 5 }),
        player({ playerId: 'p9', levelId: 1, velocity: 5 }),
        player({ playerId: 'p10', levelId: 1, velocity: 5 }),
        player({ playerId: 'p11', levelId: 1, velocity: 5 }),
        player({ playerId: 'p12', levelId: 1, velocity: 5 }),
      ],
    })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome.kind).toBe('plan')
    if (outcome.kind === 'plan') {
      expect(outcome.plan).toMatchObject({ sourceRoomId: 'r1', targetRoomId: 'r2', reason: 'player_rebalance' })
      expect(outcome.plan.gain).toBeGreaterThan(0)
    }
  })

  it('never merges into a room on another level', () => {
    const source = quiet()
    const destination = room({
      roomId: 'r2',
      players: [
        player({ playerId: 'p8', levelId: 2, velocity: 5 }),
        player({ playerId: 'p9', levelId: 2, velocity: 5 }),
        player({ playerId: 'p10', levelId: 2, velocity: 5 }),
      ],
    })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome.kind).toBe('none')
  })

  it('merges into a room that is emptier but more active', () => {
    const source = quiet()
    const destination = room({ roomId: 'r2', players: [player({ playerId: 'p8', levelId: 1 })] })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome.kind).toBe('plan')
  })
})

describe('bonds and clusters', () => {
  const bond = (a: PlannablePlayer, b: PlannablePlayer): void => {
    ;(a as { affinity?: Record<string, number> }).affinity = { [b.playerId]: 1 }
  }

  it('refuses to split a hard-bonded pair', () => {
    const a = player({ playerId: 'p1', levelId: 1 })
    const b = player({ playerId: 'p2', levelId: 1 })
    bond(a, b)
    expect(bondedPeerOutside(['p1'], [a, b])).toBe('p2')
  })

  it('allows a group that carries the whole bond', () => {
    const a = player({ playerId: 'p1', levelId: 1 })
    const b = player({ playerId: 'p2', levelId: 1 })
    bond(a, b)
    expect(bondedPeerOutside(['p1', 'p2'], [a, b])).toBeUndefined()
  })

  it('ignores a weak affinity', () => {
    const a = player({ playerId: 'p1', levelId: 1 })
    const b = player({ playerId: 'p2', levelId: 1 })
    ;(a as { affinity?: Record<string, number> }).affinity = { p2: 0.5 }
    expect(bondedPeerOutside(['p1'], [a, b])).toBeUndefined()
  })

  it('finds cluster mates within the radius', () => {
    const a = player({ playerId: 'p1', levelId: 1, position: [0, 0, 0] })
    const b = player({ playerId: 'p2', levelId: 1, position: [1, 0, 0] })
    const far = player({ playerId: 'p3', levelId: 1, position: [500, 0, 0] })
    const cluster = clusterOf([a], [a, b, far], OPTIONS, NOW)
    expect([...cluster].sort()).toEqual(['p1', 'p2'])
  })

  it('counts only mates left behind', () => {
    expect(splitCount([player({ playerId: 'p1' })], new Set(['p1', 'p2']))).toBe(1)
  })
})

describe('capacity and batch safety', () => {
  it('never targets a full room (including node-reserved seats)', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1 }), player({ playerId: 'p2', levelId: 2 })],
    })
    const full = target(room({ roomId: 'full', players: Array.from({ length: 8 }, (_, i) => player({ playerId: `f${i}`, levelId: 1 })) }), { freeSlots: 0 })
    const reserved = target(room({
      roomId: 'reserved',
      players: [player({ playerId: 'r1p', levelId: 1 })],
      reservedSlots: 7,
    }), { freeSlots: 0 })
    const plans = planIsolation(source, [full, reserved], OPTIONS, NOW)
    expect(plans).toEqual([])
  })

  it('prefers a same-level room over an empty room and lists alternatives', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1 }), player({ playerId: 'p2', levelId: 2 })],
    })
    const sameLevel = target(room({ roomId: 'same', players: [player({ playerId: 'p9', levelId: 1 })] }))
    const empty = target(room({ roomId: 'empty' }))
    const plans = planIsolation(source, [empty, sameLevel], OPTIONS, NOW)
    expect(plans[0]?.targetRoomId).toBe('same')
    expect(plans[0]?.alternativeTargets).toContain('empty')
  })

  it('never splits a multi-player level group to fit a smaller target', () => {
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 1 }),
        player({ playerId: 'p3', levelId: 2 }),
      ],
    })
    const smallSame = target(room({ roomId: 'small', players: [player({ playerId: 'p9', levelId: 1 })] }), { freeSlots: 1 })
    const plans = planIsolation(source, [smallSame], OPTIONS, NOW)
    expect(plans).toEqual([])
  })

  it('does not move part of a level group while a member is still settling', () => {
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1 }),
        player({ playerId: 'p2', levelId: 1, roomJoinedAt: NOW - 100 }),
        player({ playerId: 'p3', levelId: 1 }),
        player({ playerId: 'p4', levelId: 2 }),
        player({ playerId: 'p5', levelId: 2 }),
      ],
    })
    const options = { ...OPTIONS, joinSettleMs: 6_000 }
    const plans = planIsolation(source, [target(room({ roomId: 'r2' }))], options, NOW)
    // p4/p5 are a different level group and may move; the level-1 group is
    // incomplete because p2 is settling, so it must not be split.
    expect(plans.map((plan) => plan.playerIds)).toEqual([['p4', 'p5']])
  })

  it('merge waits instead of splitting a party that does not fit the target', () => {
    const source = room({
      roomId: 'r1',
      players: [
        player({ playerId: 'p1', levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }),
        player({ playerId: 'p2', levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }),
      ],
    })
    const destination = room({
      roomId: 'r2',
      players: Array.from({ length: 7 }, (_, i) => player({ playerId: `p${i + 10}`, levelId: 1, velocity: 5 })),
    })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome).toEqual({ kind: 'none', reason: 'no_gain' })
  })

  it('excludes full and reserved rooms as merge targets and lists fallbacks', () => {
    const source = room({
      roomId: 'r1',
      players: [player({ playerId: 'p1', levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 })],
    })
    const full = room({ roomId: 'full', players: Array.from({ length: 8 }, (_, i) => player({ playerId: `f${i}`, levelId: 1, velocity: 5 })) })
    const reserved = room({ roomId: 'reserved', players: [player({ playerId: 'r1p', levelId: 1, velocity: 5 })], reservedSlots: 7 })
    const right = room({ roomId: 'right', players: [player({ playerId: 'p20', levelId: 1, velocity: 5 }), player({ playerId: 'p21', levelId: 1, velocity: 5 })] })
    const outcome = planMerge(source, activityOf(source, NOW), [target(full), target(reserved), target(right)], OPTIONS, NOW)
    expect(outcome.kind).toBe('plan')
    if (outcome.kind === 'plan') expect(outcome.plan.targetRoomId).toBe('right')
  })
})

describe('merge target capacity for whole groups', () => {
  it('never merges a 5-player room with a 4-player room (exceeds capacity 8)', () => {
    const five = Array.from({ length: 5 }, (_, i) => player({ playerId: `a${i}`, levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }))
    const four = Array.from({ length: 4 }, (_, i) => player({ playerId: `b${i}`, levelId: 1, position: [i + (i % 2) * 100, 1, 1] }))
    const source = room({ roomId: 'r5', players: five })
    const destination = room({ roomId: 'r4', players: four })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome).toEqual({ kind: 'none', reason: 'no_gain' })
  })

  it('moves the smaller same-level room into the fuller one when their total fits capacity', () => {
    const three = Array.from({ length: 3 }, (_, i) => player({ playerId: `a${i}`, levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }))
    const five = Array.from({ length: 5 }, (_, i) => player({ playerId: `c${i}`, levelId: 1, position: [i * 0.1, 1, 1], velocity: 5 }))
    const source = room({ roomId: 'r3', players: three })
    const destination = room({ roomId: 'r5', players: five })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome.kind).toBe('plan')
    if (outcome.kind === 'plan') {
      expect(outcome.plan.targetRoomId).toBe('r5')
      expect(outcome.plan.playerIds).toHaveLength(3)
    }
  })

  it('never moves the fuller same-level room into the smaller one', () => {
    const five = Array.from({ length: 5 }, (_, i) => player({ playerId: `a${i}`, levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }))
    const three = Array.from({ length: 3 }, (_, i) => player({ playerId: `b${i}`, levelId: 1, position: [i * 0.1, 1, 1], velocity: 5 }))
    const source = room({ roomId: 'r5', players: five })
    const destination = room({ roomId: 'r3', players: three })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome).toEqual({ kind: 'none', reason: 'no_gain' })
  })

  it('plans 3 players into a 5-player room (8 total)', () => {
    const three = Array.from({ length: 3 }, (_, i) => player({ playerId: `a${i}`, levelId: 1, receivedAt: NOW - 5_000, stateAt: NOW - 5_000 }))
    const five = Array.from({ length: 5 }, (_, i) => player({ playerId: `b${i}`, levelId: 1, velocity: 5, position: [i * 0.2, 1, 1] }))
    const source = room({ roomId: 'r3', players: three })
    const destination = room({ roomId: 'r5', players: five })
    const outcome = planMerge(source, activityOf(source, NOW), [target(destination)], OPTIONS, NOW)
    expect(outcome.kind).toBe('plan')
    if (outcome.kind === 'plan') expect(outcome.plan.playerIds).toHaveLength(3)
  })
})
