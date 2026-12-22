import { describe, expect, it } from 'vitest'
import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
import { occupancyOf } from '../src/domain/occupancy.js'
import {
  DEFAULT_WEIGHTS,
  evaluateCandidates,
  levelTierOf,
  scoreCandidate,
  selectRoom,
  type SelectionCandidate,
  type SelectionContext,
} from '../src/allocation/selection.js'

const PROTECTED = new Set([3905084854, 1274288158])

type CandidateInput = Omit<Partial<SelectionCandidate>, 'occupancy' | 'levels' | 'unknownLevels'> & {
  players?: number
  levels?: number[]
  unknown?: number
}

const candidate = (over: CandidateInput = {}): SelectionCandidate => {
  const players = over.players ?? 0
  const levels = over.levels ?? []
  const unknown = over.unknown ?? 0
  return {
    roomId: over.roomId ?? 'r1',
    nodeId: over.nodeId ?? 'n1',
    occupancy: occupancyOf({ physicalPlayers: players, holds: [], now: 0 }),
    levels: new Set(levels),
    unknownLevels: unknown,
    nodeLoad: over.nodeLoad ?? 0,
    sameRegion: over.sameRegion ?? false,
    deferred: over.deferred ?? false,
  }
}

const context = (over: Partial<SelectionContext> = {}): SelectionContext => ({
  level: over.level,
  protectedLevels: over.protectedLevels ?? PROTECTED,
})

describe('level tiers', () => {
  it('still excludes a mixed room even when no level is protected', () => {
    const tier = levelTierOf(candidate({ levels: [1, 2] }), context({ protectedLevels: new Set() }))
    expect(tier).toBeUndefined()
  })

  it('keeps a known-level player out of a room on another level', () => {
    const tier = levelTierOf(candidate({ players: 2, levels: [7] }), context({ level: 42 }))
    expect(tier).toBeUndefined()
  })

  it('keeps a known-level player out of a room with unknown occupants', () => {
    const tier = levelTierOf(candidate({ players: 1, levels: [42], unknown: 1 }), context({ level: 42 }))
    expect(tier).toBeUndefined()
  })

  it('places a known-level player into a same-level room', () => {
    const tier = levelTierOf(candidate({ players: 2, levels: [42] }), context({ level: 42 }))
    expect(tier).toBe(0)
  })

  it('keeps non-protected players out of a protected room', () => {
    const tier = levelTierOf(candidate({ players: 2, levels: [3905084854] }), context({ level: 7 }))
    expect(tier).toBeUndefined()
  })

  it('keeps protected players out of a room holding another protected level', () => {
    const tier = levelTierOf(
      candidate({ players: 1, levels: [1274288158] }),
      context({ level: 3905084854 }),
    )
    expect(tier).toBeUndefined()
  })

  it('keeps protected levels out of automatic allocation even when a room is empty', () => {
    const tier = levelTierOf(candidate({ players: 0 }), context({ level: 3905084854 }))
    expect(tier).toBeUndefined()
  })

  it('refuses a protected player when occupants have unknown levels', () => {
    const tier = levelTierOf(
      candidate({ players: 1, levels: [], unknown: 1 }),
      context({ level: 3905084854 }),
    )
    expect(tier).toBeUndefined()
  })

  it('refuses a protected player when a room already mixes levels', () => {
    const tier = levelTierOf(
      candidate({ players: 2, levels: [1, 2] }),
      context({ level: 3905084854 }),
    )
    expect(tier).toBeUndefined()
  })

  it('allows a protected player into a clean same-level room as a lower tier', () => {
    const tier = levelTierOf(
      candidate({ players: 2, levels: [3905084854] }),
      context({ level: 3905084854 }),
    )
    expect(tier).toBeUndefined()
  })

  it('does not allocate a protected player into a room on another level', () => {
    const tier = levelTierOf(candidate({ players: 2, levels: [7] }), context({ level: 3905084854 }))
    expect(tier).toBeUndefined()
  })
})

describe('scoring', () => {
  it('prefers a room already on the player level', () => {
    const same = scoreCandidate(candidate({ players: 3, levels: [42] }), context({ level: 42 }), DEFAULT_WEIGHTS)
    const wrong = scoreCandidate(candidate({ players: 3, levels: [7] }), context({ level: 42 }), DEFAULT_WEIGHTS)
    expect(same).toBeGreaterThan(wrong)
  })

  it('prefers an empty room when the player level is unknown', () => {
    const empty = scoreCandidate(candidate({ players: 0 }), context({ level: undefined }), DEFAULT_WEIGHTS)
    const occupied = scoreCandidate(
      candidate({ players: 1, levels: [42] }),
      context({ level: undefined }),
      DEFAULT_WEIGHTS,
    )
    expect(empty).toBeGreaterThan(occupied)
  })

  it('penalises node load', () => {
    const idle = scoreCandidate(candidate({ players: 3, nodeLoad: 0 }), context({ level: 42 }), DEFAULT_WEIGHTS)
    const busy = scoreCandidate(candidate({ players: 3, nodeLoad: 1 }), context({ level: 42 }), DEFAULT_WEIGHTS)
    expect(idle).toBeGreaterThan(busy)
  })

  it('rewards the same region', () => {
    const local = scoreCandidate(candidate({ players: 3, sameRegion: true }), context({ level: 42 }), DEFAULT_WEIGHTS)
    const remote = scoreCandidate(candidate({ players: 3 }), context({ level: 42 }), DEFAULT_WEIGHTS)
    expect(local).toBeGreaterThan(remote)
  })

  it('prefers filling toward the configured target', () => {
    const nearTarget = scoreCandidate(candidate({ players: ROOM_CAPACITY - 3 }), context({ level: 42 }), DEFAULT_WEIGHTS)
    const tooEmpty = scoreCandidate(candidate({ players: 0 }), context({ level: 42 }), DEFAULT_WEIGHTS)
    expect(nearTarget).toBeGreaterThan(tooEmpty)
  })
})

describe('selection', () => {
  it('reports no_room for an empty candidate list', () => {
    expect(selectRoom([], context()).kind).toBe('none')
    expect(selectRoom([], context())).toMatchObject({ reason: 'no_room' })
  })

  it('skips a full room', () => {
    const outcome = selectRoom([candidate({ players: ROOM_CAPACITY })], context({ level: 42 }))
    expect(outcome).toMatchObject({ kind: 'none', reason: 'all_full' })
  })

  it('still considers a deferred room, because it may be the only one', () => {
    const outcome = selectRoom([candidate({ deferred: true })], context({ level: 42 }))
    expect(outcome).toMatchObject({ kind: 'selected', roomId: 'r1' })
  })

  it('ranks a deferred room below an otherwise equal one', () => {
    const outcome = selectRoom(
      [candidate({ roomId: 'backoff', deferred: true }), candidate({ roomId: 'fresh' })],
      context({ level: 42 }),
    )
    expect(outcome).toMatchObject({ kind: 'selected', roomId: 'fresh' })
  })

  it('reports level_blocked when every room is quarantined', () => {
    const outcome = selectRoom(
      [candidate({ players: 2, levels: [3905084854] })],
      context({ level: 7 }),
    )
    expect(outcome).toMatchObject({ kind: 'none', reason: 'level_blocked' })
  })

  it('never lets a wrong-level high-fill room outrank a same-level room', () => {
    const outcome = selectRoom(
      [
        candidate({ roomId: 'wrong', players: ROOM_CAPACITY - 1, levels: [7] }),
        candidate({ roomId: 'right', players: 1, levels: [42] }),
      ],
      context({ level: 42 }),
    )
    expect(outcome).toMatchObject({ kind: 'selected', roomId: 'right' })
  })

  it('reports level_blocked for a protected request regardless of candidate rooms', () => {
    const outcome = selectRoom(
      [
        candidate({ roomId: 'degraded', players: 3, levels: [7] }),
        candidate({ roomId: 'empty', players: 0 }),
      ],
      context({ level: 3905084854 }),
    )
    expect(outcome).toMatchObject({ kind: 'none', reason: 'level_blocked' })
  })

  it('is deterministic for equal scores', () => {
    const outcome = selectRoom(
      [candidate({ roomId: 'b' }), candidate({ roomId: 'a' })],
      context({ level: 42 }),
    )
    expect(outcome).toMatchObject({ roomId: 'a' })
  })

  it('discards candidates that cannot accept anyone', () => {
    const evaluations = evaluateCandidates(
      [candidate({ roomId: 'full', players: ROOM_CAPACITY })],
      context({ level: 42 }),
    )
    expect(evaluations).toEqual([])
  })
})

describe('occupancy level compatibility', () => {
  it('accepts any level into a genuinely empty room', async () => {
    const { occupancyAllowsLevel } = await import('../src/allocation/selection.js')
    expect(occupancyAllowsLevel(occupancyOf({ physicalPlayers: 0, holds: [], now: 0 }), 42)).toBe(true)
    expect(occupancyAllowsLevel(occupancyOf({ physicalPlayers: 0, holds: [], now: 0 }), undefined)).toBe(true)
  })

  it('rejects a room with unknown occupants or a different level', async () => {
    const { occupancyAllowsLevel } = await import('../src/allocation/selection.js')
    const unknown = occupancyOf({ physicalPlayers: 1, holds: [{ roomId: 'r1', playerId: 'h1', expiresAt: 10_000 }], now: 0 })
    expect(occupancyAllowsLevel(unknown, 42)).toBe(false)
    const other = occupancyOf({ physicalPlayers: 1, holds: [{ roomId: 'r1', playerId: 'h1', levelId: 7, expiresAt: 10_000 }], now: 0 })
    expect(occupancyAllowsLevel(other, 42)).toBe(false)
    expect(occupancyAllowsLevel(other, 7)).toBe(true)
  })
})
