import { describe, expect, it } from 'vitest'
import { ROOM_CAPACITY } from '@that-sky/qwd-protocol'
import { occupancyOf, withPhysicalLevels, type OutstandingHold } from '../src/domain/occupancy.js'
import { claimOnce, compareObservation, isLevelChange } from '../src/domain/generation.js'

const hold = (over: Partial<OutstandingHold> = {}): OutstandingHold => ({
  roomId: 'r1',
  playerId: 'p1',
  expiresAt: 2_000,
  ...over,
})

describe('occupancy', () => {
  it('counts physical players and live holds once each', () => {
    const view = occupancyOf({
      physicalPlayers: 3,
      holds: [hold(), hold({ playerId: 'p2' })],
      now: 1_000,
    })
    expect(view.physical).toBe(3)
    expect(view.reserved).toBe(2)
    expect(view.effective).toBe(5)
    expect(view.available).toBe(ROOM_CAPACITY - 5)
  })

  it('ignores a lapsed hold even if its timer never fired', () => {
    const view = occupancyOf({ physicalPlayers: 3, holds: [hold({ expiresAt: 999 })], now: 1_000 })
    expect(view.reserved).toBe(0)
    expect(view.available).toBe(ROOM_CAPACITY - 3)
  })

  it('counts one player once despite duplicate holds', () => {
    const view = occupancyOf({ physicalPlayers: 0, holds: [hold(), hold({})], now: 0 })
    expect(view.reserved).toBe(1)
  })

  it('never reports availability below zero', () => {
    const holds = Array.from({ length: 12 }, (_, index) => hold({ playerId: `p${index}` }))
    const view = occupancyOf({ physicalPlayers: 8, holds, now: 0 })
    expect(view.available).toBe(0)
    expect(view.effective).toBeLessThanOrEqual(ROOM_CAPACITY)
  })

  it('clamps an impossible physical count from a confused node', () => {
    expect(occupancyOf({ physicalPlayers: 99, holds: [], now: 0 }).physical).toBe(ROOM_CAPACITY)
    expect(occupancyOf({ physicalPlayers: -1, holds: [], now: 0 }).physical).toBe(0)
  })

  it('separates unknown levels from known ones', () => {
    const view = occupancyOf({
      physicalPlayers: 2,
      holds: [hold({ levelId: 42 }), hold({ playerId: 'p2' })],
      now: 0,
    })
    expect(view.levels).toEqual(new Set([42]))
    expect(view.unknownLevels).toBe(1)
  })

  it('merges physical levels into the same composition', () => {
    const base = occupancyOf({ physicalPlayers: 1, holds: [], now: 0 })
    const merged = withPhysicalLevels(base, new Set([7]), 2)
    expect(merged.levels).toEqual(new Set([7]))
    expect(merged.unknownLevels).toBe(2)
  })
})

describe('observation ordering', () => {
  it('accepts the first observation', () => {
    expect(compareObservation(undefined, {}).accepted).toBe(true)
  })

  it('rejects a different session', () => {
    const verdict = compareObservation(
      { sessionId: 'a', lvSeq: 5 },
      { sessionId: 'b', lvSeq: 6 },
    )
    expect(verdict).toEqual({ accepted: false, reason: 'session_mismatch' })
  })

  it('rejects a generation that went backwards', () => {
    const verdict = compareObservation(
      { sessionId: 'a', lvSeq: 5 },
      { sessionId: 'a', lvSeq: 4 },
    )
    expect(verdict).toEqual({ accepted: false, reason: 'old_generation' })
  })

  it('accepts a wrap from 255 to 0', () => {
    const verdict = compareObservation(
      { sessionId: 'a', lvSeq: 255 },
      { sessionId: 'a', lvSeq: 0 },
    )
    expect(verdict.accepted).toBe(true)
  })

  it('rejects two levels inside one generation', () => {
    const verdict = compareObservation(
      { sessionId: 'a', lvSeq: 5, levelId: 1 },
      { sessionId: 'a', lvSeq: 5, levelId: 2 },
    )
    expect(verdict).toEqual({ accepted: false, reason: 'conflicting_level' })
  })

  it('never treats two unknown sessions as the same connection', () => {
    const verdict = compareObservation(
      { lvSeq: 9 },
      { lvSeq: 1 },
    )
    expect(verdict.accepted).toBe(true)
  })

  it('cannot order generations without a session', () => {
    const verdict = compareObservation(
      { sessionId: 'a', lvSeq: 9 },
      { lvSeq: 1 },
    )
    expect(verdict.accepted).toBe(true)
  })
})

describe('level change', () => {
  it('ignores a transition to or from unknown', () => {
    expect(isLevelChange(undefined, 5)).toBe(false)
    expect(isLevelChange(5, undefined)).toBe(false)
    expect(isLevelChange(5, 5)).toBe(false)
  })

  it('detects a real change', () => {
    expect(isLevelChange(5, 6)).toBe(true)
  })
})

describe('claimOnce', () => {
  it('releases a slot exactly once', () => {
    const claimed = new Set<string>()
    expect(claimOnce(claimed, 'p1')).toBe(true)
    expect(claimOnce(claimed, 'p1')).toBe(false)
  })
})
