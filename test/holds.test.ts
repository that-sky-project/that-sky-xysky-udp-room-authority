import { describe, expect, it } from 'vitest'
import { Effect } from 'effect'
import { makeAllocationHolds, type AllocationHoldsShape } from '../src/allocation/holds.js'

const withHolds = <A>(use: (holds: AllocationHoldsShape) => Effect.Effect<A>): Promise<A> =>
  Effect.runPromise(Effect.flatMap(makeAllocationHolds({ shadowTtlMs: 1_000 }), use))

const acquire = (holds: AllocationHoldsShape, playerId: string, roomId = 'r1', levelId?: number) =>
  holds.acquire({ playerId, roomId, nodeId: 'n1', now: 0, ...(levelId === undefined ? {} : { levelId }) })

describe('acquiring holds', () => {
  it('takes a shadow hold bounded by the shadow lifetime', async () => {
    const hold = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        return yield* holds.get('p1', 999)
      }),
    )
    expect(hold?.state).toBe('shadow')
    expect(hold?.expiresAt).toBe(1_000)
  })

  it('refuses a second hold for the same player', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        const first = yield* acquire(holds, 'p1', 'r1')
        const second = yield* acquire(holds, 'p1', 'r2')
        return { first, second }
      }),
    )
    expect(result).toEqual({ first: true, second: false })
  })

  it('allows a new hold once the previous one lapsed', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1', 'r1')
        const again = yield* holds.acquire({ playerId: 'p1', roomId: 'r2', nodeId: 'n1', now: 2_000 })
        return again
      }),
    )
    expect(result).toBe(true)
  })

  it('reports nothing for a lapsed hold', async () => {
    const hold = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        return yield* holds.get('p1', 5_000)
      }),
    )
    expect(hold).toBeUndefined()
  })
})

describe('confirming a hold', () => {
  it('takes the deadline from the node', async () => {
    const hold = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        yield* holds.confirm({ playerId: 'p1', roomId: 'r1', expiresAt: 30_000, now: 100 })
        return yield* holds.get('p1', 1_000)
      }),
    )
    expect(hold?.state).toBe('confirmed')
    expect(hold?.expiresAt).toBe(30_000)
  })

  it('refuses a confirmation for another room', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1', 'r1')
        return yield* holds.confirm({ playerId: 'p1', roomId: 'r2', expiresAt: 30_000, now: 100 })
      }),
    )
    expect(result).toBe(false)
  })

  it('drops the hold when the node lease is already expired', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        const confirmed = yield* holds.confirm({ playerId: 'p1', roomId: 'r1', expiresAt: 50, now: 100 })
        const after = yield* holds.get('p1', 100)
        return { confirmed, after }
      }),
    )
    expect(result.confirmed).toBe(false)
    expect(result.after).toBeUndefined()
  })

  it('refuses a non-integer lease', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        return yield* holds.confirm({ playerId: 'p1', roomId: 'r1', expiresAt: 1.5, now: 0 })
      }),
    )
    expect(result).toBe(false)
  })

  it('exposes only confirmed holds through confirmed()', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        const shadow = yield* holds.confirmed('p1', 0)
        yield* holds.confirm({ playerId: 'p1', roomId: 'r1', expiresAt: 5_000, now: 0 })
        const confirmed = yield* holds.confirmed('p1', 0)
        return { shadow, confirmed }
      }),
    )
    expect(result.shadow).toBeUndefined()
    expect(result.confirmed?.state).toBe('confirmed')
  })
})

describe('occupancy contribution', () => {
  it('exposes live holds as outstanding promises', async () => {
    const outstanding = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1', 'r1', 42)
        yield* acquire(holds, 'p2', 'r1')
        yield* acquire(holds, 'p3', 'r2', 7)
        return yield* holds.outstanding(0)
      }),
    )
    expect(outstanding).toHaveLength(3)
    expect(outstanding.find((hold) => hold.playerId === 'p1')?.levelId).toBe(42)
  })

  it('filters holds by room', async () => {
    const holds = await withHolds((value) =>
      Effect.gen(function* () {
        yield* acquire(value, 'p1', 'r1')
        yield* acquire(value, 'p2', 'r2')
        return yield* value.holdsFor('r1', 0)
      }),
    )
    expect(holds.map((hold) => hold.playerId)).toEqual(['p1'])
  })

  it('counts only live holds', async () => {
    const counts = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        yield* acquire(holds, 'p2')
        const now = yield* holds.count(500)
        const later = yield* holds.count(5_000)
        return { now, later }
      }),
    )
    expect(counts).toEqual({ now: 2, later: 0 })
  })
})

describe('release and sweep', () => {
  it('releases one player', async () => {
    const result = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        const released = yield* holds.release('p1')
        const again = yield* holds.release('p1')
        return { released, again }
      }),
    )
    expect(result).toEqual({ released: true, again: false })
  })

  it('sweeps lapsed holds and reports how many were removed', async () => {
    const removed = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        yield* acquire(holds, 'p2')
        return yield* holds.sweep(5_000)
      }),
    )
    expect(removed).toBe(2)
  })

  it('drops everything on stop', async () => {
    const count = await withHolds((holds) =>
      Effect.gen(function* () {
        yield* acquire(holds, 'p1')
        yield* holds.stop()
        return yield* holds.count(0)
      }),
    )
    expect(count).toBe(0)
  })
})
