import { Context, Effect, Layer, Ref } from 'effect'
import type { OutstandingHold } from '../domain/occupancy.js'

/**
 * Allocation holds.
 *
 * An allocation is a promise with a lifetime: the manager tells a client which
 * room to join, and until that client arrives the seat must stay reserved. Two
 * separate clocks matter and conflating them is a bug:
 *
 *   - the *shadow* hold exists between "we chose this room" and "the node agreed
 *     to hold the seat". It is short, and it exists only so two concurrent
 *     requests for the same player cannot both pick the same seat.
 *   - the *confirmed* hold is the node's lease, and its deadline comes from the
 *     node, never from a local guess. If the manager invented a longer deadline
 *     the room would appear full to the node while still advertised as free.
 *
 * A player has at most one hold. A second request for the same player reuses or
 * replaces it rather than stacking, which is why the key is the player.
 */

export type HoldState = 'shadow' | 'confirmed'

export interface AllocationHold {
  readonly playerId: string
  readonly roomId: string
  readonly nodeId: string
  readonly levelId?: number | undefined
  readonly state: HoldState
  readonly expiresAt: number
  readonly createdAt: number
}

export interface AllocationHoldOptions {
  /** Lifetime of a shadow hold, until the node's lease arrives. */
  readonly shadowTtlMs: number
}

export interface AllocationHoldsShape {
  /** A hold that has not lapsed. */
  readonly get: (playerId: string, now: number) => Effect.Effect<AllocationHold | undefined>
  /** The hold only if the node has confirmed it. */
  readonly confirmed: (playerId: string, now: number) => Effect.Effect<AllocationHold | undefined>
  /** Take a shadow hold if the player has none; false when one already exists. */
  readonly acquire: (input: {
    readonly playerId: string
    readonly roomId: string
    readonly nodeId: string
    readonly levelId?: number | undefined
    readonly now: number
    readonly expiresAt?: number | undefined
  }) => Effect.Effect<boolean>
  /**
   * Replace a shadow hold with the node's lease.
   *
   * Returns false when the hold is gone, belongs to another room, or the lease
   * is already expired: in all three cases the seat is no longer promised.
   */
  readonly confirm: (input: {
    readonly playerId: string
    readonly roomId: string
    readonly expiresAt: number
    readonly now: number
  }) => Effect.Effect<boolean>
  readonly release: (playerId: string) => Effect.Effect<boolean>
  /** Holds for one room, expired ones excluded. */
  readonly holdsFor: (roomId: string, now: number) => Effect.Effect<ReadonlyArray<OutstandingHold>>
  /** Every live hold, for the occupancy fold. */
  readonly outstanding: (now: number) => Effect.Effect<ReadonlyArray<OutstandingHold>>
  readonly count: (now: number) => Effect.Effect<number>
  /** Drop lapsed holds; returns how many were removed. */
  readonly sweep: (now: number) => Effect.Effect<number>
  readonly stop: () => Effect.Effect<void>
}

export class AllocationHolds extends Context.Service<AllocationHolds, AllocationHoldsShape>()(
  'qwd/AllocationHolds',
) {}

export const makeAllocationHolds = (options: AllocationHoldOptions) =>
  Effect.gen(function* () {
    const holds = yield* Ref.make<ReadonlyMap<string, AllocationHold>>(new Map())
    const stopped = yield* Ref.make(false)

    /** Drop lapsed holds so callers never have to special-case them. */
    const live = (map: ReadonlyMap<string, AllocationHold>, now: number): ReadonlyMap<string, AllocationHold> => {
      let changed = false
      const next = new Map<string, AllocationHold>()
      for (const [playerId, hold] of map) {
        if (hold.expiresAt <= now) {
          changed = true
          continue
        }
        next.set(playerId, hold)
      }
      return changed ? next : map
    }

    const get: AllocationHoldsShape['get'] = (playerId, now) =>
      Effect.map(Ref.get(holds), (map) => {
        const hold = map.get(playerId)
        return hold !== undefined && hold.expiresAt > now ? hold : undefined
      })

    const confirmed: AllocationHoldsShape['confirmed'] = (playerId, now) =>
      Effect.map(get(playerId, now), (hold) => (hold?.state === 'confirmed' ? hold : undefined))

    const acquire: AllocationHoldsShape['acquire'] = (input) =>
      Ref.modify(holds, (map: ReadonlyMap<string, AllocationHold>): readonly [boolean, ReadonlyMap<string, AllocationHold>] => {
        const current = live(map, input.now)
        if (current.get(input.playerId) !== undefined) return [false, current]
        const hold: AllocationHold = {
          playerId: input.playerId,
          roomId: input.roomId,
          nodeId: input.nodeId,
          ...(input.levelId !== undefined ? { levelId: input.levelId } : {}),
          state: 'shadow',
          expiresAt: input.expiresAt ?? input.now + options.shadowTtlMs,
          createdAt: input.now,
        }
        return [true, new Map(current).set(input.playerId, hold)]
      })

    const confirm: AllocationHoldsShape['confirm'] = (input) =>
      Ref.modify(holds, (map: ReadonlyMap<string, AllocationHold>): readonly [boolean, ReadonlyMap<string, AllocationHold>] => {
        const current = live(map, input.now)
        const hold = current.get(input.playerId)
        if (hold === undefined || hold.roomId !== input.roomId) return [false, current]
        if (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= input.now) {
          // A lease that has already lapsed tells us nothing: drop the hold so
          // the seat is immediately reusable.
          const next = new Map(current)
          next.delete(input.playerId)
          return [false, next]
        }
        const next = new Map(current)
        next.set(input.playerId, { ...hold, state: 'confirmed', expiresAt: input.expiresAt })
        return [true, next]
      })

    const release: AllocationHoldsShape['release'] = (playerId) =>
      Ref.modify(holds, (map: ReadonlyMap<string, AllocationHold>): readonly [boolean, ReadonlyMap<string, AllocationHold>] => {
        if (!map.has(playerId)) return [false, map]
        const next = new Map(map)
        next.delete(playerId)
        return [true, next]
      })

    const holdsFor: AllocationHoldsShape['holdsFor'] = (roomId, now) =>
      Effect.map(Ref.get(holds), (map) =>
        [...live(map, now).values()]
          .filter((hold) => hold.roomId === roomId)
          .map(toOutstanding),
      )

    const outstanding: AllocationHoldsShape['outstanding'] = (now) =>
      Effect.map(Ref.get(holds), (map) => [...live(map, now).values()].map(toOutstanding))

    const count: AllocationHoldsShape['count'] = (now) =>
      Effect.map(Ref.get(holds), (map) => live(map, now).size)

    const sweep: AllocationHoldsShape['sweep'] = (now) =>
      Ref.modify(holds, (map: ReadonlyMap<string, AllocationHold>): readonly [number, ReadonlyMap<string, AllocationHold>] => {
        const next = live(map, now)
        return [map.size - next.size, next]
      })

    const stop: AllocationHoldsShape['stop'] = () =>
      Effect.gen(function* () {
        const already = yield* Ref.getAndSet(stopped, true)
        if (already) return
        yield* Ref.set(holds, new Map())
      })

    return { get, confirmed, acquire, confirm, release, holdsFor, outstanding, count, sweep, stop } satisfies AllocationHoldsShape
  })

const toOutstanding = (hold: AllocationHold): OutstandingHold => ({
  roomId: hold.roomId,
  playerId: hold.playerId,
  ...(hold.levelId !== undefined ? { levelId: hold.levelId } : {}),
  expiresAt: hold.expiresAt,
})

export const allocationHoldsLayer = (options: AllocationHoldOptions) =>
  Layer.effect(AllocationHolds, makeAllocationHolds(options))
