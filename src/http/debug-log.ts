import { Context, Effect, Layer, Ref } from 'effect'

/**
 * Operational event log.
 *
 * A bounded ring buffer of what the manager decided and why. This exists because
 * a room manager's failures are almost never a single error: they are a sequence
 * like "room went stale, plan was skipped, the fallback target was busy". Logs
 * answer "what happened"; this answers "in what order".
 *
 * Bounded on purpose. An unbounded buffer is a memory leak that only shows up
 * under the load where the history would be most useful.
 */

export type EventCategory =
  | 'allocation'
  | 'move'
  | 'level'
  | 'room'
  | 'player'
  | 'node'
  | 'telemetry'

export interface DebugEvent {
  readonly id: number
  readonly at: number
  readonly category: EventCategory
  readonly event: string
  readonly message: string
  readonly roomId?: string | undefined
  readonly nodeId?: string | undefined
  readonly playerIds?: ReadonlyArray<string> | undefined
  readonly data?: Readonly<Record<string, unknown>> | undefined
}

export interface DebugEventInput {
  readonly category: EventCategory
  readonly event: string
  readonly message: string
  readonly roomId?: string | undefined
  readonly nodeId?: string | undefined
  readonly playerIds?: ReadonlyArray<string> | undefined
  readonly data?: Readonly<Record<string, unknown>> | undefined
}

export interface DebugQuery {
  readonly limit?: number | undefined
  readonly since?: number | undefined
  readonly category?: string | undefined
  readonly roomId?: string | undefined
  readonly playerId?: string | undefined
}

export interface DebugPage {
  readonly entries: ReadonlyArray<DebugEvent>
  /** Pass this back as `since` to poll for what happened next. */
  readonly nextSince: number
  readonly oldestId: number | null
  readonly newestId: number | null
  readonly buffered: number
  readonly capacity: number
  /** True when `since` predates the buffer, so some events are already gone. */
  readonly truncated: boolean
}

export interface DebugLogShape {
  readonly record: (input: DebugEventInput) => Effect.Effect<void>
  readonly list: (query: DebugQuery) => Effect.Effect<DebugPage>
  readonly size: () => Effect.Effect<number>
}

export class DebugLog extends Context.Service<DebugLog, DebugLogShape>()('qwd/DebugLog') {}

const MAX_LIMIT = 1_000
const DEFAULT_LIMIT = 200

interface LogState {
  readonly entries: ReadonlyArray<DebugEvent>
  readonly nextId: number
}

export const makeDebugLog = (capacity: number) =>
  Effect.gen(function* () {
    const bounded = Math.max(1, Math.trunc(capacity))
    const ref = yield* Ref.make<LogState>({ entries: [], nextId: 1 })

    const record: DebugLogShape['record'] = (input) =>
      Ref.update(ref, (state) => {
        const entry: DebugEvent = { id: state.nextId, at: Date.now(), ...input }
        // Appending and trimming keeps the buffer a pure value, which makes
        // paging a simple slice rather than modular index arithmetic.
        const entries = [...state.entries, entry]
        return {
          entries: entries.length > bounded ? entries.slice(entries.length - bounded) : entries,
          nextId: state.nextId + 1,
        }
      })

    const list: DebugLogShape['list'] = (query) =>
      Effect.map(Ref.get(ref), (state) => {
        const limit = Math.min(MAX_LIMIT, Math.max(1, Math.trunc(query.limit ?? DEFAULT_LIMIT)))
        const since = query.since !== undefined && Number.isFinite(query.since) ? query.since : undefined
        const category = query.category?.trim() || undefined
        const roomId = query.roomId?.trim() || undefined
        const playerId = query.playerId?.trim() || undefined

        const oldestId = state.entries[0]?.id ?? null
        const newestId = state.entries[state.entries.length - 1]?.id ?? null

        const filtered = state.entries.filter((entry) => {
          if (since !== undefined && entry.id <= since) return false
          if (category !== undefined && entry.category !== category) return false
          if (roomId !== undefined && entry.roomId !== roomId) return false
          if (playerId !== undefined && !(entry.playerIds?.includes(playerId) ?? false)) return false
          return true
        })
        const entries = filtered.length > limit ? filtered.slice(filtered.length - limit) : filtered
        const last = entries[entries.length - 1]

        return {
          entries,
          nextSince: last?.id ?? since ?? newestId ?? 0,
          oldestId,
          newestId,
          buffered: state.entries.length,
          capacity: bounded,
          truncated: since !== undefined && oldestId !== null && since < oldestId - 1,
        }
      })

    const size: DebugLogShape['size'] = () => Effect.map(Ref.get(ref), (state) => state.entries.length)

    return { record, list, size } satisfies DebugLogShape
  })

export const debugLogLayer = (capacity: number) => Layer.effect(DebugLog, makeDebugLog(capacity))
