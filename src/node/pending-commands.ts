import { Context, Deferred, Effect, Layer, Ref, Schema } from 'effect'
import {
  MIN_COMMAND_ID,
  ResultCode,
  commandFrame,
  type CommandFrame,
  type ManagerCommand,
  type ManagerCommandTag,
} from '@that-sky/qwd-protocol'

/**
 * Command/ack correlation.
 *
 * A manager command is a round trip over a socket that can stall, so every send
 * needs a deadline, a way to cancel, and a guarantee that a late ack does not
 * complete a different command. Three rules keep that honest:
 *
 *   - ids are allocated from one sequence and never reused while live
 *   - an ack is accepted only from the node the command was addressed to
 *   - a command completes exactly once: ack, timeout and cancellation race, and
 *     the first to arrive wins while the others become no-ops
 *
 * The previous implementation also had to cope with an ack arriving before the
 * transport reported the send complete. Here the send and the wait share one
 * `Deferred`, so ordering between them no longer matters.
 */

/** A command that could not be correlated with a successful ack. */
export class CommandError extends Schema.TaggedError<CommandError>()('CommandError', {
  message: Schema.String,
  code: Schema.Number,
  /** The node the command was addressed to, when known. */
  nodeId: Schema.optional(Schema.String),
  commandId: Schema.optional(Schema.Number),
}) {}

/** The ack a node returned for one command. */
export interface Ack {
  readonly id: number
  readonly code: number
  readonly message?: string | undefined
  readonly data?: Readonly<Record<string, unknown>> | undefined
}

interface PendingEntry {
  readonly id: number
  readonly nodeId: string
  readonly command: string
  readonly deferred: Deferred.Deferred<Ack, CommandError>
  readonly startedAt: number
}
export interface PendingOptions {
  /** How long to wait for an ack before failing the command. */
  readonly timeoutMs: number
  /** Upper bound on outstanding commands. */
  readonly maxPending: number
}

export interface PendingCommandsShape {
  /**
   * Send one command and wait for its ack.
   *
   * `send` receives the frame with the id already attached and is expected
   * to write it to the node's transport. It may complete before or after the
   * ack arrives.
   */
  readonly send: (input: {
    readonly nodeId: string
    readonly command: ManagerCommandTag
    readonly payload: Readonly<Record<string, unknown>>
    readonly send: (frame: CommandFrame) => Effect.Effect<void, CommandError>
  }) => Effect.Effect<Ack, CommandError>
  /** Resolve a command from an inbound ack. Returns false when nothing matched. */
  readonly resolve: (ack: Ack, fromNodeId: string) => Effect.Effect<boolean>
  /**
   * Fail every outstanding command addressed to one node.
   *
   * Called when that node's socket drops: the peer can no longer answer, so a
   * waiter should fail immediately instead of burning the full timeout.
   */
  readonly failNode: (nodeId: string, error: CommandError) => Effect.Effect<number>
  /** Fail every outstanding command, used on shutdown. */
  readonly close: (error: CommandError) => Effect.Effect<void>
  readonly size: () => Effect.Effect<number>
}

export class PendingCommands extends Context.Service<PendingCommands, PendingCommandsShape>()(
  'qwd/PendingCommands',
) {}

const unavailable = (message: string, nodeId?: string): CommandError =>
  new CommandError({ message, code: ResultCode.NODE_UNAVAILABLE, ...(nodeId === undefined ? {} : { nodeId }) })

export const makePendingCommands = (options: PendingOptions) =>
  Effect.gen(function* () {
    const entries = yield* Ref.make<ReadonlyMap<number, PendingEntry>>(new Map())
    const sequence = yield* Ref.make(MIN_COMMAND_ID)
    const closed = yield* Ref.make<CommandError | undefined>(undefined)

    /** Allocate an id that no live command holds, wrapping safely. */
    const nextId: Effect.Effect<number> = Effect.gen(function* () {
      const current = yield* Ref.get(entries)
      let candidate = yield* Ref.updateAndGet(sequence, (value) =>
        value >= Number.MAX_SAFE_INTEGER ? MIN_COMMAND_ID : value + 1,
      )
      while (current.has(candidate)) {
        candidate = yield* Ref.updateAndGet(sequence, (value) =>
          value >= Number.MAX_SAFE_INTEGER ? MIN_COMMAND_ID : value + 1,
        )
      }
      return candidate
    })

    const send: PendingCommandsShape['send'] = (input) =>
      Effect.gen(function* () {
        const shutdown = yield* Ref.get(closed)
        if (shutdown !== undefined) return yield* shutdown

        const outstanding = yield* Ref.get(entries)
        if (outstanding.size >= options.maxPending) {
          return yield* new CommandError({
            message: 'too many pending node commands',
            code: ResultCode.NO_CAPACITY,
            nodeId: input.nodeId,
          })
        }

        const id = yield* nextId
        const deferred = yield* Deferred.make<Ack, CommandError>()
        const entry: PendingEntry = {
          id,
          nodeId: input.nodeId,
          command: input.command,
          deferred,
          startedAt: Date.now(),
        }
        yield* Ref.update(entries, (value) => new Map(value).set(id, entry))

        const envelope = commandFrame(id, {
          _tag: input.command,
          ...input.payload,
        } as unknown as ManagerCommand)

        // The write runs detached from this waiter: the caller must not depend
        // on the transport reporting completion, and a shutdown that interrupts
        // the waiter must not abandon a half-written command silently. A failed
        // write fails the waiter through the same Deferred an ack would use.
        yield* input.send(envelope).pipe(
          Effect.catch((error: CommandError) => Deferred.fail(deferred, error)),
          Effect.forkDetach,
          Effect.asVoid,
        )

        const wait = Deferred.await(deferred)
        const timedOut = new CommandError({
          message: `node command ${input.command} timed out`,
          code: ResultCode.NODE_TIMEOUT,
          nodeId: input.nodeId,
          commandId: id,
        })

        return yield* wait.pipe(
          Effect.timeoutOrElse({
            duration: options.timeoutMs,
            orElse: () => Effect.fail(timedOut),
          }),
          Effect.ensuring(
            Ref.update(entries, (value) => {
              const next = new Map(value)
              next.delete(id)
              return next
            }),
          ),
        )
      })

    const resolve: PendingCommandsShape['resolve'] = (ack, fromNodeId) =>
      Effect.gen(function* () {
        const outstanding = yield* Ref.get(entries)
        const entry = outstanding.get(ack.id)
        if (entry === undefined) return false
        // An ack is only meaningful from the node the command went to.
        if (entry.nodeId !== fromNodeId) return false
        const completed = yield* Deferred.succeed(entry.deferred, ack)
        return completed
      })

    const failNode: PendingCommandsShape['failNode'] = (nodeId, error) =>
      Effect.gen(function* () {
        const outstanding = yield* Ref.get(entries)
        const doomed: PendingEntry[] = []
        for (const entry of outstanding.values()) {
          if (entry.nodeId === nodeId) doomed.push(entry)
        }
        if (doomed.length === 0) return 0
        yield* Ref.update(entries, (value) => {
          const next = new Map(value)
          for (const entry of doomed) next.delete(entry.id)
          return next
        })
        yield* Effect.forEach(
          doomed,
          (entry) => Deferred.fail(entry.deferred, error),
          { discard: true },
        )
        return doomed.length
      })

    const close: PendingCommandsShape['close'] = (error) =>
      Effect.gen(function* () {
        yield* Ref.set(closed, error)
        const outstanding = yield* Ref.get(entries)
        yield* Ref.set(entries, new Map())
        yield* Effect.forEach(
          [...outstanding.values()],
          (entry) => Deferred.fail(entry.deferred, error),
          { discard: true },
        )
      })

    const size: PendingCommandsShape['size'] = () => Effect.map(Ref.get(entries), (value) => value.size)

    return { send, resolve, failNode, close, size } satisfies PendingCommandsShape
  })

export const pendingCommandsLayer = (options: PendingOptions) =>
  Layer.effect(PendingCommands, makePendingCommands(options))

export { unavailable, ResultCode }
