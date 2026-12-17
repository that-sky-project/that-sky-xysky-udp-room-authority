import { describe, expect, it } from 'vitest'
import { Effect, Exit, Fiber } from 'effect'
import {
  CommandError,
  makePendingCommands,
  type Ack,
  type PendingCommandsShape,
} from '../src/node/pending-commands.js'
import { ResultCode } from '@that-sky/qwd-protocol'

const withPending = <A, E>(
  options: { timeoutMs?: number; maxPending?: number },
  use: (pending: PendingCommandsShape) => Effect.Effect<A, E>,
): Promise<A> =>
  Effect.runPromise(
    Effect.flatMap(
      makePendingCommands({ timeoutMs: options.timeoutMs ?? 500, maxPending: options.maxPending ?? 10 }),
      use,
    ),
  )

/** Wait until a captured send has produced an id. */
const waitForId = (sink: Array<{ id: number }>): Effect.Effect<number> =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 100; attempt += 1) {
      const id = sink[0]?.id
      if (id !== undefined) return id
      yield* Effect.sleep(1)
    }
    return yield* Effect.die(new Error('send never ran'))
  })

/** A send that records the frame and never fails. */
const capturing = (sink: Array<{ id: number; op: unknown }>) =>
  (frame: { _tag: 'command'; v: 2; id: number; op: Readonly<Record<string, unknown>> }) =>
    Effect.sync(() => {
      sink.push({ id: frame.id, op: frame.op })
    })

describe('command correlation', () => {
  it('completes a command when its ack arrives', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const result = await withPending({}, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: { roomId: 'r1' }, send: capturing(sent) })
          .pipe(Effect.forkChild)
        const id = yield* waitForId(sent)
        yield* pending.resolve({ id, code: 0 }, 'n1')
        return yield* Fiber.join(fiber)
      }),
    )
    expect(result.code).toBe(0)
  })

  it('refuses an ack from a node the command was not sent to', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const result = await withPending({ timeoutMs: 100 }, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(sent) })
          .pipe(Effect.result, Effect.forkChild)
        const id = yield* waitForId(sent)
        const rejected = yield* pending.resolve({ id, code: 0 }, 'n2')
        const outcome = yield* Fiber.join(fiber)
        return { rejected, outcome }
      }),
    )
    expect(result.rejected).toBe(false)
    expect(result.outcome._tag).toBe('Failure')
  })

  it('times out a command that is never acknowledged', async () => {
    const result = await withPending({ timeoutMs: 50 }, (pending) =>
      pending
        .send({ nodeId: 'n1', command: 'move.prepare', payload: {}, send: capturing([]) })
        .pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') {
      const error = result.failure as CommandError
      expect(error.code).toBe(ResultCode.NODE_TIMEOUT)
    }
  })

  it('fails the waiter when the transport write fails', async () => {
    const result = await withPending({}, (pending) =>
      pending
        .send({
          nodeId: 'n1',
          command: 'room.reserve',
          payload: {},
          send: () =>
            Effect.fail(
              new CommandError({ message: 'socket closed', code: ResultCode.NODE_UNAVAILABLE, nodeId: 'n1' }),
            ),
        })
        .pipe(Effect.result),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NODE_UNAVAILABLE)
  })

  it('only completes a command once', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const result = await withPending({ timeoutMs: 200 }, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(sent) })
          .pipe(Effect.forkChild)
        const id = yield* waitForId(sent)
        const first = yield* pending.resolve({ id, code: 0 }, 'n1')
        const second = yield* pending.resolve({ id, code: 1 }, 'n1')
        yield* Fiber.join(fiber)
        return { first, second }
      }),
    )
    expect(result).toEqual({ first: true, second: false })
  })

  it('never reuses a live command id', async () => {
    const first: Array<{ id: number; op: unknown }> = []
    const second: Array<{ id: number; op: unknown }> = []
    const ids = await withPending({ timeoutMs: 200 }, (pending) =>
      Effect.gen(function* () {
        const a = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(first) })
          .pipe(Effect.forkChild)
        yield* Effect.yieldNow
        const b = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(second) })
          .pipe(Effect.forkChild)
        const idA = yield* waitForId(first)
        const secondCopy: Array<{ id: number }> = second
        const idB = yield* waitForId(secondCopy)
        const allocated = [idA, idB]
        yield* pending.resolve({ id: idA, code: 0 }, 'n1')
        yield* pending.resolve({ id: idB, code: 0 }, 'n1')
        yield* Fiber.join(a)
        yield* Fiber.join(b)
        return allocated
      }),
    )
    expect(ids[0]).not.toBe(ids[1])
    expect(ids.every((id) => typeof id === 'number' && id >= 1)).toBe(true)
  })

  it('refuses a new command once capacity is exhausted', async () => {
    const result = await withPending({ timeoutMs: 200, maxPending: 1 }, (pending) =>
      Effect.gen(function* () {
        const sent: Array<{ id: number; op: unknown }> = []
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(sent) })
          .pipe(Effect.forkChild)
        const id = yield* waitForId(sent)
        const overflow = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing([]) })
          .pipe(Effect.result)
        yield* pending.resolve({ id, code: 0 }, 'n1')
        yield* Fiber.join(fiber)
        return overflow
      }),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.code).toBe(ResultCode.NO_CAPACITY)
  })

  it('fails every waiter on shutdown', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const result = await withPending({ timeoutMs: 5_000 }, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(sent) })
          .pipe(Effect.result, Effect.forkChild)
        yield* waitForId(sent)
        yield* pending.close(
          new CommandError({ message: 'shutting down', code: ResultCode.NODE_UNAVAILABLE }),
        )
        return yield* Fiber.join(fiber)
      }),
    )
    expect(result._tag).toBe('Failure')
    if (result._tag === 'Failure') expect(result.failure.message).toBe('shutting down')
  })

  it('rejects a new command after shutdown', async () => {
    const result = await withPending({}, (pending) =>
      Effect.gen(function* () {
        yield* pending.close(
          new CommandError({ message: 'shutting down', code: ResultCode.NODE_UNAVAILABLE }),
        )
        return yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing([]) })
          .pipe(Effect.exit)
      }),
    )
    expect(Exit.isFailure(result)).toBe(true)
  })

  it('reports the number of outstanding commands', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const count = await withPending({ timeoutMs: 200 }, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.resync', payload: {}, send: capturing(sent) })
          .pipe(Effect.forkChild)
        const id = yield* waitForId(sent)
        const during = yield* pending.size()
        yield* pending.resolve({ id, code: 0 }, 'n1')
        yield* Fiber.join(fiber)
        const after = yield* pending.size()
        return { during, after }
      }),
    )
    expect(count).toEqual({ during: 1, after: 0 })
  })
})

describe('ack payloads', () => {
  it('passes the ack data through unchanged', async () => {
    const sent: Array<{ id: number; op: unknown }> = []
    const ack: Ack = { id: 0, code: 0, data: { expiresAt: 12345, slots: 3 } }
    const result = await withPending({}, (pending) =>
      Effect.gen(function* () {
        const fiber = yield* pending
          .send({ nodeId: 'n1', command: 'room.reserve', payload: {}, send: capturing(sent) })
          .pipe(Effect.forkChild)
        const id = yield* waitForId(sent)
        yield* pending.resolve({ ...ack, id }, 'n1')
        return yield* Fiber.join(fiber)
      }),
    )
    expect(result.data).toEqual({ expiresAt: 12345, slots: 3 })
  })
})
