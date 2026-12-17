import { Context, Effect, Layer } from 'effect'
import { ResultCode, commandFrame, encodeFrame, type ManagerCommandTag } from '@that-sky/qwd-protocol'
import {
  CommandError,
  PendingCommands,
  type Ack,
  type PendingCommandsShape,
} from './pending-commands.js'
import { NodeRegistry, type NodeRegistryShape } from './node-registry.js'

/**
 * The write end of a node socket.
 *
 * Kept behind an interface so the command layer never imports a WebSocket. The
 * gateway installs one writer per connected node; everything above this boundary
 * talks in node ids.
 */
export interface NodeWriter {
  /** Write one JSON text frame. Resolves once the frame has been handed to the socket. */
  readonly write: (text: string) => Effect.Effect<void, CommandError>
  /** Bytes currently queued in the socket, for backpressure accounting. */
  readonly bufferedBytes: () => number
}

export interface NodeWritersShape {
  readonly install: (nodeId: string, writer: NodeWriter) => Effect.Effect<void>
  readonly remove: (nodeId: string) => Effect.Effect<void>
  readonly get: (nodeId: string) => Effect.Effect<NodeWriter | undefined>
}

export class NodeWriters extends Context.Service<NodeWriters, NodeWritersShape>()('qwd/NodeWriters') {}

export const makeNodeWriters = () =>
  Effect.gen(function* () {
    const writers = yield* Effect.sync(() => new Map<string, NodeWriter>())
    const install: NodeWritersShape['install'] = (nodeId, writer) =>
      Effect.sync(() => {
        writers.set(nodeId, writer)
      })
    const remove: NodeWritersShape['remove'] = (nodeId) =>
      Effect.sync(() => {
        writers.delete(nodeId)
      })
    const get: NodeWritersShape['get'] = (nodeId) => Effect.sync(() => writers.get(nodeId))
    return { install, remove, get } satisfies NodeWritersShape
  })

export const nodeWritersLayer = () => Layer.effect(NodeWriters, makeNodeWriters())

/**
 * The single way a manager sends a command to a node.
 *
 * Composes admission, correlation and the socket write so callers cannot forget
 * one of them:
 *
 *   - admission is checked first, so a draining or backpressured node is
 *     refused before an id is spent
 *   - the write goes through correlation, so an ack always finds its command
 *   - a write failure is reported as the node being unavailable rather than as
 *     a protocol error, because that is what it means
 */
export interface NodeCommandsShape {
  readonly send: (input: {
    readonly nodeId: string
    readonly command: ManagerCommandTag
    readonly payload: Readonly<Record<string, unknown>>
  }) => Effect.Effect<Ack, CommandError>
  /** Send and require a successful code, discarding the payload. */
  readonly sendOk: (input: {
    readonly nodeId: string
    readonly command: ManagerCommandTag
    readonly payload: Readonly<Record<string, unknown>>
  }) => Effect.Effect<Ack, CommandError>
}

export class NodeCommands extends Context.Service<NodeCommands, NodeCommandsShape>()('qwd/NodeCommands') {}

export interface NodeCommandsDeps {
  readonly nodes: NodeRegistryShape
  readonly writers: NodeWritersShape
  readonly pending: PendingCommandsShape
}

export const makeNodeCommands = (deps: NodeCommandsDeps) =>
  Effect.gen(function* () {
    const { nodes, writers, pending } = deps

    const send: NodeCommandsShape['send'] = (input) =>
      Effect.gen(function* () {
        yield* nodes.requireCommand(input.nodeId, Date.now())
        const writer = yield* writers.get(input.nodeId)
        if (writer === undefined) {
          return yield* new CommandError({
            message: `node ${input.nodeId} has no open socket`,
            code: ResultCode.NODE_UNAVAILABLE,
            nodeId: input.nodeId,
          })
        }

        const ack = yield* pending.send({
          nodeId: input.nodeId,
          command: input.command,
          payload: input.payload,
          send: (frame) =>
            Effect.gen(function* () {
              yield* nodes.noteBackpressure(input.nodeId, writer.bufferedBytes())
              yield* writer.write(encodeFrame(frame))
              yield* nodes.noteBackpressure(input.nodeId, writer.bufferedBytes())
            }),
        })

        // Every completed round trip is evidence the node is healthy, including
        // a negative ack: the node answered, so its circuit should close.
        yield* nodes.noteSuccess(input.nodeId)
        return ack
      }).pipe(
        Effect.catch((error: CommandError) =>
          Effect.gen(function* () {
            yield* nodes.noteFailure(input.nodeId, Date.now())
            return yield* error
          }),
        ),
      )

    const sendOk: NodeCommandsShape['sendOk'] = (input) =>
      Effect.gen(function* () {
        const ack = yield* send(input)
        if (ack.code !== ResultCode.OK) {
          return yield* new CommandError({
            message: ack.message ?? `node rejected ${input.command}`,
            code: ack.code,
            nodeId: input.nodeId,
          })
        }
        return ack
      })

    return { send, sendOk } satisfies NodeCommandsShape
  })

export const nodeCommandsLayer = () =>
  Layer.effect(
    NodeCommands,
    Effect.flatMap(
      Effect.all({ nodes: NodeRegistry, writers: NodeWriters, pending: PendingCommands }),
      (deps) => makeNodeCommands(deps),
    ),
  )
