import path from 'node:path'
import { Cause, Deferred, Effect, Exit, Fiber, Option, Schedule } from 'effect'
import { loadConfig, validateAuthentication, isLoopbackHost, ConfigError } from './config/load.js'
import { writeDiagnosticSync } from './logging/logging.js'
import { makeRuntime, type Runtime } from './runtime/server.js'
import { makeAuth } from './http/auth.js'
import { makeDebugLog } from './http/debug-log.js'
import { makeMetrics } from './metrics/metrics.js'
import { makeRoomStore } from './domain/room-store.js'
import { makeTelemetryStore } from './domain/telemetry-store.js'
import { makeNodeRegistry } from './node/node-registry.js'
import { makeNodeWriters, makeNodeCommands } from './node/node-commands.js'
import { CommandError, makePendingCommands } from './node/pending-commands.js'
import { makeAllocationHolds } from './allocation/holds.js'
import { makeEndpointResolver } from './allocation/endpoint-resolver.js'
import { makeAllocation } from './allocation/allocation.js'
import { makeEventApplier } from './node/event-applier.js'
import { makeNodeGateway } from './node/node-gateway.js'
import { makeMoves } from './move/moves.js'
import { makeMoveScheduler } from './move/scheduler.js'
import { ResultCode } from '@that-sky/qwd-protocol'

/**
 * Startup and shutdown.
 *
 * Two rules shape this file:
 *
 *   1. **Fail before serving.** Configuration, authentication and dependency
 *      construction all complete before the port opens. A service that starts
 *      and then discovers it is misconfigured has already answered requests.
 *   2. **Shut down in reverse.** Admission stops first, then in-flight work
 *      drains, then sockets close. A socket closed first would turn every
 *      in-flight command into a timeout.
 */

/** How long the drain may take before the process is forced out. */
const SHUTDOWN_TIMEOUT_MS = 15_000

const configPath = (): string => {
  // First non-flag argument is a YAML path; the manager otherwise reads
  // config.yml from the working directory.
  const fromArgument = process.argv.slice(2).find((argument) => !argument.startsWith('-'))
  return path.resolve(process.cwd(), fromArgument ?? 'config.yml')
}

export const main = (): Effect.Effect<void, ConfigError | CommandError> =>
  Effect.gen(function* () {
    const config = yield* loadConfig(configPath())

    const problem = validateAuthentication(config)
    if (problem !== undefined) return yield* problem
    if (!isLoopbackHost(config.http.host)) {
      yield* Effect.logInfo('authentication enabled; every endpoint requires the token')
    }

    // Services. Constructed once and passed explicitly: there is no container
    // to inspect at runtime, so the dependency graph is this list.
    const debugLog = yield* makeDebugLog(config.debug.logBufferSize)
    const metrics = yield* makeMetrics()
    const rooms = yield* makeRoomStore({
      maxRooms: config.rooms.maxRooms,
      staleRoomMs: config.rooms.staleRoomMs,
    })
    const telemetry = yield* makeTelemetryStore()
    const nodes = yield* makeNodeRegistry({
      staleMs: config.nodes.staleMs,
      backpressureLimitBytes: config.nodes.backpressureLimitBytes,
      circuitOpenMs: config.nodes.circuitOpenMs,
      failureThreshold: config.nodes.circuitFailureThreshold,
    })
    const writers = yield* makeNodeWriters()
    const pending = yield* makePendingCommands({
      timeoutMs: config.commands.timeoutMs,
      maxPending: config.commands.maxPending,
    })
    const holds = yield* makeAllocationHolds({ shadowTtlMs: config.assignment.reservationShadowTtlMs })
    const endpoints = yield* makeEndpointResolver({
      timeoutMs: Math.min(3_000, config.commands.timeoutMs),
      maxConcurrent: 32,
    })
    const commands = yield* makeNodeCommands({ nodes, writers, pending })
    const applier = yield* makeEventApplier({ rooms, telemetry, nodes, holds, debugLog, metrics })
    const protectedLevels = new Set(config.move.protectedLevels)
    const moves = yield* makeMoves(
      {
        reservationTtlMs: config.move.reservationTtlMs,
        prepareTimeoutMs: config.move.prepareTimeoutMs,
        arrivalTimeoutMs: config.move.arrivalTimeoutMs,
        protectedLevels,
      },
      { rooms, nodes, commands, endpoints, debugLog, metrics, holds },
    )
    const scheduler = yield* makeMoveScheduler(
      {
        planner: {
          clusterRadius: config.move.clusterRadius,
          distanceRadius: config.move.distanceRadius,
          mergePressureThreshold: config.move.mergePressureThreshold,
          minimumGain: config.move.minimumGain,
          clusterSplitPenalty: config.move.clusterSplitPenalty,
          levelChangeCooldownMs: config.move.levelChangeCooldownMs,
          joinSettleMs: config.move.joinSettleMs,
          remigrateCooldownMs: config.move.remigrateCooldownMs,
          isolationMinPlayers: config.move.levelIsolationMinLevelPlayers,
          isolationMinAdvantage: 0,
          sparseRoomThreshold: config.move.levelIsolationSparseRoomThreshold,
          protectedLevels,
        },
        confirmationCycles: config.move.confirmationCycles,
        budgetPerCycle: config.move.budgetPerCycle,
        maxAttemptsPerCycle: config.move.maxAttempts,
        maxCycleMs: config.move.maxCycleMs,
      },
      { rooms, telemetry, moves, debugLog, nodes },
    )
    const allocation = yield* makeAllocation(
      {
        candidateRoomLimit: config.rooms.candidateRoomLimit,
        assignmentTtlMs: config.assignment.ttlMs,
        maxAttempts: config.assignment.maxAttempts,
        requestTimeoutMs: config.http.requestTimeoutMs,
        retryBaseMs: config.move.retryBaseMs,
        retryMaxMs: config.move.retryMaxMs,
        protectedLevels,
        weights: {
          preferredFillTarget: config.rooms.preferredFillTarget,
          fillDistanceWeight: 8,
          freeSlotWeight: 0.5,
          sameRegionBonus: 12,
          loadPenaltyWeight: config.rooms.loadPenaltyWeight,
          sameLevelBonus: 20,
          wrongLevelPenalty: 80,
          unknownLevelPenalty: config.rooms.unknownLevelPenalty,
        },
      },
      { rooms, nodes, holds, endpoints, commands, protectedDestinations: moves.protectedDestinations },
    )
    const auth = makeAuth({ token: config.http.apiToken })
    const gateway = yield* makeNodeGateway({ nodes, writers, auth, debugLog })

    const runtime: Runtime = yield* makeRuntime({
      config,
      gateway,
      applier,
      scheduler,
      moves,
      pending,
      debugLog,
      nodes,
      metrics,
      auth,
      http: { allocation, rooms, telemetry, nodes, metrics, endpoints, debugLog, moves },
    })

    yield* runtime.start
    const bound = yield* runtime.address
    yield* Effect.logInfo(`qwd listening on ${bound.host}:${bound.port}`)

    // Housekeeping: one loop, one place to see every periodic decision.
    const housekeepingLoop = Effect.repeat(
      Effect.gen(function* () {
        const now = Date.now()
        yield* holds.sweep(now)
        yield* moves.sweep(now)
        const swept = yield* rooms.sweep(now)
        for (const roomId of swept.rooms) {
          yield* telemetry.forget(roomId)
          yield* debugLog.record({
            category: 'room',
            event: 'room.stale',
            message: `room ${roomId} dropped after going stale`,
            roomId,
          })
        }
        for (const nodeId of yield* nodes.lapsed(now)) {
          yield* debugLog.record({
            category: 'node',
            event: 'node.stale',
            message: `node ${nodeId} has not reported within the stale window`,
            nodeId,
          })
        }
      }),
      Schedule.spaced('1 second'),
    )
    const housekeeping = yield* Effect.forkChild(housekeepingLoop)

    // Planning runs in its own loop so a move waiting for arrival cannot delay
    // housekeeping. Overlapping ticks are coalesced inside the scheduler.
    //
    // `now` must be read inside the effect, not when the loop is built: an
    // argument evaluated up front would freeze the clock at process startup,
    // and every player observation would look like it arrived in the future
    // (`stale`), so planning would never produce a move.
    const schedulerLoop = Effect.repeat(
      Effect.gen(function* () {
        yield* scheduler.runCycle(Date.now())
      }),
      Schedule.spaced('2 seconds'),
    )
    const planning = yield* Effect.forkChild(schedulerLoop)

    // Wait for a termination signal. The listener is removed by the scope, so a
    // normal exit does not leave a signal handler holding the process open.
    yield* awaitSignal()

    // Only the drain is bounded: the service itself must run indefinitely, so a
    // deadline applied to the whole workflow would kill a healthy process.
    yield* Effect.gen(function* () {
      // Cleanup runs in reverse order of construction: stop periodic work, then
      // admission, then in-flight commands, then sockets.
      yield* Fiber.interrupt(planning)
      yield* Fiber.interrupt(housekeeping)
      yield* Effect.logInfo('shutting down: draining nodes and closing listeners')
      yield* runtime.stop
      yield* endpoints.stop()
      yield* holds.stop()
      yield* pending.close(
        new CommandError({
          message: 'manager is shutting down',
          code: ResultCode.NODE_UNAVAILABLE,
        }),
      )
    }).pipe(
      Effect.timeoutOrElse({
        duration: SHUTDOWN_TIMEOUT_MS,
        orElse: () =>
          Effect.sync(() => {
            writeDiagnosticSync('shutdown deadline exceeded; forcing exit', {
              deadlineMs: SHUTDOWN_TIMEOUT_MS,
            })
            process.exit(2)
          }),
      }),
    )
    yield* Effect.logInfo('stopped')
  })

/** Resolve when the process receives SIGTERM or SIGINT. */
const awaitSignal = (): Effect.Effect<void> =>
  Effect.gen(function* () {
    const latch = yield* Deferred.make<void>()
    const handler = (): void => {
      void Effect.runPromise(Deferred.succeed(latch, undefined))
    }
    process.once('SIGTERM', handler)
    process.once('SIGINT', handler)
    yield* Deferred.await(latch).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          process.off('SIGTERM', handler)
          process.off('SIGINT', handler)
        }),
      ),
    )
  })

/**
 * Process entry.
 *
 * Four outcomes are distinguished, because an operator needs to tell them apart:
 * clean stop, configuration failure, runtime failure, and a shutdown that never
 * finished.
 */
export const run = async (): Promise<number> => {
  process.setSourceMapsEnabled(true)

  const exit = await Effect.runPromiseExit(
    main().pipe(
      Effect.catch((error: ConfigError | CommandError) =>
        Effect.sync(() => {
          writeDiagnosticSync(`manager failed: ${error.message}`, { tag: error._tag }, error)
          process.exitCode = 1
        }),
      ),
    ),
  )

  if (Exit.isFailure(exit)) {
    const failure = Cause.findErrorOption(exit.cause)
    writeDiagnosticSync(
      'manager terminated with a failure',
      {},
      Option.isSome(failure) ? failure.value : Cause.pretty(exit.cause),
    )
    return 1
  }
  return 0
}

export { ConfigError }

// Invoked when started as the process entry, never on import: tests import this
// module to drive pieces of it.
const isEntry = process.argv[1] !== undefined && process.argv[1].replaceAll('\\', '/').endsWith('main.js')
if (isEntry) {
  void run().then((code) => {
    process.exitCode = code
  })
}
