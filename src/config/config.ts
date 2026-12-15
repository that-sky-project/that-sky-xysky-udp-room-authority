import { Effect, Schema } from 'effect'

/**
 * Deployment configuration.
 *
 * Validated once at startup into an immutable value; every service receives it
 * by injection and never rereads the file. Fields are grouped by the service
 * that owns them.
 *
 * Deliberately absent: room capacity. A room holds eight players because that
 * is what the game is, not because this deployment chose it. A configurable
 * capacity only creates a way for two deployments to disagree about the same
 * cluster, and the control-plane schema rejects any other value anyway.
 */

const defaultOf = <A>(value: A) => Effect.succeed(value)

/** Attach a decoding default. */
const opt = <A>(schema: Schema.Schema<A>, fallback: A) =>
  schema.pipe(Schema.withDecodingDefault(defaultOf(fallback)))

/** Positive integer in milliseconds. */
const durationMs = (fallback: number, maximum = 3_600_000) =>
  Schema.Number.check(
    Schema.isInt(),
    Schema.isGreaterThan(0),
    Schema.isLessThanOrEqualTo(maximum),
  ).pipe(Schema.withDecodingDefault(defaultOf(fallback)))

/** Non-negative integer. */
const count = (fallback: number, maximum = 10_000_000) =>
  Schema.Number.check(
    Schema.isInt(),
    Schema.isGreaterThanOrEqualTo(0),
    Schema.isLessThanOrEqualTo(maximum),
  ).pipe(Schema.withDecodingDefault(defaultOf(fallback)))

/** Non-negative number with no upper bound. */
const nonNegative = (fallback: number) =>
  Schema.Number.check(Schema.isGreaterThanOrEqualTo(0)).pipe(
    Schema.withDecodingDefault(defaultOf(fallback)),
  )

/** Fraction in [0, 1]. */
const ratio = (fallback: number) =>
  Schema.Number.check(
    Schema.isGreaterThanOrEqualTo(0),
    Schema.isLessThanOrEqualTo(1),
  ).pipe(Schema.withDecodingDefault(defaultOf(fallback)))

const LogLevel = Schema.Literals(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'])
export type LogLevel = typeof LogLevel.Type

/** A level id that must never be migrated or merged. */
const protectedLevelIds = Schema.Array(
  Schema.Number.check(
    Schema.isInt(),
    Schema.isGreaterThan(0),
    Schema.isLessThanOrEqualTo(0xffffffff),
  ),
)
  .check(Schema.isMaxLength(256))
  .pipe(Schema.withDecodingDefault(defaultOf([] as ReadonlyArray<number>)))

const HttpSection = Schema.Struct({
  host: opt(Schema.String.check(Schema.isMinLength(1)), '0.0.0.0'),
  /**
   * Listen port. Zero asks the operating system for a free port, which is what
   * tests and side-by-side instances need.
   */
  port: opt(
    Schema.Number.check(
      Schema.isInt(),
      Schema.isGreaterThanOrEqualTo(0),
      Schema.isLessThanOrEqualTo(65535),
    ),
    1131,
  ),
  /** Path XYSky calls to obtain a room; kept configurable for reverse-proxy parity. */
  allocatePath: opt(
    Schema.String.check(Schema.isPattern(/^\/(?:[A-Za-z0-9._~-]+\/?)*$/u)),
    '/allocate',
  ),
  /**
   * Bearer token required on every HTTP endpoint.
   *
   * There is no public endpoint: health and metrics require it too, so an
   * exposed port cannot be probed. An empty token disables authentication and
   * is only acceptable on a loopback bind; startup warns loudly when both hold.
   */
  apiToken: opt(Schema.String, ''),
  /** Deadline for one allocation request across all candidate rooms. */
  requestTimeoutMs: durationMs(10_000, 120_000),
  /** Largest body accepted on any JSON route. */
  maxBodyBytes: count(256 * 1024, 16 * 1024 * 1024),
})
export type HttpSection = typeof HttpSection.Type

const LoggingSection = Schema.Struct({
  level: opt(LogLevel, 'info' as const),
  /** Human-readable on a TTY; JSON otherwise. */
  pretty: opt(Schema.Boolean, true),
})
export type LoggingSection = typeof LoggingSection.Type

const RoomsSection = Schema.Struct({
  /** LRU capacity for the room snapshot cache. */
  maxRooms: count(100_000),
  /** Rooms scanned per allocation request. */
  candidateRoomLimit: count(256, 100_000),
  /** Drop a snapshot after this long without updates. */
  staleRoomMs: durationMs(120_000),
  /** Fill target used to rank candidate rooms. */
  preferredFillTarget: count(6).pipe(Schema.check(Schema.isLessThanOrEqualTo(8))),
  /** Penalty for a node reporting high load. */
  loadPenaltyWeight: nonNegative(10),
  /** Penalty when the requesting player's level is unknown. */
  unknownLevelPenalty: nonNegative(50),
})
export type RoomsSection = typeof RoomsSection.Type

const NodesSection = Schema.Struct({
  /** A node is unhealthy after this long without events. */
  staleMs: durationMs(10_000),
  /** Stop sending to a node whose send buffer exceeds this. */
  backpressureLimitBytes: count(8 * 1024 * 1024),
  /** How long a tripped circuit stays open. */
  circuitOpenMs: durationMs(5_000),
  /** Consecutive command failures that trip a circuit. */
  circuitFailureThreshold: count(5, 1_000),
  /** Application-level ping interval. TCP alone cannot detect half-open sockets. */
  heartbeatIntervalMs: durationMs(5_000),
  /** A node silent for longer than this is terminated. Must exceed the interval. */
  heartbeatTimeoutMs: durationMs(15_000),
  /** Rooms are retained this long after a socket drops, so a blip does not 404 players. */
  graceMs: durationMs(10_000),
})
export type NodesSection = typeof NodesSection.Type

const AssignmentSection = Schema.Struct({
  /** Lifetime of an assignment handed to a caller. */
  ttlMs: durationMs(30_000, 120_000),
  /** Local hold until the node's own lease arrives. */
  reservationShadowTtlMs: durationMs(10_000, 120_000),
  /** Candidate rooms tried before giving up. */
  maxAttempts: count(8, 64).pipe(Schema.check(Schema.isGreaterThan(0))),
})
export type AssignmentSection = typeof AssignmentSection.Type

const CommandsSection = Schema.Struct({
  /** Wait this long for a node ack before failing a command. */
  timeoutMs: durationMs(3_000, 120_000),
  /** Cap on outstanding commands. */
  maxPending: count(100_000),
})
export type CommandsSection = typeof CommandsSection.Type

const MoveSection = Schema.Struct({
  /** Successful players per planning cycle (not number of moves). */
  budgetPerCycle: count(8, 1024),
  /** A room must keep one roster signature for this many cycles before it may move. */
  confirmationCycles: count(3, 100).pipe(Schema.check(Schema.isGreaterThanOrEqualTo(1))),
  /** Extra gain penalty per cluster mate a partial migration leaves behind. */
  clusterSplitPenalty: nonNegative(0.05),
  prepareTimeoutMs: durationMs(15_000, 120_000),
  arrivalTimeoutMs: durationMs(30_000, 120_000),
  reservationTtlMs: durationMs(35_000, 120_000),
  retryBaseMs: durationMs(2_000, 120_000),
  retryMaxMs: durationMs(30_000, 120_000),
  maxAttempts: count(8, 64).pipe(Schema.check(Schema.isGreaterThan(0))),
  /** Stop launching further moves once a cycle has run this long. */
  maxCycleMs: durationMs(2_000, 30_000),
  arrivalCooldownMs: durationMs(15_000, 120_000),
  remigrateCooldownMs: durationMs(20_000, 300_000),
  /** Smoothing half-life for velocity-derived signals. */
  stateEmaHalfLifeMs: durationMs(3_000),
  /** Length scale for proximity, in game units. */
  distanceRadius: opt(Schema.Number.check(Schema.isGreaterThan(0)), 30),
  /** Same-level players within this distance form a move cluster. */
  clusterRadius: opt(Schema.Number.check(Schema.isGreaterThan(0)), 12),
  isolationPressureWeight: ratio(0.6),
  stalePressureWeight: ratio(0.4),
  /** A room becomes a move source above this pressure. */
  mergePressureThreshold: ratio(0.25),
  /** A plan must exceed this gain to run. */
  minimumGain: opt(Schema.Number, 0.15),
  /** Smallest minority level group still moved out of a mixed room. */
  levelIsolationMinLevelPlayers: count(1, 7).pipe(Schema.check(Schema.isGreaterThan(0))),
  /** Rooms at or below this occupancy are consolidated when they share a level. */
  levelIsolationSparseRoomThreshold: count(2, 8),
  /** A player who just changed level is excluded from planning for this long. */
  levelChangeCooldownMs: durationMs(6_000, 120_000),
  /** A player who just joined a room is excluded from planning for this long. */
  joinSettleMs: durationMs(6_000, 120_000),
  /**
   * Levels that quarantine their room. Players on a protected level are never
   * moved, the room is never a target, and any other level in it is moved out.
   */
  protectedLevels: protectedLevelIds,
})
export type MoveSection = typeof MoveSection.Type

const DebugSection = Schema.Struct({
  /** Ring buffer size behind GET /debug/logs. */
  logBufferSize: count(2_000, 1_000_000),
  /** Expose planner-internal reasons in debug output. */
  verbose: opt(Schema.Boolean, false),
})
export type DebugSection = typeof DebugSection.Type

export const Config = Schema.Struct({
  http: HttpSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  logging: LoggingSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  rooms: RoomsSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  nodes: NodesSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  assignment: AssignmentSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  commands: CommandsSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  move: MoveSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
  debug: DebugSection.pipe(Schema.withDecodingDefault(defaultOf({}))),
}).pipe(
  Schema.check(
    Schema.makeFilter(
      (config: {
        nodes: NodesSection
        assignment: AssignmentSection
        commands: CommandsSection
        move: MoveSection
        rooms: RoomsSection
      }) => {
        const { nodes, assignment, commands, move, rooms } = config
        if (nodes.heartbeatTimeoutMs <= nodes.heartbeatIntervalMs) {
          return 'nodes.heartbeatTimeoutMs must exceed nodes.heartbeatIntervalMs'
        }
        if (assignment.reservationShadowTtlMs < commands.timeoutMs) {
          return 'assignment.reservationShadowTtlMs must cover a node command wait'
        }
        if (assignment.ttlMs < commands.timeoutMs) {
          return 'assignment.ttlMs must cover a node command wait'
        }
        if (move.reservationTtlMs <= move.prepareTimeoutMs) {
          return 'move.reservationTtlMs must cover the prepare phase'
        }
        if (move.reservationTtlMs < move.arrivalTimeoutMs + commands.timeoutMs) {
          return 'move.reservationTtlMs must cover arrival plus a command margin'
        }
        if (move.retryBaseMs > move.retryMaxMs) {
          return 'move.retryMaxMs must be at least move.retryBaseMs'
        }
        if (move.budgetPerCycle < 7) {
          return 'move.budgetPerCycle must fit the largest allowed move group'
        }
        if (rooms.preferredFillTarget < 1) {
          return 'rooms.preferredFillTarget must be at least one'
        }
        return undefined
      },
    ),
  ),
)
export type Config = typeof Config.Type
