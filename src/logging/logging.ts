import { writeSync } from 'node:fs'
import { Logger, LogLevel as EffectLogLevel } from 'effect'

/**
 * Logging.
 *
 * One structured record per event, written to fd 1 synchronously. Synchronous
 * writes mean no buffered output is lost on a hard exit, which matters for a
 * service whose job is to explain why it stopped routing traffic.
 *
 * `Logger.formatStructured` already folds annotations, span timings, fiber id
 * and the cause into a plain object, so this layer only decides where the bytes
 * go and which fields must never appear.
 */

/** Fields never written to the log, whatever they contain. */
const REDACTED_KEYS = new Set([
  'secret',
  'authorization',
  'password',
  'token',
  'apiToken',
  'apiTokenHeader',
  'x-api-token',
])

/** Serialise a cause into a bounded, cycle-safe record. */
export const normalizeCause = (cause: unknown): unknown => {
  const seen = new WeakSet<object>()
  const visit = (value: unknown, depth: number): unknown => {
    if (depth > 6) return '[truncated]'
    if (value === null || typeof value !== 'object') return value
    if (seen.has(value)) return '[circular]'
    seen.add(value)
    if (value instanceof Error) {
      return { name: value.name, message: value.message, stack: value.stack }
    }
    if (Array.isArray(value)) return value.slice(0, 32).map((item) => visit(item, depth + 1))
    const out: Record<string, unknown> = {}
    for (const [key, item] of Object.entries(value).slice(0, 64)) {
      if (REDACTED_KEYS.has(key)) continue
      out[key] = visit(item, depth + 1)
    }
    return out
  }
  return visit(cause, 0)
}

/**
 * Write one JSON diagnostic line to fd 2 synchronously.
 *
 * Safe from a fatal handler: it imports nothing that could itself be broken,
 * never allocates a transport, and degrades to a fixed string if even
 * serialisation fails.
 */
export const writeDiagnosticSync = (
  message: string,
  details: Record<string, unknown> = {},
  error?: unknown,
): void => {
  try {
    const line = `${JSON.stringify({
      level: 'FATAL',
      time: new Date().toISOString(),
      pid: process.pid,
      service: 'qwd',
      message,
      ...(normalizeCause(details) as Record<string, unknown>),
      ...(error === undefined ? {} : { cause: normalizeCause(error) }),
    })}\n`
    writeSync(2, line)
  } catch {
    try {
      writeSync(2, 'qwd: fatal diagnostic unavailable\n')
    } catch {
      // Nothing left to report to.
    }
  }
}

export type AppLogLevel = 'fatal' | 'error' | 'warn' | 'info' | 'debug' | 'trace' | 'silent'

export interface LoggingOptions {
  readonly level: AppLogLevel
  /** Human-readable console lines instead of JSON. */
  readonly pretty: boolean
  /**
   * Where a rendered line goes. Defaults to a synchronous write to fd 1; tests
   * substitute a collector so they assert on the bytes rather than on stdout.
   */
  readonly write?: ((line: string) => void) | undefined
}

const EFFECT_LEVELS: Record<AppLogLevel, EffectLogLevel.LogLevel> = {
  fatal: 'Fatal',
  error: 'Error',
  warn: 'Warn',
  info: 'Info',
  debug: 'Debug',
  trace: 'Trace',
  silent: 'None',
}

/** Map an application level onto Effect's level name. */
export const toEffectLevel = (level: AppLogLevel): EffectLogLevel.LogLevel => EFFECT_LEVELS[level]

const asRecord = (value: unknown): Record<string, unknown> =>
  typeof value === 'object' && value !== null ? (value as Record<string, unknown>) : {}

/** Render the aligned, human-readable form of a structured record. */
export const renderPretty = (record: Record<string, unknown>): string => {
  const extras: string[] = []
  const annotations = asRecord(record['annotations'])
  if (Object.keys(annotations).length > 0) extras.push(JSON.stringify(annotations))
  const spans = asRecord(record['spans'])
  if (Object.keys(spans).length > 0) extras.push(`spans=${JSON.stringify(spans)}`)
  if (record['fiberId'] !== undefined) extras.push(`fiber=${String(record['fiberId'])}`)
  const head = `${String(record['timestamp'] ?? '')} ${String(record['level'] ?? 'INFO').padEnd(5)} ${String(record['message'] ?? '')}`
  const tail = extras.length > 0 ? ` ${extras.join(' ')}` : ''
  const cause = record['cause']
  return `${head}${tail}${cause === undefined ? '' : `\n  cause: ${String(cause)}`}\n`
}

/** Strip sensitive keys from the top level and from annotations. */
export const redactRecord = (record: Record<string, unknown>): Record<string, unknown> => {
  const annotations = asRecord(record['annotations'])
  const safeAnnotations = Object.fromEntries(
    Object.entries(annotations).filter(([key]) => !REDACTED_KEYS.has(key)),
  )
  const out: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(record)) {
    if (REDACTED_KEYS.has(key)) continue
    out[key] = key === 'annotations' ? safeAnnotations : value
  }
  return out
}

/** Compose a structured record into the configured text form. */
export const formatLine = (record: Record<string, unknown>, pretty: boolean): string => {
  const safe = redactRecord(record)
  return pretty ? renderPretty(safe) : `${JSON.stringify(safe)}\n`
}

/**
 * The application logger: structured JSON by default, aligned text when pretty.
 *
 * Both forms carry the same fields, so switching `logging.pretty` changes only
 * how a line reads, never what can be diagnosed from it.
 */
export const appLogger = (options: LoggingOptions): Logger.Logger<unknown, void> => {
  const write = options.write ?? ((line: string): void => void writeSync(1, line))
  return Logger.map(Logger.formatStructured, (record: unknown): void => {
    try {
      write(formatLine(asRecord(record), options.pretty))
    } catch {
      // A closed stdout must not take the process down.
    }
  })
}

/** Build the logging layer used for the whole application. */
export const loggingLayer = (options: LoggingOptions) => Logger.layer([appLogger(options)])
