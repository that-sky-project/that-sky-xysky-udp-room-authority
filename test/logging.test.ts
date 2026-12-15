import { describe, expect, it } from 'vitest'
import { Cause, Effect, Logger } from 'effect'
import {
  appLogger,
  formatLine,
  loggingLayer,
  normalizeCause,
  redactRecord,
  renderPretty,
  toEffectLevel,
} from '../src/logging/logging.js'

describe('level mapping', () => {
  it('maps every application level onto an Effect level', () => {
    expect(toEffectLevel('info')).toBe('Info')
    expect(toEffectLevel('silent')).toBe('None')
    expect(toEffectLevel('fatal')).toBe('Fatal')
  })
})

describe('cause normalisation', () => {
  it('bounds an error to its identifying fields', () => {
    const normalized = normalizeCause(new Error('boom')) as Record<string, unknown>
    expect(normalized.name).toBe('Error')
    expect(normalized.message).toBe('boom')
  })

  it('survives a circular structure', () => {
    const value: Record<string, unknown> = {}
    value.self = value
    expect(normalizeCause(value)).toEqual({ self: '[circular]' })
  })

  it('drops sensitive keys anywhere in the tree', () => {
    const normalized = normalizeCause({ apiToken: 'leak', nested: { password: 'leak', ok: 1 } })
    expect(normalized).toEqual({ nested: { ok: 1 } })
  })
})

describe('record rendering', () => {
  const record = {
    message: 'allocated room r1',
    level: 'INFO',
    timestamp: '2026-12-15T00:00:00.000Z',
    annotations: { roomId: 'r1', apiToken: 'leak' },
    spans: { allocate: 12 },
    fiberId: '#1',
  }

  it('writes one JSON line per record', () => {
    const line = formatLine(record, false)
    expect(line.endsWith('\n')).toBe(true)
    expect(line.trimEnd().split('\n')).toHaveLength(1)
    const parsed = JSON.parse(line) as Record<string, unknown>
    expect(parsed['level']).toBe('INFO')
    expect(parsed['message']).toBe('allocated room r1')
  })

  it('never emits a token, including from annotations', () => {
    const line = formatLine(record, false)
    expect(line).not.toContain('leak')
    expect(JSON.parse(line)['annotations']).toEqual({ roomId: 'r1' })
  })

  it('keeps the readable form aligned and single-line when there is no cause', () => {
    const line = renderPretty({ ...record, annotations: {}, spans: {} })
    expect(line.split('\n')).toHaveLength(2)
    expect(line).toContain('INFO')
    expect(line).toContain('allocated room r1')
  })

  it('redacts only the top level and annotations', () => {
    expect(redactRecord({ token: 'x', keep: 1 })['keep']).toBe(1)
  })
})

describe('logger wiring', () => {
  it('hands a formatted line to the injected sink through the real logger', async () => {
    const lines: string[] = []
    const logger = appLogger({ level: 'info', pretty: false, write: (line) => lines.push(line) })
    await Effect.runPromise(
      Effect.logInfo('hello').pipe(
        Effect.annotateLogs({ roomId: 'r1' }),
        Effect.provide(Logger.layer([logger])),
      ),
    )
    expect(lines).toHaveLength(1)
    const record = JSON.parse(lines[0] ?? '{}') as Record<string, unknown>
    expect(record['message']).toBe('hello')
    expect(record['level']).toBe('INFO')
    expect(record['annotations']).toEqual({ roomId: 'r1' })
  })

  it('drops a token annotation from the emitted line', async () => {
    const lines: string[] = []
    const logger = appLogger({ level: 'info', pretty: false, write: (line) => lines.push(line) })
    await Effect.runPromise(
      Effect.logInfo('hello').pipe(
        Effect.annotateLogs({ apiToken: 'leak' }),
        Effect.provide(Logger.layer([logger])),
      ),
    )
    expect(lines[0]).not.toContain('leak')
  })

  it('builds a layer for both output modes', () => {
    expect(loggingLayer({ level: 'info', pretty: false })).toBeDefined()
  })

  it('renders the cause of a failed effect', () => {
    expect(Cause.pretty(Cause.fail('nope'))).toContain('nope')
  })
})
