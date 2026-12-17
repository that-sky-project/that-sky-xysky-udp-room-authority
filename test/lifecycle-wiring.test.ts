import { describe, expect, it } from 'vitest'
import { readFileSync } from 'node:fs'
import path from 'node:path'

/**
 * Startup and shutdown wiring.
 *
 * These are source-level assertions rather than behavioural ones because the
 * failure they guard against is a *scoping* mistake: a deadline wrapped around
 * the whole workflow instead of around the drain. A running manager must never
 * exit on its own, and that is exactly what an outer timeout would do.
 */
const source = readFileSync(path.resolve(process.cwd(), 'src/main.ts'), 'utf8')

describe('process lifecycle', () => {
  it('bounds the drain, not the whole run', () => {
    // The timeout must sit inside main(), after the signal wait.
    const signalIndex = source.indexOf('awaitSignal()')
    const timeoutIndex = source.indexOf('SHUTDOWN_TIMEOUT_MS,')
    expect(signalIndex).toBeGreaterThan(-1)
    expect(timeoutIndex).toBeGreaterThan(signalIndex)
  })

  it('does not wrap the whole workflow in a timeout', () => {
    const runBody = source.slice(source.indexOf('export const run'))
    expect(runBody).not.toContain('timeoutOrElse')
  })

  it('drains in reverse order of construction', () => {
    const order = ['Fiber.interrupt(planning)', 'Fiber.interrupt(housekeeping)', 'runtime.stop'].map(
      (marker) => source.indexOf(marker),
    )
    expect(order.every((index) => index > -1)).toBe(true)
    expect(order).toEqual([...order].sort((a, b) => a - b))
  })

  it('leaves the service running indefinitely', () => {
    // A never-resolving wait on a signal is the only thing after the loops start.
    expect(source).toContain('awaitSignal')
    expect(source).not.toMatch(/Effect\.timeout\(\s*(?:10|15)_000\s*\)\s*\)\s*$/m)
  })

  it('reads the clock inside the planning loop, not when the loop is built', () => {
    // `Effect.repeat(effect, schedule)` reruns the same effect value. Passing
    // `Date.now()` as an argument outside the effect freezes the planner clock
    // at startup, and every observation then looks like it arrived in the
    // future (stale), so no move is ever planned.
    expect(source).not.toMatch(/scheduler\.runCycle\(\s*Date\.now\(\)\s*\)\s*,/)
    const start = source.indexOf('schedulerLoop')
    const body = source.slice(start, source.indexOf('const planning', start))
    expect(body).toContain('Date.now()')
    expect(body).toMatch(/Effect\.gen\(function\* \(\) \{\s*yield\* scheduler\.runCycle\(Date\.now\(\)\)/)
  })
})
