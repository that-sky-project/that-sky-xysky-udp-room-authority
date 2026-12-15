import { describe, expect, it } from 'vitest'
import { Effect, Result } from 'effect'
import { Config } from '../src/config/config.js'
import { reader } from '../src/config/decode.js'

const readConfig = reader<Config>(Config, { strictKeys: true })

const expectOk = (input: unknown): Config => {
  const result = readConfig(input)
  if (Result.isFailure(result)) throw new Error(`expected success, got: ${result.failure}`)
  return result.success
}

describe('configuration defaults', () => {
  it('accepts an empty document', () => {
    const config = expectOk({})
    expect(config.http.port).toBe(1131)
    expect(config.http.allocatePath).toBe('/allocate')
    expect(config.nodes.graceMs).toBe(10_000)
    expect(config.move.protectedLevels).toEqual([])
  })

  it('keeps unrelated sections at their defaults when one is provided', () => {
    const config = expectOk({ http: { port: 9000 } })
    expect(config.http.port).toBe(9000)
    expect(config.http.host).toBe('0.0.0.0')
    expect(config.nodes.staleMs).toBe(10_000)
  })

  it('has no room capacity setting', () => {
    const config = expectOk({})
    expect(Object.keys(config.rooms)).not.toContain('maxPlayersPerRoom')
    expect(Object.keys(config)).not.toContain('capacity')
  })
})

describe('configuration validation', () => {
  it('rejects a heartbeat timeout that does not exceed the interval', () => {
    const result = readConfig({ nodes: { heartbeatIntervalMs: 15_000, heartbeatTimeoutMs: 15_000 } })
    expect(Result.isFailure(result)).toBe(true)
  })

  it('rejects a reservation lease shorter than the arrival deadline', () => {
    const result = readConfig({ move: { arrivalTimeoutMs: 60_000, reservationTtlMs: 35_000 } })
    expect(Result.isFailure(result)).toBe(true)
  })

  it('rejects a retry ceiling below the base delay', () => {
    const result = readConfig({ move: { retryBaseMs: 40_000, retryMaxMs: 30_000 } })
    expect(Result.isFailure(result)).toBe(true)
  })

  it('rejects a move budget below the largest legal group', () => {
    const result = readConfig({ move: { budgetPerCycle: 4 } })
    expect(Result.isFailure(result)).toBe(true)
  })

  it('rejects an unknown key', () => {
    const result = readConfig({ rooms: { max_players_per_room: 8 } })
    expect(Result.isFailure(result)).toBe(true)
  })

  it('rejects a fill target above room capacity', () => {
    expect(Result.isFailure(readConfig({ rooms: { preferredFillTarget: 9 } }))).toBe(true)
  })

  it('rejects an allocate path without a leading slash', () => {
    expect(Result.isFailure(readConfig({ http: { allocatePath: 'allocate' } }))).toBe(true)
  })
})

describe('loading a file', () => {
  it('reports a missing file as a config error', async () => {
    const { loadConfig } = await import('../src/config/load.js')
    const result = await Effect.runPromise(
      Effect.result(loadConfig('definitely-not-here.yml')),
    )
    expect(Result.isFailure(result)).toBe(true)
    if (Result.isFailure(result)) expect(result.failure._tag).toBe('ConfigError')
  })

  it('refuses an unauthenticated public bind', async () => {
    const { validateAuthentication } = await import('../src/config/load.js')
    expect(validateAuthentication(expectOk({}))).toBeDefined()
    expect(
      validateAuthentication(expectOk({ http: { host: '127.0.0.1' } })),
    ).toBeUndefined()
    expect(
      validateAuthentication(expectOk({ http: { apiToken: 'secret' } })),
    ).toBeUndefined()
  })
})
