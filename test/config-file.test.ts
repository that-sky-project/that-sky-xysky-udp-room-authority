import { describe, expect, it } from 'vitest'
import { Effect, Result } from 'effect'
import path from 'node:path'
import { loadConfig, validateAuthentication } from '../src/config/load.js'

describe('shipped config.yml', () => {
  it('loads and validates', async () => {
    const file = path.resolve(process.cwd(), 'config.yml')
    const result = await Effect.runPromise(Effect.result(loadConfig(file)))
    if (Result.isFailure(result)) throw new Error(`config.yml invalid: ${result.failure.message}`)
    expect(result.success.http.port).toBe(1131)
    expect(result.success.http.allocatePath).toBe('/allocate')
    // The shipped sample must not be world-writable.
    expect(validateAuthentication(result.success)).toBeUndefined()
  })
})
