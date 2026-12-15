import { readFile } from 'node:fs/promises'
import { Effect, Result, Schema } from 'effect'
import { parse as parseYaml } from 'yaml'
import { Config } from './config.js'
import { reader } from './decode.js'

/**
 * Configuration loading failure.
 *
 * A tagged error rather than a raw exception so bootstrap can tell "file
 * missing" from "file invalid": the two need different operator instructions.
 */
export class ConfigError extends Schema.TaggedError<ConfigError>()('ConfigError', {
  message: Schema.String,
  cause: Schema.optional(Schema.Unknown),
}) {}

const readConfig = reader<Config>(Config, { strictKeys: true })

/**
 * Read and validate a YAML config file.
 *
 * The manager reads no environment variables: one file is the only source, so
 * what is running is always what is on disk. Unknown keys are rejected, which
 * turns a typo from a silently ignored setting into a startup failure the
 * operator can act on.
 */
export const loadConfig = (path: string): Effect.Effect<Config, ConfigError> =>
  Effect.gen(function* () {
    const text = yield* Effect.tryPromise({
      try: () => readFile(path, 'utf8'),
      catch: (cause) => new ConfigError({ message: `cannot read ${path}`, cause }),
    })

    const raw = yield* Effect.try({
      try: () => parseYaml(text) as unknown,
      catch: (cause) => new ConfigError({ message: `${path} is not valid YAML`, cause }),
    })

    const decoded = readConfig(raw ?? {})
    if (Result.isFailure(decoded)) {
      return yield* new ConfigError({
        message: `${path} is invalid: ${decoded.failure}`,
      })
    }
    return decoded.success
  })

/** True when a bind address is only reachable from this host. */
export const isLoopbackHost = (host: string): boolean =>
  host === 'localhost' || host === '::1' || host === '[::1]' || host.startsWith('127.')

/**
 * Startup guard: running without a token on a public interface turns an
 * internal allocator into an open one. Loopback is the sole exception.
 */
export const validateAuthentication = (config: Config): ConfigError | undefined => {
  if (config.http.apiToken !== '') return undefined
  if (isLoopbackHost(config.http.host)) return undefined
  return new ConfigError({
    message:
      'http.apiToken is empty while http.host is not loopback: every endpoint would be world-writable',
  })
}
