import { createHash, timingSafeEqual } from 'node:crypto'
import { Context, Effect, Schema } from 'effect'

/**
 * Authentication.
 *
 * Every endpoint requires the same bearer token: allocation, player lookup,
 * health, metrics and the debug surface alike. There is deliberately no public
 * endpoint. The previous implementation left allocation and telemetry open and
 * required a token only on `/debug/*`, which meant an exposed port was a free
 * room allocator and an unauthenticated way to assert telemetry.
 *
 * Two details matter for correctness rather than ceremony:
 *
 *   - the comparison is constant time, so a token cannot be recovered by
 *     timing an endpoint
 *   - a missing token configuration is a startup failure on a public bind, not
 *     a silent "no authentication" mode
 */

export class AuthError extends Schema.TaggedError<AuthError>()('AuthError', {
  message: Schema.String,
}) {}

/** Header carrying the token, in addition to the standard bearer form. */
export const TOKEN_HEADER = 'x-api-token'

export interface AuthOptions {
  /** Empty disables authentication; startup refuses that on a public bind. */
  readonly token: string
}

export interface AuthShape {
  readonly enabled: boolean
  /**
   * Verify a request.
   *
   * Returns a short reason on failure so the caller can log it without ever
   * logging the supplied value.
   */
  readonly verify: (input: {
    readonly authorization: string | undefined
    readonly tokenHeader: string | undefined
  }) => Effect.Effect<void, AuthError>
}

export class Auth extends Context.Service<Auth, AuthShape>()('qwd/Auth') {}

/**
 * Compare two strings without leaking their contents through timing.
 *
 * Hashing first makes the comparison length-independent, which a plain
 * `timingSafeEqual` cannot do because it throws on different lengths.
 */
export const secureEquals = (supplied: string, expected: string): boolean => {
  const left = createHash('sha256').update(supplied, 'utf8').digest()
  const right = createHash('sha256').update(expected, 'utf8').digest()
  return timingSafeEqual(left, right)
}

/** Extract a bearer token from a header value. */
export const parseBearer = (header: string | undefined): string | undefined => {
  if (header === undefined) return undefined
  const match = /^Bearer\s+(.+)$/iu.exec(header.trim())
  return match?.[1]?.trim() || undefined
}

export const makeAuth = (options: AuthOptions): AuthShape => {
  const enabled = options.token !== ''
  return {
    enabled,
    verify: (input) =>
      Effect.suspend(() => {
        if (!enabled) return Effect.void
        const supplied = input.tokenHeader ?? parseBearer(input.authorization)
        if (supplied === undefined || supplied === '') {
          return Effect.fail(new AuthError({ message: 'missing API token' }))
        }
        if (!secureEquals(supplied, options.token)) {
          return Effect.fail(new AuthError({ message: 'invalid API token' }))
        }
        return Effect.void
      }),
  }
}
