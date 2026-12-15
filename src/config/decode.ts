import { Result, Schema, type SchemaAST } from 'effect'

/**
 * Decode an unknown JSON value against a schema, returning a `Result` whose
 * failure is a human-readable message.
 *
 * Effect 4's `decodeUnknownResult` requires a decoder whose service channel is
 * exactly `never`. Schemas built with `withDecodingDefault` erase that channel
 * to `unknown` in their type, even though they need no services at runtime.
 * This is the one place that discrepancy is absorbed, so every call site stays
 * fully typed instead of sprinkling casts through the codebase.
 */
export type Reader<A> = (input: unknown) => Result.Result<A, string>

export interface ReaderOptions {
  /**
   * Reject keys the schema does not declare. Use it for operator-authored
   * documents (configuration) where a typo must fail loudly, and for inbound
   * protocol messages where an unexpected field means the peer is confused.
   */
  readonly strictKeys?: boolean
}

export const reader = <A>(schema: unknown, options: ReaderOptions = {}): Reader<A> => {
  const parseOptions: SchemaAST.ParseOptions = options.strictKeys
    ? { onExcessProperty: 'error' }
    : {}
  const decode = Schema.decodeUnknownResult(
    schema as Schema.ConstraintDecoder<A, never>,
    parseOptions,
  )
  return (input) => {
    const result = decode(input)
    return Result.isSuccess(result)
      ? Result.succeed(result.success)
      : Result.fail(result.failure.message)
  }
}
