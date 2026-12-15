import { Result, Schema } from 'effect'
import { AckEnvelope, EventEnvelope, type NodeEvent } from '@that-sky/qwd-protocol'
import { reader } from '../config/decode.js'

/**
 * Wire format.
 *
 * One text frame is either an ack or an event, and which one it is has to be
 * decided before either is validated. That decision is made on shape alone:
 *
 *   - an ack always carries a numeric `id` and a numeric `code`
 *   - an event always carries an `event` discriminator
 *
 * Doing it this way means a malformed frame is reported as "invalid" with a
 * reason, instead of being silently reinterpreted as the other kind. The
 * previous implementation tried the ack schema first and fell through to the
 * event schema, which turned a broken ack into a confusing event error.
 */

const readAck = reader<{
  readonly v: 1
  readonly id: number
  readonly code: number
  readonly message?: string | undefined
  readonly data?: Readonly<Record<string, unknown>> | undefined
}>(AckEnvelope, { strictKeys: false })

const readEvent = reader<{
  readonly v: 1
  readonly event: NodeEvent
}>(EventEnvelope, { strictKeys: false })

export type ParsedFrame =
  | {
      readonly kind: 'ack'
      readonly ack: {
        readonly v: 1
        readonly id: number
        readonly code: number
        readonly message?: string | undefined
        readonly data?: Readonly<Record<string, unknown>> | undefined
      }
    }
  | { readonly kind: 'event'; readonly event: NodeEvent }
  | { readonly kind: 'invalid'; readonly reason: string }

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value)

/**
 * Classify and validate one frame.
 *
 * The event envelope carries its discriminator under `event`, and the protocol
 * encodes the tag inside it, so an event is unwrapped to its inner tagged value
 * before it reaches the applier. Both shapes are accepted so a peer that sends
 * either form is understood.
 */
export const parseFrame = (text: string): ParsedFrame => {
  let raw: unknown
  try {
    raw = JSON.parse(text) as unknown
  } catch {
    return { kind: 'invalid', reason: 'not JSON' }
  }
  if (!isRecord(raw)) return { kind: 'invalid', reason: 'not an object' }

  if ('id' in raw || 'code' in raw) {
    if (typeof raw['id'] !== 'number') return { kind: 'invalid', reason: 'ack without a numeric id' }
    if (typeof raw['code'] !== 'number') return { kind: 'invalid', reason: 'ack without a numeric code' }
    const decoded = readAck(raw)
    if (Result.isFailure(decoded)) return { kind: 'invalid', reason: `ack: ${decoded.failure}` }
    return {
      kind: 'ack',
      ack: {
        v: 1,
        id: decoded.success.id,
        code: decoded.success.code,
        ...(decoded.success.message === undefined ? {} : { message: decoded.success.message }),
        ...(decoded.success.data === undefined ? {} : { data: decoded.success.data }),
      },
    }
  }

  if ('event' in raw) {
    // Accept both `{ event: { _tag, ... } }` and `{ event: "tag", ...data }`.
    const payload =
      typeof raw['event'] === 'string'
        ? { _tag: raw['event'], ...(isRecord(raw['data']) ? raw['data'] : {}) }
        : raw['event']
    const decoded = readEventEvent(payload)
    if (Result.isFailure(decoded)) return { kind: 'invalid', reason: `event: ${decoded.failure}` }
    return { kind: 'event', event: decoded.success }
  }

  return { kind: 'invalid', reason: 'neither an ack nor an event' }
}

/**
 * Validate an unwrapped event payload.
 *
 * The wrapper is stripped first so the schema sees exactly the tagged union the
 * protocol defines, which keeps one definition of each event in one place.
 */
const readEventEvent = (payload: unknown): Result.Result<NodeEvent, string> => {
  const decoded = readEvent({ v: 1, event: payload })
  return Result.isFailure(decoded)
    ? Result.fail(decoded.failure)
    : Result.succeed(decoded.success.event)
}

export const nodeWire = {
  parse: parseFrame,
}

export { AckEnvelope, EventEnvelope, Schema }
