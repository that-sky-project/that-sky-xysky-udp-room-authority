import { levelSequenceDelta } from '@that-sky/qwd-protocol'

/**
 * Identity and ordering of a player observation.
 *
 * A room node reports who is present many times per second, over a socket that
 * can drop, reconnect, or deliver a frame out of order. Three separate questions
 * have to be answered before an observation may become manager state:
 *
 *   1. Is this the same connection as before? (`sessionId`)
 *   2. Is this level generation older than what we already have? (`lvSeq`)
 *   3. Do these two answers agree with the room, the player index and the
 *      movement planner, all of which remember their own copy?
 *
 * The previous implementation answered (1) with `undefined === undefined` in one
 * place and `undefined` meaning "same session" in another. Here an unknown
 * session is never treated as equal to a known one: a missing identity can only
 * make an observation *less* authoritative, never more.
 */

export interface ObservationIdentity {
  readonly sessionId?: string | undefined
  readonly lvSeq?: number | undefined
  readonly levelId?: number | undefined
}

export type RejectionReason =
  /** Same session, but the generation counter went backwards. */
  | 'old_generation'
  /** Same session and generation, but a different level: the peer is confused. */
  | 'conflicting_level'
  /** The two observations describe mutually exclusive connections. */
  | 'session_mismatch'

export interface Verdict {
  readonly accepted: boolean
  readonly reason?: RejectionReason | undefined
}

const ACCEPTED: Verdict = { accepted: true }

/**
 * Decide whether `incoming` may replace `known`.
 *
 * `known` is what one view currently believes; each view (roster, telemetry,
 * player index) passes its own so that a rejection is attributed to the view
 * that disagreed. An unknown generation on *either* side is unorderable, and an
 * unorderable observation is accepted only when the session matches or is
 * unknown on both sides. Being permissive there is safe because the generation
 * cannot be compared, not because the values are equal.
 */
export const compareObservation = (
  known: ObservationIdentity | undefined,
  incoming: ObservationIdentity,
): Verdict => {
  if (known === undefined) return ACCEPTED

  const knownSession = known.sessionId
  const incomingSession = incoming.sessionId
  if (knownSession !== undefined && incomingSession !== undefined && knownSession !== incomingSession) {
    return { accepted: false, reason: 'session_mismatch' }
  }

  // Generation ordering is meaningful only within one explicit connection.
  if (knownSession === undefined || incomingSession === undefined) return ACCEPTED
  if (known.lvSeq === undefined || incoming.lvSeq === undefined) return ACCEPTED

  const delta = levelSequenceDelta(known.lvSeq, incoming.lvSeq)
  if (delta < 0) return { accepted: false, reason: 'old_generation' }
  if (
    delta === 0 &&
    known.levelId !== undefined &&
    incoming.levelId !== undefined &&
    known.levelId !== incoming.levelId
  ) {
    return { accepted: false, reason: 'conflicting_level' }
  }
  return ACCEPTED
}

/**
 * True when a player moved to a different level than the one we recorded.
 *
 * Zero means "between levels" on the wire and is normalised to `undefined` by
 * the protocol schema, so a transition to or from unknown is not a level change
 * and must not reset a settle window.
 */
export const isLevelChange = (
  previousLevel: number | undefined,
  nextLevel: number | undefined,
): boolean =>
  previousLevel !== undefined && nextLevel !== undefined && previousLevel !== nextLevel

/**
 * A hold on a player's slot is released exactly once, no matter how many code
 * paths observe the arrival.
 *
 * Allocation ack, join event, move completion and cancellation can all report
 * the same arrival. The previous implementation tracked this with a Set per
 * transaction plus a Set per reservation, and the two could drift. Callers keep
 * one Set per identity and ask this predicate before releasing.
 */
export const claimOnce = (claimed: Set<string>, key: string): boolean => {
  if (claimed.has(key)) return false
  claimed.add(key)
  return true
}
