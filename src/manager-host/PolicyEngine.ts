import type { NodeHealth } from './NodeRegistry.js'
import type { PlayerId, Region } from '../types/branded.js'
import type { RoomSnapshot } from '../types/contracts.js'
import type { RoomLevelFacts } from './RoomCache.js'
export interface RoomRequestContext {
  playerId: PlayerId
  region?: Region | undefined
  level?: number | undefined
  preferences?: Record<string, unknown> | undefined
}
export interface RoomSelection {
  room: RoomSnapshot
  score: number
  reason: string
  levelTier: number
}
export interface PolicyEngineOptions {
  maxPlayersPerRoom: number
  staleNodePenalty: number
  loadPenaltyWeight: number
  sameRegionBonus: number
  preferredFillTarget: number
  sameLevelBonus: number
  wrongLevelPenalty: number
  unknownLevelPenalty: number
  protectedLevels: number[]
}
export class PolicyEngine {
  private readonly protectedLevels: Set<number>
  public constructor (private readonly options: PolicyEngineOptions) {
    this.protectedLevels = new Set(
      options.protectedLevels.filter(id => Number.isInteger(id) && id > 0)
    )
  }
  public selectRoom (
    context: RoomRequestContext,
    rooms: RoomSnapshot[],
    nodeHealth: Map<string, NodeHealth>,
    effectivePlayersOf: (room: RoomSnapshot) => number = room => room.players,
    levelFactsOf: (room: RoomSnapshot) => RoomLevelFacts = () => EMPTY_LEVEL_FACTS,
    isCandidate: (room: RoomSnapshot) => boolean = () => true
  ): RoomSelection | undefined {
    let best: RoomSelection | undefined
    let bestTier = Number.POSITIVE_INFINITY
    for (const room of rooms) {
      if (!isCandidate(room)) continue
      const effectivePlayers = effectivePlayersOf(room)
      if (
        room.draining ||
        effectivePlayers >=
          Math.min(room.capacity, this.options.maxPlayersPerRoom)
      )
        continue
      const health = nodeHealth.get(room.nodeId)
      if (!health || !health.connected || health.draining) continue
      const freeSlots = room.capacity - effectivePlayers
      const fillAfterJoin = effectivePlayers + 1
      const fillDistance = Math.abs(
        this.options.preferredFillTarget - fillAfterJoin
      )
      const regionScore =
        context.region && room.region === context.region
          ? this.options.sameRegionBonus
          : 0
      const loadPenalty = health.load * this.options.loadPenaltyWeight
      const facts = levelFactsOf(room)
      const levelTier = this.levelTier(context.level, facts, room)
      if (levelTier === undefined) continue
      if (levelTier > bestTier) continue
      if (levelTier < bestTier) {
        bestTier = levelTier
        best = undefined
      }
      const levelScore = this.levelScore(context.level, facts.levels)
      const score =
        100 -
        fillDistance * 8 -
        freeSlots * 0.5 +
        regionScore -
        loadPenalty +
        levelScore
      if (!best || score > best.score) {
        best = { room, score, reason: 'highest policy score', levelTier }
      }
    }
    return best
  }
  public get hasProtectedLevels (): boolean {
    return this.protectedLevels.size > 0
  }
  public isProtectedLevel (level: number | undefined): boolean {
    return level !== undefined && this.protectedLevels.has(level)
  }
  public allowsLevel (
    level: number | undefined,
    facts: RoomLevelFacts,
    room: RoomSnapshot
  ): boolean {
    return this.levelTier(level, facts, room) !== undefined
  }
  
  private levelTier (
    level: number | undefined,
    facts: RoomLevelFacts,
    room: RoomSnapshot
  ): number | undefined {
    if (this.protectedLevels.size === 0) return 0
    if (level !== undefined && this.protectedLevels.has(level)) {
      if (room.players === 0 && facts.tracked === 0) return 0
      if (facts.unknown > 0 || facts.tracked < room.players) return undefined
      for (const roomLevel of facts.levels) {
        if (this.protectedLevels.has(roomLevel)) return undefined
      }
      return facts.levels.size > 0 ? 1 : undefined
    }
    for (const roomLevel of facts.levels) {
      if (this.protectedLevels.has(roomLevel)) return undefined
    }
    return 0
  }
  private levelScore (
    level: number | undefined,
    roomLevels: ReadonlySet<number>
  ): number {
    if (level === undefined) {
      return roomLevels.size > 0 ? -this.options.unknownLevelPenalty : 0
    }
    if (roomLevels.size === 0) return 0
    return roomLevels.has(level)
      ? this.options.sameLevelBonus
      : -this.options.wrongLevelPenalty
  }
}
const EMPTY_LEVEL_FACTS: RoomLevelFacts = {
  levels: new Set<number>(),
  unknown: 0,
  tracked: 0
}
