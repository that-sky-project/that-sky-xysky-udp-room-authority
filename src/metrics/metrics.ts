import { Context, Effect, Layer, Metric, Ref } from 'effect'

/**
 * Metrics.
 *
 * Two kinds of number matter operationally and they are collected differently:
 *
 *   - **events** are counted as they happen: a move failed, a node was
 *     reclaimed, a telemetry frame was dropped
 *   - **state** is computed when scraped: how many rooms exist, how many players
 *     are stranded, how many rooms hold more than one level
 *
 * State is measured at scrape time on purpose. A gauge updated from many places
 * drifts the moment one of those places is missed; a gauge computed from the
 * actual state cannot.
 *
 * The output is Prometheus text format, which is a stable and very simple
 * contract: one line per sample, `# HELP` and `# TYPE` above each family.
 */

export type MetricKind = 'counter' | 'gauge'

export interface MetricDefinition {
  readonly name: string
  readonly help: string
  readonly kind: MetricKind
  /** Label names, in the order the sample supplies their values. */
  readonly labels?: ReadonlyArray<string> | undefined
}

/**
 * The metrics this service publishes.
 *
 * Names are stable: dashboards and alerts reference them.
 */
export const METRICS = {
  rooms: { name: 'qwd_rooms', help: 'Rooms currently known', kind: 'gauge' },
  players: { name: 'qwd_players', help: 'Players tracked across all rooms', kind: 'gauge' },
  levelMixViolations: {
    name: 'qwd_level_mix_violations',
    help: 'Rooms currently holding more than one level',
    kind: 'gauge',
  },
  playersStranded: {
    name: 'qwd_players_stranded',
    help: 'Players that need to leave a mixed room but have no target',
    kind: 'gauge',
  },
  telemetryGapRooms: {
    name: 'qwd_telemetry_gap_rooms',
    help: 'Rooms whose telemetry stream is currently out of sync',
    kind: 'gauge',
  },
  moves: {
    name: 'qwd_move_total',
    help: 'Move transactions by reason and terminal status',
    kind: 'counter',
    labels: ['reason', 'status'],
  },
  allocations: {
    name: 'qwd_allocation_total',
    help: 'Allocation outcomes by result',
    kind: 'counter',
    labels: ['outcome'],
  },
  nodeReclaimed: {
    name: 'qwd_node_reclaimed_total',
    help: 'Nodes reclaimed after their disconnect grace window expired',
    kind: 'counter',
  },
  nodeHeartbeatDead: {
    name: 'qwd_node_heartbeat_dead_total',
    help: 'Nodes terminated after their heartbeat lapsed',
    kind: 'counter',
  },
  telemetryRejected: {
    name: 'qwd_telemetry_rejected_total',
    help: 'Telemetry frames rejected by reason',
    kind: 'counter',
    labels: ['reason'],
  },
  commandsSent: {
    name: 'qwd_node_command_total',
    help: 'Commands sent to nodes by command and outcome',
    kind: 'counter',
    labels: ['command', 'outcome'],
  },
  mirrorResyncs: {
    name: 'qwd_mirror_resync_total',
    help: 'Mirror resynchronisations requested from nodes because a sequence chain broke',
    kind: 'counter',
  },
  nodeRttMs: {
    name: 'qwd_node_rtt_ms',
    help: 'Ping round-trip latency to the node, by node id',
    kind: 'gauge',
    labels: ['node'],
  },
} as const satisfies Record<string, MetricDefinition>

export type MetricKey = keyof typeof METRICS

export interface MetricsShape {
  /** Increment a counter. Unknown names are ignored rather than throwing. */
  readonly increment: (key: MetricKey, labelValues?: ReadonlyArray<string>, delta?: number) => Effect.Effect<void>
  /** Set a gauge's absolute value. */
  readonly setGauge: (key: MetricKey, value: number) => Effect.Effect<void>
  /** Set a labelled gauge sample to an absolute value. */
  readonly setLabeledGauge: (key: MetricKey, labelValues: ReadonlyArray<string>, value: number) => Effect.Effect<void>
  /** Compute gauges at scrape time; the callback must be fast and side-effect free. */
  readonly registerGauges: (callback: () => ReadonlyArray<{ key: MetricKey; value: number }>) => Effect.Effect<void>
  /** Render the current sample set in Prometheus text format. */
  readonly render: Effect.Effect<string>
}

export class Metrics extends Context.Service<Metrics, MetricsShape>()('qwd/Metrics') {}

/** Escape a label value for the Prometheus text format. */
const escapeLabel = (value: string): string =>
  value.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\n', '\\n')

const formatLabels = (names: ReadonlyArray<string>, values: ReadonlyArray<string>): string => {
  if (names.length === 0) return ''
  const pairs = names.map((name, index) => `${name}="${escapeLabel(values[index] ?? '')}"`)
  return `{${pairs.join(',')}}`
}

interface Sample {
  readonly values: ReadonlyArray<string>
  value: number
}

interface Family {
  readonly definition: MetricDefinition
  readonly samples: Map<string, Sample>
}

/**
 * A deterministic family state.
 *
 * Samples are keyed by their label values so that repeated increments of the
 * same combination update one line rather than appending duplicates.
 */
export const makeMetrics = () =>
  Effect.gen(function* () {
    const families = yield* Ref.make<ReadonlyMap<string, Family>>(
      new Map(
        Object.values(METRICS).map((definition) => [
          definition.name,
          { definition, samples: new Map<string, Sample>() },
        ]),
      ),
    )
    const gaugeSources = yield* Ref.make<ReadonlyArray<() => ReadonlyArray<{ key: MetricKey; value: number }>>>(
      [],
    )

    const increment: MetricsShape['increment'] = (key, labelValues = [], delta = 1) =>
      Effect.gen(function* () {
        const definition: MetricDefinition = METRICS[key]
        if (definition.kind !== 'counter') return
        const names = definition.labels ?? []
        const values = names.map((_, index) => labelValues[index] ?? '')
        const tag = values.join('\u0000')
        yield* Ref.update(families, (value) => {
          const family = value.get(definition.name)
          if (family === undefined) return value
          const next = new Map(value)
          const samples = new Map(family.samples)
          const existing = samples.get(tag)
          samples.set(tag, { values, value: (existing?.value ?? 0) + delta })
          next.set(definition.name, { definition, samples })
          return next
        })
      })

    const setGauge: MetricsShape['setGauge'] = (key, gaugeValue) =>
      Effect.gen(function* () {
        const definition: MetricDefinition = METRICS[key]
        if (definition.kind !== 'gauge') return
        yield* Ref.update(families, (value) => {
          const family = value.get(definition.name)
          if (family === undefined) return value
          const next = new Map(value)
          next.set(definition.name, { definition, samples: new Map([['', { values: [], value: gaugeValue }]]) })
          return next
        })
      })

    const setLabeledGauge: MetricsShape['setLabeledGauge'] = (key, labelValues, gaugeValue) =>
      Effect.gen(function* () {
        const definition: MetricDefinition = METRICS[key]
        if (definition.kind !== 'gauge') return
        const names = definition.labels ?? []
        const values = names.map((_, index) => labelValues[index] ?? '')
        const tag = values.join('\u0000')
        yield* Ref.update(families, (value) => {
          const family = value.get(definition.name)
          if (family === undefined) return value
          const next = new Map(value)
          const samples = new Map(family.samples)
          samples.set(tag, { values, value: gaugeValue })
          next.set(definition.name, { definition, samples })
          return next
        })
      })

    const registerGauges: MetricsShape['registerGauges'] = (callback) =>
      Ref.update(gaugeSources, (value) => [...value, callback])

    const render: MetricsShape['render'] = Effect.gen(function* () {
      // Compute scrape-time gauges before rendering so the output is one view.
      const sources = yield* Ref.get(gaugeSources)
      for (const source of sources) {
        for (const { key, value } of source()) {
          yield* setGauge(key, value)
        }
      }
      const snapshot = yield* Ref.get(families)
      const lines: string[] = []
      for (const family of snapshot.values()) {
        const { definition } = family
        lines.push(`# HELP ${definition.name} ${definition.help}`)
        lines.push(`# TYPE ${definition.name} ${definition.kind}`)
        const names = definition.labels ?? []
        for (const sample of family.samples.values()) {
          lines.push(`${definition.name}${formatLabels(names, sample.values)} ${sample.value}`)
        }
      }
      return `${lines.join('\n')}\n`
    })

    return { increment, setGauge, setLabeledGauge, registerGauges, render } satisfies MetricsShape
  })

export const metricsLayer = () => Layer.effect(Metrics, makeMetrics())

/** Expose a Metric definition as a labelled sample helper for debugging. */
export const describeMetric = (key: MetricKey): string => {
  const definition: MetricDefinition = METRICS[key]
  return `${definition.name} (${definition.kind}) ${definition.help}`
}

export { Metric }
