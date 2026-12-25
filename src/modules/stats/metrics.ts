// The statistics scopes of the log: the kinds of `entity_metric_changes.kind` that belong to accreditations and their
// participations. GLOBAL has id 0. The participation key has a kind of its own (participation_key.ts).
export const SCOPE_KINDS = [
  'GLOBAL',
  'ECOSYSTEM',
  'CREDENTIAL_SCHEMA',
  'ACCREDITATION',
  'CORPORATION',
  'VERIFIABLE_SERVICE',
] as const
export type ScopeKind = (typeof SCOPE_KINDS)[number]

export const GRANULARITIES = ['HOUR', 'DAY', 'MONTH'] as const
export type Granularity = (typeof GRANULARITIES)[number]

export interface StatMetric {
  name: string
  decimal: boolean
}

// The 18 metrics of the statistics table, in spec order
export const STAT_METRICS: readonly StatMetric[] = [
  { name: 'accreditations', decimal: false },
  { name: 'participations', decimal: false },
  { name: 'tu', decimal: true },
  { name: 'fiat_value', decimal: true },
  { name: 'corporations', decimal: false },
  { name: 'verifiable_services', decimal: false },
  { name: 'active_ecosystems', decimal: false },
  { name: 'archived_ecosystems', decimal: false },
  { name: 'active_schemas', decimal: false },
  { name: 'archived_schemas', decimal: false },
  { name: 'issued', decimal: false },
  { name: 'verified', decimal: false },
  { name: 'ecosystem_slash_events', decimal: false },
  { name: 'ecosystem_slashed_tu', decimal: true },
  { name: 'ecosystem_repaid_tu', decimal: true },
  { name: 'network_slash_events', decimal: false },
  { name: 'network_slashed_tu', decimal: true },
  { name: 'network_repaid_tu', decimal: true },
]

export const STAT_METRIC_NAMES: readonly string[] = STAT_METRICS.map((m) => m.name)

// The metrics an entry reads from its participation key, across deposit generations
export const KEY_METRICS: readonly string[] = [
  'tu',
  'ecosystem_slash_events',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
]

export const cumulativeColumn = (metric: string): string => `c_${metric}`
export const deltaColumn = (metric: string): string => `d_${metric}`

export const STATS_TABLE = 'stats_row'

export type MetricValues = Record<string, bigint>

export const zeroValues = (): MetricValues => Object.fromEntries(STAT_METRIC_NAMES.map((n) => [n, BigInt(0)]))
