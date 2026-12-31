import { type ParamDef, param, parseDecimal, parseUint64OrZero } from '../framework'

// The pairs of the Standard List Filters on the counters of an object: lower bound inclusive, upper bound exclusive.
// Counters and `ecosystem_slash_events` take integers, `tu` a decimal string.
export const ACCREDITATION_BOUNDS = [
  'accreditations',
  'accreditations_ecosystem',
  'accreditations_issuer_grantor',
  'accreditations_issuer',
  'accreditations_verifier_grantor',
  'accreditations_verifier',
  'accreditations_holder',
] as const

const pair = (name: string, parser: ParamDef['parse']): ParamDef[] => [
  param(`min_${name}`, parser),
  param(`max_${name}`, parser),
]

export interface BoundOptions {
  // `participations` is a counter of the object (ecosystems and schemas, not accreditations)
  participations: boolean
}

export function counterBoundParams(options: BoundOptions): ParamDef[] {
  return [
    ...ACCREDITATION_BOUNDS.flatMap((n) => pair(n, parseUint64OrZero)),
    ...(options.participations ? pair('participations', parseUint64OrZero) : []),
    ...pair('tu', parseDecimal),
    ...pair('ecosystem_slash_events', parseUint64OrZero),
  ]
}

// The read of one metric of the row whose id is `idColumn`, 0 without a row: the current table at the head, the last log
// row at or below the block otherwise
export function metricSql(
  kind: string,
  idColumn: string,
  metric: string,
  height: number,
  head: boolean
): { text: string; bindings: string[] } {
  if (head) {
    return {
      text: `COALESCE((SELECT c.value FROM entity_metric_current c WHERE c.kind = ? AND c.id = ${idColumn} AND c.metric = ?), 0)`,
      bindings: [kind, metric],
    }
  }
  return {
    text: `COALESCE((SELECT c.value FROM entity_metric_changes c WHERE c.kind = ? AND c.id = ${idColumn} AND c.metric = ? AND c.height <= ?::int8 ORDER BY c.height DESC LIMIT 1), 0)`,
    bindings: [kind, metric, String(height)],
  }
}

interface Where {
  whereRaw: (sql: string, bindings: unknown[]) => unknown
}

const NAMES = [...ACCREDITATION_BOUNDS, 'participations', 'tu', 'ecosystem_slash_events']
const PARTICIPATION_METRICS = ['tu', 'ecosystem_slash_events']

// Where the metrics of a row are written: its own scope key, and for an accreditation entry the key of its participation
export interface BoundScope {
  kind: string
  idColumn: string
  // the metrics `tu` and `ecosystem_slash_events` are written under another key
  participation?: { kind: string; idColumn: string }
}

// The participation key id of an accreditation row `alias`
export const participationKeyOf = (alias: string): string =>
  `(SELECT k.id FROM participation_metric_keys k WHERE k.vs_id = ${alias}.vs_id AND k.schema_id = ${alias}.schema_id AND k.role = ${alias}.role)`

// Keeps the rows whose counters are inside the bounds the request gave
export function whereCounterBounds(
  q: Where,
  scope: BoundScope,
  height: number,
  head: boolean,
  params: Record<string, unknown>
): void {
  for (const name of NAMES) {
    const min = params[`min_${name}`]
    const max = params[`max_${name}`]
    if (min === undefined && max === undefined) continue
    const own = scope.participation && PARTICIPATION_METRICS.includes(name) ? scope.participation : scope
    const read = metricSql(own.kind, own.idColumn, name, height, head)
    // `tu` is stored as an integer of 10^-18 units
    const text = (bound: unknown): string =>
      name === 'tu' ? (bound as { scaled: bigint }).scaled.toString() : String(bound)
    if (min !== undefined) q.whereRaw(`${read.text} >= ?::numeric`, [...read.bindings, text(min)])
    if (max !== undefined) q.whereRaw(`${read.text} < ?::numeric`, [...read.bindings, text(max)])
  }
}
