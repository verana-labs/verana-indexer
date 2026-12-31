import type { Knex } from 'knex'

const ROLES = ['ecosystem', 'issuer_grantor', 'issuer', 'verifier_grantor', 'verifier', 'holder']

const ALL = ['GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'ACCREDITATION', 'CORPORATION', 'VERIFIABLE_SERVICE']
const KEY = 'PARTICIPATION_KEY'

// The (kind, metric) keys the statistics table allows in the log (spec table of Metric Columns). The participation metrics
// of an accreditation are written on the participation key; a cell the spec prints as a literal zero has no key.
const CELLS: [string, string[]][] = [
  ['accreditations', ALL],
  ...ROLES.map((r): [string, string[]] => [`accreditations_${r}`, ALL]),
  ['participations', ALL.filter((k) => k !== 'ACCREDITATION')],
  ...ROLES.map((r): [string, string[]] => [`participations_${r}`, ALL.filter((k) => k !== 'ACCREDITATION')]),
  ['tu', [...ALL.filter((k) => k !== 'ACCREDITATION'), KEY]],
  ['fiat_value', ['GLOBAL']],
  ['corporations', ['GLOBAL']],
  ['verifiable_services', ['GLOBAL']],
  ['active_ecosystems', ['GLOBAL', 'ECOSYSTEM']],
  ['archived_ecosystems', ['GLOBAL', 'ECOSYSTEM']],
  ['active_schemas', ['GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA']],
  ['archived_schemas', ['GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA']],
  ['issued', ALL],
  ['verified', ALL],
  ['ecosystem_slash_events', [...ALL.filter((k) => k !== 'ACCREDITATION'), KEY]],
  ['ecosystem_slashed_tu', [...ALL.filter((k) => k !== 'ACCREDITATION'), KEY]],
  ['ecosystem_repaid_tu', [...ALL.filter((k) => k !== 'ACCREDITATION'), KEY]],
  ['network_slash_events', ['GLOBAL', 'CORPORATION']],
  ['network_slashed_tu', ['GLOBAL', 'CORPORATION']],
  ['network_repaid_tu', ['GLOBAL', 'CORPORATION']],
]

// Counters of the Accreditation object (the children of an entry) share the log; no statistics row reads them
export const NOT_STATISTICS = ['children', ...ROLES.map((r) => `children_${r}`)]

export const allowedKeys = (): Set<string> =>
  new Set(CELLS.flatMap(([metric, kinds]) => kinds.map((k) => `${k}/${metric}`)))

// Every key the log or the current table holds that the spec table does not allow, and every GLOBAL key with an id
// other than 0
export async function keysOutsideSpec(db: Knex): Promise<string[]> {
  const allowed = allowedKeys()
  const out: string[] = []
  for (const table of ['entity_metric_changes', 'entity_metric_current']) {
    const { rows } = await db.raw(`SELECT DISTINCT kind, metric FROM ${table}`)
    for (const r of rows as { kind: string; metric: string }[])
      if (!NOT_STATISTICS.includes(r.metric) && !allowed.has(`${r.kind}/${r.metric}`))
        out.push(`${table}: ${r.kind}/${r.metric}`)
    const { rows: ids } = await db.raw(`SELECT DISTINCT metric FROM ${table} WHERE kind = 'GLOBAL' AND id <> 0`)
    for (const r of ids as { metric: string }[]) out.push(`${table}: GLOBAL/${r.metric} with an id`)
  }
  return out
}
