import type { Knex } from 'knex'
import { scaledOf } from '../../src/modules/td/decimal'
import { expectedCounters } from './m5b_counters'

const SCALE = BigInt(10) ** BigInt(18)

export interface Oracle {
  // `kind/id/metric` to value, only nonzero values
  values: Map<string, bigint>
}

export const COVERED = [
  'accreditations',
  'participations',
  'tu',
  'fiat_value',
  'corporations',
  'verifiable_services',
  'active_ecosystems',
  'archived_ecosystems',
  'active_schemas',
  'archived_schemas',
  'issued',
  'verified',
  'ecosystem_slash_events',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
  'network_slash_events',
  'network_slashed_tu',
  'network_repaid_tu',
]

const at = (h: number): string => `valid_from <= ${h} AND (valid_to IS NULL OR valid_to > ${h})`

type Row = Record<string, string | boolean | null>

// Recomputes the covered metrics at block `height` from the version tables, by plain loops
export async function oracleAt(db: Knex, height: number): Promise<Oracle> {
  const values = new Map<string, bigint>()
  const add = (kind: string, id: number | string, metric: string, v: bigint | number) => {
    const key = `${kind}/${id}/${metric}`
    values.set(key, (values.get(key) ?? BigInt(0)) + BigInt(v))
  }
  const rows = async (table: string, extra = ''): Promise<Row[]> =>
    (await db.raw(`SELECT * FROM ${table} WHERE ${at(height)} ${extra}`)).rows as Row[]

  const corporations = await rows('corporation_v')
  add('GLOBAL', 0, 'corporations', corporations.length)
  const services = await rows('verifiable_service_v')
  add('GLOBAL', 0, 'verifiable_services', services.length)
  const owner = new Map(services.map((s) => [Number(s.entry_id), Number(s.corporation_id)]))

  for (const e of await rows('ecosystem_v')) {
    const metric = e.archived === true ? 'archived_ecosystems' : 'active_ecosystems'
    add('GLOBAL', 0, metric, 1)
    add('ECOSYSTEM', Number(e.entry_id), metric, 1)
  }
  const schemas = await rows('credential_schema_v')
  const ecosystemOf = new Map(schemas.map((s) => [Number(s.entry_id), Number(s.ecosystem_id)]))
  for (const s of schemas) {
    const metric = s.archived === true ? 'archived_schemas' : 'active_schemas'
    add('GLOBAL', 0, metric, 1)
    add('ECOSYSTEM', Number(s.ecosystem_id), metric, 1)
    add('CREDENTIAL_SCHEMA', Number(s.entry_id), metric, 1)
  }

  const keys = (await db.raw('SELECT id, vs_id, schema_id, role FROM participation_metric_keys')).rows as Row[]
  const keyId = new Map(keys.map((k) => [`${k.vs_id}/${k.schema_id}/${k.role}`, Number(k.id)]))
  for (const d of await rows('participation_trust_deposit_v', 'AND deleted = false')) {
    const tu = scaledOf(String(d.tu))
    const scopes: [string, number][] = [
      ['GLOBAL', 0],
      ['CREDENTIAL_SCHEMA', Number(d.schema_id)],
      ['ECOSYSTEM', ecosystemOf.get(Number(d.schema_id)) as number],
      ['CORPORATION', owner.get(Number(d.vs_id)) as number],
      ['VERIFIABLE_SERVICE', Number(d.vs_id)],
    ]
    for (const [kind, id] of scopes) {
      add(kind, id, 'participations', 1)
      add(kind, id, `participations_${String(d.role).toLowerCase()}`, 1)
      add(kind, id, 'tu', tu)
    }
    const k = keyId.get(`${d.vs_id}/${d.schema_id}/${d.role}`)
    if (k !== undefined) add('PARTICIPATION_KEY', k, 'tu', tu)
  }

  const peg = await db.raw(`SELECT peg FROM td_epoch_state WHERE height <= ${height} ORDER BY height DESC LIMIT 1`)
  if (peg.rows.length > 0)
    add('GLOBAL', 0, 'fiat_value', ((values.get('GLOBAL/0/tu') ?? BigInt(0)) * scaledOf(peg.rows[0].peg)) / SCALE)

  // slashes and repayments, one row each in the sanction table
  const sanctions = (await db.raw(`SELECT * FROM td_sanction WHERE height <= ${height} ORDER BY id`)).rows as Row[]
  for (const x of sanctions) {
    const amount = (column: string) => scaledOf(String(x[column] ?? '0'))
    const participation = x.vs_id !== null && x.schema_id !== null
    const scopes = (): [string, number][] => {
      const eco = ecosystemOf.get(Number(x.schema_id)) as number
      return [
        ['GLOBAL', 0],
        ['CREDENTIAL_SCHEMA', Number(x.schema_id)],
        ['ECOSYSTEM', eco],
        ['CORPORATION', Number(x.corporation_id)],
        ['VERIFIABLE_SERVICE', Number(x.vs_id)],
      ]
    }
    const withKey = (): [string, number][] => {
      const k = keyId.get(`${x.vs_id}/${x.schema_id}/${x.role}`)
      return k === undefined ? scopes() : [...scopes(), ['PARTICIPATION_KEY', k]]
    }
    if (x.kind === 'ECOSYSTEM_SLASH')
      for (const [kind, id] of withKey()) {
        add(kind, id, 'ecosystem_slash_events', 1)
        add(kind, id, 'ecosystem_slashed_tu', amount('tu_amount'))
      }
    else if (x.kind === 'REPAYMENT' && participation)
      for (const [kind, id] of withKey()) add(kind, id, 'ecosystem_repaid_tu', amount('debt_tu'))
    else if (x.kind === 'REPAYMENT')
      for (const [kind, id] of [
        ['GLOBAL', 0],
        ['CORPORATION', Number(x.corporation_id)],
      ] as [string, number][])
        add(kind, id, 'network_repaid_tu', amount('debt_tu'))
    else if (x.kind === 'NETWORK_SLASH')
      for (const [kind, id] of [
        ['GLOBAL', 0],
        ['CORPORATION', Number(x.corporation_id)],
      ] as [string, number][]) {
        add(kind, id, 'network_slash_events', 1)
        add(kind, id, 'network_slashed_tu', amount('tu_amount'))
      }
  }

  const exchanges = (await db.raw(`SELECT * FROM exchange_record_v WHERE height <= ${height}`)).rows as Row[]
  for (const x of exchanges) {
    const metric = x.kind === 'ISSUANCE' ? 'issued' : 'verified'
    const entry = x.kind === 'ISSUANCE' ? x.issuer_entry_id : x.verifier_entry_id
    const accreditation = x.kind === 'ISSUANCE' ? x.issuer_accreditation_id : x.verifier_accreditation_id
    add('GLOBAL', 0, metric, 1)
    add('ECOSYSTEM', Number(x.ecosystem_id), metric, 1)
    add('CREDENTIAL_SCHEMA', Number(x.schema_id), metric, 1)
    add('CORPORATION', Number(x.corporation_id), metric, 1)
    if (entry !== null) add('VERIFIABLE_SERVICE', Number(entry), metric, 1)
    if (accreditation !== null) add('ACCREDITATION', Number(accreditation), metric, 1)
  }

  // the accreditation counters, per role too: every live entry evaluated at the block (window, bars), counted in its
  // ancestors and in every scope above it
  const block = await db('blocks').where('height', String(height)).first('time_ns')
  if (block !== undefined)
    for (const [k, v] of await expectedCounters(db, height))
      if (k.split('/')[2].startsWith('accreditations')) values.set(k, v)
  for (const [k, v] of [...values]) if (v === BigInt(0)) values.delete(k)
  return { values }
}

// The log value of every key of the covered metrics at `height`
export async function logValuesAt(db: Knex, height: number): Promise<Map<string, bigint>> {
  const { rows } = await db.raw(
    `SELECT DISTINCT ON (kind, id, metric) kind, id::text, metric, value::text AS value
     FROM entity_metric_changes WHERE height <= ${height} AND (metric = ANY(?) OR metric LIKE 'participations\\_%' OR metric LIKE 'accreditations\\_%')
     ORDER BY kind, id, metric, height DESC`,
    [`{${COVERED.join(',')}}`]
  )
  const out = new Map<string, bigint>()
  for (const r of rows as { kind: string; id: string; metric: string; value: string }[])
    if (BigInt(r.value) !== BigInt(0)) out.set(`${r.kind}/${r.id}/${r.metric}`, BigInt(r.value))
  return out
}

// The differences between the oracle and the log at `height`, as sorted lines; empty when they agree
export async function oracleDifferences(db: Knex, height: number, only?: string[]): Promise<string[]> {
  const keep = (k: string): boolean =>
    only === undefined || only.some((m) => k.endsWith(`/${m}`) || k.includes(`/${m}_`))
  const want = new Map([...(await oracleAt(db, height)).values].filter(([k]) => keep(k)))
  const have = new Map([...(await logValuesAt(db, height))].filter(([k]) => keep(k)))
  const out: string[] = []
  for (const [k, v] of want) if (have.get(k) !== v) out.push(`${k}: oracle ${v}, log ${have.get(k) ?? 0}`)
  for (const [k, v] of have) if (!want.has(k)) out.push(`${k}: oracle 0, log ${v}`)
  return out.sort()
}
