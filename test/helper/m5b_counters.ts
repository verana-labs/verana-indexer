import type { Knex } from 'knex'

type Row = Record<string, unknown>
export type Expected = Map<string, bigint>

const key = (kind: string, id: unknown, metric: string): string => `${kind}/${String(id)}/${metric}`

const ROLES = ['ecosystem', 'issuer_grantor', 'issuer', 'verifier_grantor', 'verifier', 'holder']

const atHeight = (q: Knex.QueryBuilder, alias: string, height: number): Knex.QueryBuilder =>
  q
    .where(`${alias}.valid_from`, '<=', String(height))
    .where((b) => b.whereNull(`${alias}.valid_to`).orWhere(`${alias}.valid_to`, '>', String(height)))

// The counters the rules give at a block, from the versioned rows alone: `accreditations` of every scope through the
// closure, `children`, and `participations`. One walk, written out directly, the way a reader of the rules would.
export async function expectedCounters(db: Knex, height: number): Promise<Expected> {
  const out: Expected = new Map()
  const add = (k: string, n: number): void => void out.set(k, (out.get(k) ?? BigInt(0)) + BigInt(n))
  const time = BigInt(((await db('blocks').where('height', String(height)).first('time_ns')) as Row).time_ns as string)
  const floor = time - (time % BigInt(1000000000))
  const entries = (await atHeight(db('accreditation_v as a'), 'a', height).select('a.*')) as Row[]
  const services = new Map<string, Row>(
    (
      (await atHeight(db('verifiable_service_v as s'), 's', height).select('s.entry_id', 's.corporation_id')) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const schemas = new Map<string, Row>(
    ((await atHeight(db('credential_schema_v as c'), 'c', height).select('c.entry_id', 'c.ecosystem_id')) as Row[]).map(
      (r) => [String(r.entry_id), r]
    )
  )
  const deposits = (await atHeight(db('participation_trust_deposit_v as p'), 'p', height)
    .where('p.deleted', false)
    .select('p.vs_id', 'p.schema_id', 'p.role', 'p.excluded', 'p.unrepaid_slash')) as Row[]
  const trust = new Map<string, Row>(
    (
      (await atHeight(db('trust_deposit_v as t'), 't', height).select(
        't.entry_id',
        't.excluded',
        't.unrepaid_slash'
      )) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const byId = new Map<string, Row>(entries.map((e) => [String(e.entry_id), e]))
  // the validators above an entry, nearest first, deleted ones and one a genesis names without listing included
  const ancestorsOf = (e: Row): string[] => {
    const seen: string[] = []
    let id = e.validator_accreditation_id === null ? null : String(e.validator_accreditation_id)
    while (id !== null && id !== String(e.entry_id) && !seen.includes(id)) {
      seen.push(id)
      const at = byId.get(id)
      id = at === undefined || at.validator_accreditation_id === null ? null : String(at.validator_accreditation_id)
    }
    return seen
  }
  const barredKey = new Map(
    deposits.map((p) => [`${p.vs_id}/${p.schema_id}/${p.role}`, p.excluded === true || Number(p.unrepaid_slash) > 0])
  )
  for (const e of entries) {
    if (e.deleted === true) continue
    const role = String(e.role).toLowerCase()
    const service = services.get(String(e.vs_id)) as Row
    const trustRow = trust.get(String(service.corporation_id))
    const corporationBarred =
      trustRow !== undefined && (trustRow.excluded === true || Number(trustRow.unrepaid_slash) > 0)
    const participationBarred = barredKey.get(`${e.vs_id}/${e.schema_id}/${e.role}`) === true
    const from = e.effective_from === null ? null : BigInt(e.effective_from as string)
    const until = e.effective_until === null ? null : BigInt(e.effective_until as string)
    const active =
      from !== null && from <= floor && (until === null || until > floor) && !participationBarred && !corporationBarred
    if (e.validator_accreditation_id !== null && e.role !== 'ECOSYSTEM') {
      add(key('ACCREDITATION', e.validator_accreditation_id, 'children'), 1)
      add(key('ACCREDITATION', e.validator_accreditation_id, `children_${role}`), 1)
    }
    if (!active) continue
    const scopes: [string, unknown][] = [
      ...ancestorsOf(e).map((a): [string, unknown] => ['ACCREDITATION', a]),
      ['CREDENTIAL_SCHEMA', e.schema_id],
      ['ECOSYSTEM', (schemas.get(String(e.schema_id)) as Row).ecosystem_id],
      ['CORPORATION', service.corporation_id],
      ['VERIFIABLE_SERVICE', e.vs_id],
      ['GLOBAL', 0],
    ]
    for (const [kind, id] of scopes) {
      add(key(kind, id, 'accreditations'), 1)
      add(key(kind, id, `accreditations_${role}`), 1)
    }
  }
  for (const p of deposits) {
    const role = String(p.role).toLowerCase()
    const scopes: [string, unknown][] = [
      ['CREDENTIAL_SCHEMA', p.schema_id],
      ['ECOSYSTEM', (schemas.get(String(p.schema_id)) as Row).ecosystem_id],
      ['CORPORATION', (services.get(String(p.vs_id)) as Row).corporation_id],
      ['VERIFIABLE_SERVICE', p.vs_id],
      ['GLOBAL', 0],
    ]
    for (const [kind, id] of scopes) {
      add(key(kind, id, 'participations'), 1)
      add(key(kind, id, `participations_${role}`), 1)
    }
  }
  for (const [k, v] of [...out]) if (v === BigInt(0)) out.delete(k)
  return out
}

const NAMES = [
  'accreditations',
  'participations',
  'children',
  ...ROLES.flatMap((r) => [`accreditations_${r}`, `participations_${r}`, `children_${r}`]),
]

// The counters the log holds at a block (the last row of each key at or below it), the nonzero ones
export async function loggedCounters(db: Knex, height: number): Promise<Expected> {
  const rows = (await db('entity_metric_changes')
    .whereIn('metric', NAMES)
    .where('height', '<=', String(height))
    .distinctOn(['kind', 'id', 'metric'])
    .orderBy([{ column: 'kind' }, { column: 'id' }, { column: 'metric' }, { column: 'height', order: 'desc' }])
    .select('kind', 'id', 'metric', db.raw('value::text AS value'))) as Row[]
  const out: Expected = new Map()
  for (const r of rows)
    if (BigInt(r.value as string) !== BigInt(0))
      out.set(key(String(r.kind), r.id, String(r.metric)), BigInt(r.value as string))
  return out
}

// Where two maps differ, as lines to show in a failure
export function differences(want: Expected, have: Expected): string[] {
  const out: string[] = []
  for (const [k, v] of want) if (have.get(k) !== v) out.push(`${k}: want ${v}, have ${have.get(k) ?? 0}`)
  for (const [k, v] of have) if (!want.has(k)) out.push(`${k}: want 0, have ${v}`)
  return out
}
