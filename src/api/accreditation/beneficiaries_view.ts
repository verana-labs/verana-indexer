import { encodeDec18, encodeTimeNs } from '../../core/encode'
import { IDENTITY_FIELDS } from '../../modules/ac/derived/u4_proxy'
import { roleName } from '../../modules/ac/roles'
import { atHeight, type RouteCtx } from '../framework'

type Row = Record<string, unknown>
export type Entry = Record<string, unknown>
export type Identity = Record<(typeof IDENTITY_FIELDS)[number], string | null>

const ZERO_TIME = '0001-01-01T00:00:00Z'
const NS_PER_MS = BigInt(1000000)

// "0" and an absent id are no reference
const idOf = (v: unknown): string | null =>
  v === null || v === undefined || v === '' || String(v) === '0' ? null : String(v)
const uintOf = (v: unknown): string => (v === null || v === undefined || v === '' ? '0' : String(v))
const textOf = (v: unknown): string => (v === null || v === undefined ? '' : String(v))

// A Timestamp of the node, whole seconds; absent, null and the zero time are null
function timeOf(v: unknown): string | null {
  if (v === null || v === undefined || v === '' || v === ZERO_TIME) return null
  const ms = typeof v === 'string' ? Date.parse(v) : Number.NaN
  return Number.isNaN(ms) ? String(v) : encodeTimeNs(BigInt(ms) * NS_PER_MS, 'seconds')
}

function decOf(v: unknown): string | null {
  if (v === null || v === undefined || v === '') return null
  try {
    return encodeDec18(v as string)
  } catch {
    return String(v)
  }
}

// The node's Accreditation in the encodings of Get Accreditation: ids as decimal strings, null for no validator and for an
// unset time or rate, the role by name, decimals with 18 digits
export function normalizeEntry(raw: Entry): Entry {
  return {
    id: String(raw.id),
    schema_id: String(raw.schema_id),
    role: roleName(raw.role) ?? String(raw.role),
    vs_id: String(raw.vs_id),
    created: timeOf(raw.created),
    effective_from: timeOf(raw.effective_from),
    effective_until: timeOf(raw.effective_until),
    validation_fees: uintOf(raw.validation_fees),
    issuance_fees: uintOf(raw.issuance_fees),
    verification_fees: uintOf(raw.verification_fees),
    validator_accreditation_id: idOf(raw.validator_accreditation_id),
    onboarding_state: String(raw.onboarding_state),
    onboarding_exp: timeOf(raw.onboarding_exp),
    onboarding_last_state_change: timeOf(raw.onboarding_last_state_change),
    onboarding_fees: uintOf(raw.onboarding_fees),
    onboarding_deposit: uintOf(raw.onboarding_deposit),
    onboarding_funding_account: textOf(raw.onboarding_funding_account),
    onboarding_summary_digest: textOf(raw.onboarding_summary_digest),
    issuance_fee_discount: decOf(raw.issuance_fee_discount) ?? encodeDec18('0'),
    verification_fee_discount: decOf(raw.verification_fee_discount) ?? encodeDec18('0'),
    vua_reward_rate: decOf(raw.vua_reward_rate),
  }
}

const NONE: Identity = {
  vid: null,
  corporation_id: null,
  ecosystem_id: null,
  validator_vs_id: null,
  validator_corporation_id: null,
}

const numeric = (ids: (string | null)[]): string[] => [
  ...new Set(ids.filter((id): id is string => id !== null && /^[0-9]{1,18}$/.test(id))),
]

const versions = (ctx: RouteCtx, table: string, alias: string) =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

// The identity fields of Get Accreditation for entries the node returned, read at the response block, by entry id. An
// entry the indexer does not hold at the block has all five null; a deleted one is read in its last state.
export async function identityOf(ctx: RouteCtx, entries: Entry[]): Promise<Map<string, Identity>> {
  const out = new Map<string, Identity>()
  const ids = numeric(entries.map((e) => String(e.id)))
  const own = new Map(
    (
      (await versions(ctx, 'accreditation_v', 'a')
        .whereIn('a.entry_id', ids)
        .select('a.entry_id', 'a.vs_id', 'a.schema_id', 'a.validator_accreditation_id')) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const validatorIds = numeric([...own.values()].map((r) => idOf(r.validator_accreditation_id)))
  const validators = new Map(
    (validatorIds.length === 0
      ? []
      : ((await versions(ctx, 'accreditation_v', 'v')
          .whereIn('v.entry_id', validatorIds)
          .select('v.entry_id', 'v.vs_id')) as Row[])
    ).map((r) => [String(r.entry_id), r])
  )
  const vsIds = numeric([
    ...[...own.values()].map((r) => String(r.vs_id)),
    ...[...validators.values()].map((r) => String(r.vs_id)),
  ])
  const services = new Map(
    (vsIds.length === 0
      ? []
      : ((await versions(ctx, 'verifiable_service_v', 's')
          .whereIn('s.entry_id', vsIds)
          .select('s.entry_id', 's.vid', 's.corporation_id')) as Row[])
    ).map((r) => [String(r.entry_id), r])
  )
  const schemaIds = numeric([...own.values()].map((r) => String(r.schema_id)))
  const schemas = new Map(
    (schemaIds.length === 0
      ? []
      : ((await versions(ctx, 'credential_schema_v', 'c')
          .whereIn('c.entry_id', schemaIds)
          .select('c.entry_id', 'c.ecosystem_id')) as Row[])
    ).map((r) => [String(r.entry_id), r])
  )
  for (const e of entries) {
    const id = String(e.id)
    const row = own.get(id)
    if (!row) {
      out.set(id, { ...NONE })
      continue
    }
    const service = services.get(String(row.vs_id))
    const validator = validators.get(idOf(row.validator_accreditation_id) ?? '')
    const validatorService = validator ? services.get(String(validator.vs_id)) : undefined
    const schema = schemas.get(String(row.schema_id))
    out.set(id, {
      vid: service ? String(service.vid) : null,
      corporation_id: service ? String(service.corporation_id) : null,
      ecosystem_id: schema ? String(schema.ecosystem_id) : null,
      validator_vs_id: validator ? String(validator.vs_id) : null,
      validator_corporation_id: validatorService ? String(validatorService.corporation_id) : null,
    })
  }
  return out
}
