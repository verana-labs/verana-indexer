// The Resolve sections that read chain tables at the response block: corporation, accreditations, ecosystems, statistics.
// The objects come from the renderers of the other methods; the section carries their fields in camelCase.
import { encodeInt64 } from '../../core/encode'
import { timeText } from '../../modules/_values'
import { ecosystemsOfEntries } from '../../resolver/state/ecosystem_match'
import { renderAccreditations, versionOfRow } from '../accreditation/view'
import { countersAt } from '../exchange/counters'
import { atHeight, type Body, type RouteCtx, responseTimeNs } from '../framework'
import { versionsByOwner } from '../governance-framework/view'
import { renderSummaries, tdAt } from '../trust-deposit/td_rows'
import { renderDeposits } from '../trust-deposit/view'
import type { ResolveBody } from './request'

type Row = Record<string, unknown>
type Json = Record<string, unknown>

const camelKey = (key: string): string => key.replace(/_([a-z0-9])/g, (_m, c: string) => c.toUpperCase())

// The named members of a snake_case object, camelCased, in the order of `names`
function pick(source: Json, names: readonly string[]): Json {
  const out: Json = {}
  for (const name of names) out[camelKey(name)] = source[name]
  return out
}

const idOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : encodeInt64(String(v)))

const PARTICIPATION = [
  'vs_id',
  'schema_id',
  'role',
  'corporation_id',
  'ecosystem_id',
  'tu',
  'fiat_cost',
  'fiat_value',
  'unrepaid_slash',
  'unrepaid_fiat',
  'slash_count',
  'excluded',
  'barred',
  'accreditation_ids',
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
] as const

const ACCREDITATION = [
  'id',
  'schema_id',
  'ecosystem_id',
  'role',
  'vs_id',
  'validator_accreditation_id',
  'onboarding_state',
  'effective_from',
  'effective_until',
  'accreditation_state',
  'active',
  'recognized',
  'excluded_above',
  'renewal_pending',
] as const

const DELETED = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash'] as const

const TRUST_DEPOSIT = [
  'corporation_id',
  'tu',
  'fiat_cost',
  'fiat_value',
  'tu_peg_value',
  'unrepaid_slash',
  'unrepaid_fiat',
  'slash_count',
  'excluded',
  'barred',
] as const

// The active governance framework version of an owner, as the section shows it; absent when there is none
async function frameworkOf(
  ctx: RouteCtx,
  owner: 'ecosystem_id' | 'corporation_id',
  ids: Map<string, number>
): Promise<Map<string, Json>> {
  const versions = await versionsByOwner(ctx, owner, ids, 'ACTIVE_ONLY', undefined)
  const out = new Map<string, Json>()
  for (const [id, list] of versions) {
    const v = list[0] as Body | undefined
    if (!v) continue
    out.set(id, {
      version: v.version,
      activeSince: v.active_since,
      documents: (v.documents as Body[]).map((d) => pick(d, ['language', 'url', 'digest_sri'])),
    })
  }
  return out
}

// `corporation`: the owner of the entry
export async function corporationSection(
  ctx: RouteCtx,
  corporationId: string,
  withFramework: boolean
): Promise<Json | null> {
  const row = (await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.entry_id', corporationId)
    .first('v.*')) as Row | undefined
  if (!row) return null
  const vs =
    row.vs_id === null
      ? undefined
      : ((await atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
          .where('s.entry_id', String(row.vs_id))
          .first('s.vid')) as Row | undefined)
  const deposits = (await tdAt(ctx).where('t.entry_id', corporationId).select('t.*')) as Row[]
  const summary = (await renderSummaries(ctx, deposits))[0]
  const out: Json = {
    id: idOrNull(row.entry_id),
    policyAddress: String(row.policy_address),
    vsId: idOrNull(row.vs_id),
    vid: vs ? String(vs.vid) : null,
    created: timeText(row.created),
    language: String(row.language),
    activeVersion: Number(row.active_version),
    acceptedNgfVersion: Number(row.accepted_ngf_version),
    sponsorCorporationId: idOrNull(row.sponsor_corporation_id),
    trustDeposit: summary ? pick(summary, TRUST_DEPOSIT) : null,
  }
  if (withFramework) {
    const gf = (await frameworkOf(ctx, 'corporation_id', new Map([[corporationId, Number(row.active_version)]]))).get(
      corporationId
    )
    if (gf) out.governanceFramework = gf
  }
  return out
}

// `accreditations`: the entries of the entry, filtered by state, role and schema
export async function accreditationsSection(
  ctx: RouteCtx,
  vsId: string,
  options: NonNullable<Extract<ResolveBody['accreditations'], object>>,
  statistics: boolean
): Promise<Json[]> {
  const rows = (await atHeight(ctx.db('accreditation_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.vs_id', vsId)
    .orderBy('v.entry_id')
    .select('v.*')) as Row[]
  const rendered = await renderAccreditations(
    ctx.db,
    rows.map(versionOfRow),
    ctx.height,
    ctx.view.current,
    await responseTimeNs(ctx)
  )
  const states = new Set(options.states)
  return rendered
    .filter(
      (a) =>
        states.has(String(a.accreditation_state)) &&
        (options.roles === null || options.roles.includes(String(a.role))) &&
        (options.schemaIds === null || options.schemaIds.includes(String(a.schema_id)))
    )
    .map((a) => {
      const out = pick(a, ACCREDITATION)
      out.participation = a.participation ? pick(a.participation as Json, PARTICIPATION) : null
      Object.assign(out, pick(a, DELETED))
      if (statistics) Object.assign(out, pick(a, ['issued', 'verified']))
      return out
    })
}

// `statistics`: the counters of the entry and one item per live participation deposit
export async function statisticsSection(ctx: RouteCtx, vsId: string): Promise<Json> {
  const counters = (await countersAt(ctx.db, 'VERIFIABLE_SERVICE', [vsId], ctx.height)).get(vsId)
  const rows = (await atHeight(ctx.db('participation_trust_deposit_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.vs_id', vsId)
    .where('v.deleted', false)
    .select('v.*')) as Row[]
  rows.sort((a, b) => Number(BigInt(a.schema_id as string) - BigInt(b.schema_id as string)) || cmp(a.role, b.role))
  const items = await renderDeposits(ctx, rows, { full: false })
  return {
    service: { issued: counters?.issued ?? 0, verified: counters?.verified ?? 0 },
    participations: items.map((p) => pick(p, ['schema_id', 'role', 'tu', 'slash_count', 'barred', 'excluded'])),
  }
}

const cmp = (a: unknown, b: unknown): number => (String(a) < String(b) ? -1 : String(a) > String(b) ? 1 : 0)

export interface EcosystemMatch {
  match: 'CURRENT' | 'FORMER'
  transitionUntil: string | null
}

// `ecosystems`: the ecosystems the DID identifies. `matchOf` says how the DID matches an ecosystem (null: it does not);
// only the ecosystems of the entries that hold or held the DID, `entries`, can match.
export async function ecosystemsSection(
  ctx: RouteCtx,
  options: NonNullable<Extract<ResolveBody['ecosystems'], object>>,
  statistics: boolean,
  matchOf: (ecosystemId: string, vsId: string) => Promise<EcosystemMatch | null>,
  entries: readonly string[]
): Promise<Json[]> {
  if (entries.length === 0) return []
  const rows = (await ecosystemsOfEntries(
    atHeight(ctx.db('ecosystem_v as v'), ctx.view, { alias: 'v', current: true }),
    'v',
    entries,
    ctx.height
  )
    .modify((q) => {
      if (!options.includeArchived) q.where('v.archived', false)
    })
    .orderBy('v.entry_id')
    .select('v.*')) as Row[]
  const matched: { row: Row; match: EcosystemMatch }[] = []
  for (const row of rows) {
    const match = await matchOf(String(row.entry_id), String(row.vs_id))
    if (match) matched.push({ row, match })
  }
  if (matched.length === 0) return []
  const ids = matched.map((m) => String(m.row.entry_id))
  const owners = new Map(
    (
      (await atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
        .whereIn('s.entry_id', [...new Set(matched.map((m) => String(m.row.vs_id)))])
        .select('s.entry_id', 's.corporation_id')) as Row[]
    ).map((r) => [String(r.entry_id), String(r.corporation_id)])
  )
  const counters = statistics ? await countersAt(ctx.db, 'ECOSYSTEM', ids, ctx.height) : null
  const frameworks = options.governanceFramework
    ? await frameworkOf(
        ctx,
        'ecosystem_id',
        new Map(matched.map((m) => [String(m.row.entry_id), Number(m.row.active_version)]))
      )
    : null
  const schemas = options.credentialSchemas
    ? await schemasOf(ctx, ids, options.credentialSchemas.includeArchived, statistics)
    : null
  return matched.map(({ row, match }) => {
    const id = String(row.entry_id)
    const out: Json = {
      id: idOrNull(row.entry_id),
      vsId: idOrNull(row.vs_id),
      corporationId: owners.has(String(row.vs_id)) ? encodeInt64(owners.get(String(row.vs_id)) as string) : null,
      match: match.match,
      transitionUntil: match.transitionUntil,
      archived: row.archived === true,
      activeVersion: Number(row.active_version),
    }
    if (frameworks?.has(id)) out.governanceFramework = frameworks.get(id)
    if (schemas) out.credentialSchemas = schemas.get(id) ?? []
    if (counters) Object.assign(out, counters.get(id) ?? { issued: 0, verified: 0 })
    return out
  })
}

// The credential schemas of the ecosystems, by ecosystem
async function schemasOf(
  ctx: RouteCtx,
  ecosystemIds: string[],
  includeArchived: boolean,
  statistics: boolean
): Promise<Map<string, Json[]>> {
  const rows = (await atHeight(ctx.db('credential_schema_v as v'), ctx.view, { alias: 'v', current: true })
    .whereIn('v.ecosystem_id', ecosystemIds)
    .modify((q) => {
      if (!includeArchived) q.where('v.archived', false)
    })
    .orderBy('v.entry_id')
    .select('v.*')) as Row[]
  const counters = statistics
    ? await countersAt(
        ctx.db,
        'CREDENTIAL_SCHEMA',
        rows.map((r) => String(r.entry_id)),
        ctx.height
      )
    : null
  const out = new Map<string, Json[]>()
  for (const r of rows) {
    const item: Json = {
      id: idOrNull(r.entry_id),
      archived: r.archived === true,
      ecsKind: r.ecs_kind === null || r.ecs_kind === undefined ? null : String(r.ecs_kind),
      credentialFormat: String(r.credential_format),
      credentialAnchoring: String(r.credential_anchoring),
      issuerOnboardingMode: String(r.issuer_onboarding_mode),
      verifierOnboardingMode: String(r.verifier_onboarding_mode),
      holderOnboardingMode: String(r.holder_onboarding_mode),
    }
    if (counters) Object.assign(item, counters.get(String(r.entry_id)) ?? { issued: 0, verified: 0 })
    const list = out.get(String(r.ecosystem_id)) ?? []
    list.push(item)
    out.set(String(r.ecosystem_id), list)
  }
  return out
}
