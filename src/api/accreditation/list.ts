import type { Knex } from 'knex'
import type { Version } from '../../core/types'
import { wholeSecondsNs } from '../../modules/_values'
import { applicantCorporationAt, onboardingEligibilityAt } from '../../modules/ac/derived'
import {
  versionsBarredSql,
  versionsJoinSql,
  versionsRenewalSql,
  versionsStateSql,
} from '../../modules/ac/derived/u1_state'
import { ACCREDITATION_ROLES } from '../../modules/ac/roles'
import { SHADOW_TABLE } from '../../modules/ac/shadow'
import { counterBoundParams, participationKeyOf, whereCounterBounds } from '../derived/counter_bounds'
import { whereCounters } from '../exchange/counters'
import {
  atHeight,
  type Body,
  badRequest,
  defineRoute,
  enumParser,
  notFound,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  parseUint64OrZero,
  type RouteCtx,
  responseTimeNs,
  stringParser,
  whereModifiedAfter,
} from '../framework'
import { INT64_MAX, whereTimeBefore, whereTimeFrom } from '../framework/modified'
import { enrich, filterParams, trustParams, trustRequestOf, trustRequires, whereTrust } from '../trust'
import { addActionFields, readPointOf, stateReadsOf } from './actions'
import { renderAccreditations, versionOfRow } from './view'

export const LIST_STATES = [
  'PENDING',
  'FUTURE',
  'ACTIVE',
  'BARRED',
  'REVOKED',
  'SLASHED',
  'EXPIRED',
  'WITHDRAWN',
  'GENESIS_REMOVED',
] as const

// A deleted state selects deleted entries by itself. EXPIRED is also a live state (a pending renewal past its end), so
// it lists both kinds.
const DELETED_STATES: readonly string[] = ['REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED']

export const APPLICANT_ROLES = ['ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ISSUER', 'VERIFIER', 'HOLDER'] as const

export interface ListedPage {
  ctx: RouteCtx
  versions: Version[]
  bodies: Body[]
}

// What the objects of a list get besides the rendered Accreditation: the available actions and the eligibility
export type ListPart = (page: ListedPage) => Promise<void>

const actionsPart: ListPart = ({ ctx, versions, bodies }) =>
  addActionFields(
    ctx,
    versions.map((v, i) => ({ id: v.entryId, body: bodies[i] })),
    ctx.params.for_corporation_id
  )

// The key is present on every entry when the applicant pair is given, null where the entry is not a validator for it
const eligibilityPart: ListPart = async ({ ctx, versions, bodies }) => {
  const p = ctx.params
  if (p.applicant_vs_id === undefined) return
  const eligibility = await onboardingEligibilityAt(
    ctx.db,
    versions.map((v) => v.entryId),
    { vsId: Number(p.applicant_vs_id), role: p.applicant_role },
    await readPointOf(ctx),
    await stateReadsOf(ctx)
  )
  versions.forEach((v, i) => {
    bodies[i].onboarding_eligibility = eligibility.get(v.entryId) ?? null
  })
}

export const LIST_PARTS: ListPart[] = [actionsPart, eligibilityPart]

const versionsOf = (ctx: RouteCtx, table: string, alias: string): Knex.QueryBuilder =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

const stateFilters = (p: Record<string, unknown>): boolean =>
  p.accreditation_state !== undefined ||
  p.renewal_pending !== undefined ||
  p.barred !== undefined ||
  p.only_valid === true

// The filters that read no state: placement, windows, counters, time of the last change
function whereStored(ctx: RouteCtx, q: Knex.QueryBuilder): void {
  const p = ctx.params
  const includeDeleted =
    p.include_deleted === true ||
    (p.accreditation_state !== undefined && DELETED_STATES.includes(p.accreditation_state))
  if (!includeDeleted) q.where('a.deleted', false)
  if (p.corporation_id !== undefined)
    q.whereIn(
      'a.vs_id',
      versionsOf(ctx, 'verifiable_service_v', 's')
        .where('s.corporation_id', String(p.corporation_id))
        .select('s.entry_id')
    )
  if (p.vs_id !== undefined) q.where('a.vs_id', String(p.vs_id))
  if (p.vid !== undefined)
    q.whereIn('a.vs_id', versionsOf(ctx, 'verifiable_service_v', 's').where('s.vid', p.vid).select('s.entry_id'))
  if (p.schema_id !== undefined) q.where('a.schema_id', String(p.schema_id))
  if (p.ecosystem_id !== undefined)
    q.whereIn(
      'a.schema_id',
      versionsOf(ctx, 'credential_schema_v', 'c').where('c.ecosystem_id', String(p.ecosystem_id)).select('c.entry_id')
    )
  if (p.role !== undefined) q.where('a.role', p.role)
  if (p.onboarding_state !== undefined) q.where('a.onboarding_state', p.onboarding_state)
  if (p.validator_accreditation_id !== undefined)
    q.where('a.validator_accreditation_id', String(p.validator_accreditation_id))
  if (p.validator_corporation_id !== undefined)
    q.whereIn(
      'a.validator_accreditation_id',
      versionsOf(ctx, 'accreditation_v', 'p')
        .whereIn(
          'p.vs_id',
          versionsOf(ctx, 'verifiable_service_v', 's')
            .where('s.corporation_id', String(p.validator_corporation_id))
            .select('s.entry_id')
        )
        .select('p.entry_id')
    )
  if (p.when !== undefined) {
    q.whereNotNull('a.effective_from')
    whereTimeBefore(q, 'a.effective_from', p.when + 1n)
    if (p.when >= INT64_MAX) q.whereNull('a.effective_until')
    else if (p.when >= -INT64_MAX - 1n)
      q.where((b) => b.whereNull('a.effective_until').orWhere('a.effective_until', '>', String(p.when)))
  }
  if (p.min_effective_until !== undefined) whereTimeFrom(q, 'a.effective_until', p.min_effective_until)
  if (p.max_effective_until !== undefined) whereTimeBefore(q, 'a.effective_until', p.max_effective_until)
  if (p.modified_after !== undefined) whereModifiedAfter(q, 'a.modified', p.modified_after)
  whereCounters(q, 'ACCREDITATION', 'a.entry_id', ctx.height, p)
  whereCounterBounds(
    q,
    {
      kind: 'ACCREDITATION',
      idColumn: 'a.entry_id',
      participation: { kind: 'PARTICIPATION_KEY', idColumn: participationKeyOf('a') },
    },
    ctx.height,
    ctx.view.current,
    p
  )
}

// The state filters, in one statement. A past block reads the versioned rows; the head reads the shadow, and an entry the
// shadow has no row for reads the versioned rows, so list and Get agree.
async function whereState(ctx: RouteCtx, q: Knex.QueryBuilder): Promise<void> {
  const p = ctx.params
  const bindings = {
    height: String(ctx.height),
    floor: wholeSecondsNs(await responseTimeNs(ctx)).toString(),
    state: p.accreditation_state ?? null,
    renewal: p.renewal_pending ?? null,
    barred: p.barred ?? null,
  }
  const versions: string[] = []
  const shadow: string[] = []
  if (p.accreditation_state !== undefined) {
    versions.push(`${versionsStateSql} = :state`)
    shadow.push('sh.shadow_state = :state')
  }
  if (p.renewal_pending !== undefined) {
    versions.push(`${versionsRenewalSql} = CAST(:renewal AS boolean)`)
    shadow.push('sh.renewal_pending = CAST(:renewal AS boolean)')
  }
  if (p.barred !== undefined) {
    versions.push(`${versionsBarredSql} = CAST(:barred AS boolean)`)
    shadow.push('sh.shadow_barred = CAST(:barred AS boolean)')
  }
  if (p.only_valid === true) {
    versions.push(`${versionsStateSql} = 'ACTIVE'`)
    shadow.push('sh.shadow_active')
  }
  q.joinRaw(versionsJoinSql, bindings)
  if (!ctx.view.current) {
    q.whereRaw(versions.join(' AND '), bindings)
    return
  }
  q.leftJoin(`${SHADOW_TABLE} as sh`, 'sh.entry_id', 'a.entry_id')
  q.whereRaw(
    `((sh.entry_id IS NOT NULL AND ${shadow.join(' AND ')}) OR (sh.entry_id IS NULL AND ${versions.join(' AND ')}))`,
    bindings
  )
}

async function checkApplicant(ctx: RouteCtx): Promise<void> {
  const p = ctx.params
  if ((p.applicant_vs_id === undefined) !== (p.applicant_role === undefined))
    throw badRequest('applicant_vs_id and applicant_role are given together or not at all')
  if (p.applicant_vs_id === undefined) return
  // an identifier beyond what a counter reaches names nothing
  const owner =
    (p.applicant_vs_id as bigint) > BigInt(Number.MAX_SAFE_INTEGER)
      ? null
      : await applicantCorporationAt(ctx.db, Number(p.applicant_vs_id), await readPointOf(ctx))
  if (owner === null) throw notFound(`no verifiable service entry ${p.applicant_vs_id} at the response block`)
}

export default defineRoute({
  path: '/v5/accreditation/list',
  response: 'Accreditation',
  pagination: 'id',
  params: [
    param('corporation_id', parseUint64),
    param('vs_id', parseUint64),
    param('vid', stringParser(2048)),
    param('schema_id', parseUint64),
    param('ecosystem_id', parseUint64),
    param('role', enumParser(ACCREDITATION_ROLES)),
    param('accreditation_state', enumParser(LIST_STATES)),
    param('onboarding_state', enumParser(['PENDING', 'VALIDATED'] as const)),
    param('renewal_pending', parseBoolean),
    param('validator_accreditation_id', parseUint64),
    param('validator_corporation_id', parseUint64),
    param('only_valid', parseBoolean),
    param('barred', parseBoolean),
    param('when', parseTimestamp),
    param('min_effective_until', parseTimestamp),
    param('max_effective_until', parseTimestamp),
    param('modified_after', parseTimestamp),
    param('include_deleted', parseBoolean),
    param('for_corporation_id', parseUint64),
    param('applicant_vs_id', parseUint64),
    param('applicant_role', enumParser(APPLICANT_ROLES)),
    ...counterBoundParams({ participations: false }),
    ...['issued', 'verified', 'participations'].flatMap((n) => [
      param(`min_${n}`, parseUint64OrZero),
      param(`max_${n}`, parseUint64OrZero),
    ]),
    ...filterParams,
    ...trustParams,
  ],
  requires: trustRequires,
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    for (const name of ['min_participations', 'max_participations'])
      if (ctx.params[name] !== undefined) throw badRequest(`parameter ${name} does not apply to accreditations`)
    await checkApplicant(ctx)
    const page = ctx.page
    const build = (): Knex.QueryBuilder => {
      const q = versionsOf(ctx, 'accreditation_v', 'a')
      whereStored(ctx, q)
      if (page.empty) q.whereRaw('false')
      if (page.minId !== null) q.where('a.entry_id', '>=', page.minId.toString())
      if (page.maxId !== null) q.where('a.entry_id', '<', page.maxId.toString())
      return q
    }
    const q = build()
    if (stateFilters(ctx.params)) await whereState(ctx, q)
    await whereTrust(ctx, q, 'a.vs_id', { trusted: ctx.params.trusted, q: ctx.params.q })
    q.select('a.*')
      .orderBy('a.entry_id', page.descending ? 'desc' : 'asc')
      .limit(page.limit)
    const versions: Version[] = ((await q) as Record<string, unknown>[]).map(versionOfRow)
    const bodies = await renderAccreditations(
      ctx.db,
      versions,
      ctx.height,
      ctx.view.current,
      await responseTimeNs(ctx),
      await stateReadsOf(ctx)
    )
    for (const part of LIST_PARTS) await part({ ctx, versions, bodies })
    await enrich(
      ctx,
      bodies.map((body) => ({ body, vsId: String(body.vs_id) })),
      { names: true, trust }
    )
    return { accreditations: bodies }
  },
})
