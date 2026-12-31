import type { Knex } from 'knex'
import { chunked } from '../../core/pg_array'
import type { Version } from '../../core/types'
import { roleOrderSql } from '../../modules/ac/roles'
import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { seenAt, vidRowsOfVid, viewOfRow } from '../../modules/vs/vid_history'
import { addActionFields } from '../accreditation/actions'
import { versionOfRow as accreditationOf, renderAccreditations } from '../accreditation/view'
import { renderCorporations } from '../corporation/read'
import { renderSchemas, versionOfRow as schemaOf } from '../credential-schema/view'
import { renderEcosystems, versions as versionsOf } from '../ecosystem/view'
import {
  atHeight,
  type Body,
  badRequest,
  defineRoute,
  notFound,
  param,
  parseBoolean,
  parseUint64,
  type RouteCtx,
  responseTimeNs,
  stringParser,
} from '../framework'
import { enrich } from '../trust'
import { depositsAt, renderDeposits } from '../trust-deposit/view'
import { vidMatches } from '../verifiable-service/get'
import { renderServices, store } from '../verifiable-service/view'

type Row = Record<string, unknown>

// Renders a long list a slice at a time, so no statement binds more ids than the database accepts
async function inSlices<T>(items: T[], render: (part: T[]) => Promise<Body[]>): Promise<Body[]> {
  const out: Body[] = []
  for (const part of chunked(items, 2000)) out.push(...(await render(part)))
  return out
}

const ascending = (ids: Iterable<string | number>): string[] =>
  [...new Set([...ids].map(String))].sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0))

// The identifier lookup at the response block: one match per history row that matches, by entry
async function lookup(ctx: RouteCtx, vid: string): Promise<Body[]> {
  const at = await responseTimeNs(ctx)
  const views = (await vidRowsOfVid(ctx.db, vid, ctx.height)).map((r) => viewOfRow(r, ctx.height, at))
  const current = await vidMatches(
    ctx,
    views.filter((v) => v.current).map((v) => seenAt(v.row, ctx.height)),
    'CURRENT'
  )
  const former = await vidMatches(
    ctx,
    views.filter((v) => v.windowOpen).map((v) => v.row),
    'FORMER'
  )
  const rank = (m: Body): number => (m.match === 'CURRENT' ? 0 : 1)
  return [...current, ...former].sort(
    (a, b) =>
      Number(a.vs_id) - Number(b.vs_id) || Number(a.acquired_height) - Number(b.acquired_height) || rank(a) - rank(b)
  )
}

// Accreditations of the entries and of the entries their validator is placed at, one hop; the validator link is read
// whether or not the validator is deleted
function accreditationQuery(ctx: RouteCtx, vsIds: string[], includeDeleted: boolean): Knex.QueryBuilder {
  const validators = atHeight(ctx.db('accreditation_v as p'), ctx.view, { alias: 'p', current: true })
    .whereIn('p.vs_id', vsIds)
    .select('p.entry_id')
  const q = atHeight(ctx.db('accreditation_v as a'), ctx.view, { alias: 'a', current: true }).where((b) =>
    b.whereIn('a.vs_id', vsIds).orWhereIn('a.validator_accreditation_id', validators)
  )
  if (!includeDeleted) q.where('a.deleted', false)
  return q.orderBy('a.entry_id').select('a.*')
}

export default defineRoute({
  path: '/v5/indexer/snapshot',
  response: 'IndexerSnapshot',
  params: [
    param('vs_id', parseUint64),
    param('vid', stringParser(2048)),
    param('include_deleted', parseBoolean, { default: false }),
  ],
  handler: async (ctx) => {
    const p = ctx.params
    if ((p.vs_id === undefined) === (p.vid === undefined)) throw badRequest('give exactly one of vs_id and vid')
    const includeDeleted = p.include_deleted === true
    let matches: Body[] = []
    let vsIds: string[]
    if (p.vs_id !== undefined) {
      // beyond what a counter reaches
      if (p.vs_id > BigInt(Number.MAX_SAFE_INTEGER)) throw notFound(`no verifiable service ${p.vs_id}`)
      const entry = await store.get(ctx.db, VERIFIABLE_SERVICE, Number(p.vs_id), ctx.height)
      if (!entry) throw notFound(`no verifiable service ${p.vs_id}`)
      vsIds = [String(p.vs_id)]
    } else {
      matches = await lookup(ctx, p.vid)
      if (matches.length === 0) throw notFound('the identifier matches no verifiable service at this block')
      vsIds = ascending(matches.map((m) => m.vs_id as string))
    }
    const entries = await store.getMany(ctx.db, VERIFIABLE_SERVICE, vsIds.map(Number), ctx.height)
    const services: Version[] = vsIds.map((id) => entries.get(Number(id)) as Version)
    const verifiableServices = await inSlices(services, (part) => renderServices(ctx, part))

    // the Get methods' defaults for the framework versions
    const sub: RouteCtx = { ...ctx, params: { gf_data: 'ACTIVE_ONLY' } }
    const owners = ascending(services.map((v) => v.fields.corporation_id as string | number))
    const corporationRows = (await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
      .whereIn('v.entry_id', owners)
      .orderBy('v.entry_id')
      .select('v.*')) as Row[]
    const corporations = await renderCorporations(sub, corporationRows)

    const ecosystemRows = (await versionsOf(ctx, 'ecosystem_v', 'v')
      .whereIn('v.vs_id', vsIds)
      .orderBy('v.entry_id')
      .select('v.*')) as Row[]
    const ecosystems = await renderEcosystems(sub, ecosystemRows)

    const schemaRows = (await versionsOf(ctx, 'credential_schema_v', 's')
      .whereIn(
        's.ecosystem_id',
        ecosystemRows.map((r) => String(r.entry_id))
      )
      .orderBy('s.entry_id')
      .select('s.*')) as Row[]
    const credentialSchemas = await inSlices(schemaRows.map(schemaOf), (part) =>
      renderSchemas(ctx.db, part, ctx.height, ctx.view.current)
    )

    const accreditationVersions = ((await accreditationQuery(ctx, vsIds, includeDeleted)) as Row[]).map(accreditationOf)
    const at = await responseTimeNs(ctx)
    const accreditations = await inSlices(accreditationVersions, async (part) => {
      const bodies = await renderAccreditations(ctx.db, part, ctx.height, ctx.view.current, at)
      await addActionFields(
        ctx,
        part.map((v, i) => ({ id: v.entryId, body: bodies[i] }))
      )
      return bodies
    })

    const named = (bodies: Body[], vsOf: (b: Body) => unknown) =>
      enrich(
        ctx,
        bodies.map((body) => ({ body, vsId: vsOf(body) === null ? null : String(vsOf(body)) })),
        { names: true, trust: null }
      )
    await named(verifiableServices, (b) => b.id)
    await named(corporations, (b) => b.vs_id)
    await named(ecosystems, (b) => b.vs_id)
    await named(accreditations, (b) => b.vs_id)

    const depositQuery = depositsAt(ctx).whereIn('v.vs_id', vsIds)
    if (!includeDeleted) depositQuery.where('v.deleted', false)
    const depositRows = (await depositQuery
      .orderBy('v.vs_id')
      .orderBy('v.schema_id')
      .orderByRaw(roleOrderSql('v.role'))
      .orderBy('v.entry_id')
      .select('v.*')) as Row[]
    const participations = await inSlices(depositRows, (part) => renderDeposits(ctx, part, { full: false }))

    return {
      vid: p.vid ?? null,
      matches,
      vs_ids: vsIds,
      verifiable_services: verifiableServices,
      corporations,
      ecosystems,
      credential_schemas: credentialSchemas,
      accreditations,
      participations,
      count: {
        verifiable_services: verifiableServices.length,
        corporations: corporations.length,
        ecosystems: ecosystems.length,
        credential_schemas: credentialSchemas.length,
        accreditations: accreditations.length,
        participations: participations.length,
      },
    }
  },
})
