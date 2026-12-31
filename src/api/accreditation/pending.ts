import { ecosystemsWithTasks, tasksIn } from '../../modules/ac/derived/u4_pending'
import { ACCREDITATION } from '../../modules/ac/entities'
import {
  atHeight,
  type Body,
  defineRoute,
  notFound,
  param,
  parseUint64,
  type RouteCtx,
  responseTimeNs,
} from '../framework'
import { enrich, trustDataOnly, trustRequestOf } from '../trust'
import { addActionFields, stateReadsOf } from './actions'
import { renderAccreditations, store } from './view'

type Row = Record<string, unknown>

const versions = (ctx: RouteCtx, table: string, alias: string) =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

// The Accreditation objects of AC-QRY-1 for the entries, rendered as one batch
async function renderEntries(ctx: RouteCtx, ids: string[]): Promise<Map<string, Body>> {
  const found = await store.getMany(ctx.db, ACCREDITATION, ids.map(Number), ctx.height)
  const versions = ids.flatMap((id) => found.get(Number(id)) ?? [])
  const bodies = await renderAccreditations(
    ctx.db,
    versions,
    ctx.height,
    ctx.view.current,
    await responseTimeNs(ctx),
    await stateReadsOf(ctx)
  )
  await addActionFields(
    ctx,
    versions.map((v, i) => ({ id: v.entryId, body: bodies[i] })),
    ctx.params.for_corporation_id
  )
  return new Map(versions.map((v, i) => [String(v.entryId), bodies[i]]))
}

export default defineRoute({
  path: '/v5/accreditation/pending/flat',
  response: 'PendingFlatResponse',
  params: [
    param('corporation_id', parseUint64, { required: true }),
    param('for_corporation_id', parseUint64),
    ...trustDataOnly,
  ],
  pagination: 'id',
  page: { sort: false, order: 'asc' },
  handler: async (ctx) => {
    if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
    const trust = trustRequestOf(ctx.params)
    const corporation = String(ctx.params.corporation_id)
    const exists = await versions(ctx, 'corporation_v', 'c').where('c.entry_id', corporation).first('c.entry_id')
    if (!exists) throw notFound(`no corporation ${corporation}`)
    if (ctx.page.empty) return { ecosystems: [] }

    const at = { height: ctx.height, current: ctx.view.current, timeNs: await responseTimeNs(ctx) }
    const ecosystemIds = await ecosystemsWithTasks(ctx.db, corporation, at, {
      minId: ctx.page.minId,
      maxId: ctx.page.maxId,
      limit: ctx.page.limit,
    })
    const tasks = await tasksIn(ctx.db, corporation, at, ecosystemIds)
    if (tasks.length === 0) return { ecosystems: [] }

    const ecosystems = (await versions(ctx, 'ecosystem_v', 'e')
      .whereIn('e.entry_id', ecosystemIds)
      .select('e.entry_id', 'e.vs_id')) as Row[]
    const vsIds = ecosystems.map((e) => String(e.vs_id))
    const services = (await versions(ctx, 'verifiable_service_v', 's')
      .whereIn('s.entry_id', vsIds)
      .select('s.entry_id', 's.vid')) as Row[]
    const vidOf = new Map(services.map((s) => [String(s.entry_id), s.vid === null ? null : String(s.vid)]))
    const vsOf = new Map(ecosystems.map((e) => [String(e.entry_id), String(e.vs_id)]))
    const schemaIds = [...new Set(tasks.map((t) => t.schemaId))]
    const schemas = (await versions(ctx, 'credential_schema_v', 'c')
      .whereIn('c.entry_id', schemaIds)
      .select('c.entry_id', 'c.title', 'c.description')) as Row[]
    const schemaOf = new Map(schemas.map((s) => [String(s.entry_id), s]))
    const entries = await renderEntries(
      ctx,
      tasks.map((t) => t.entryId)
    )
    await enrich(
      ctx,
      [...entries.values()].map((body) => ({ body, vsId: String(body.vs_id) })),
      { names: true, trust }
    )

    const out: Body[] = []
    for (const ecosystemId of ecosystemIds) {
      const inEcosystem = tasks.filter((t) => t.ecosystemId === ecosystemId)
      const bySchema = new Map<string, string[]>()
      for (const t of inEcosystem) bySchema.set(t.schemaId, [...(bySchema.get(t.schemaId) ?? []), t.entryId])
      const vsId = vsOf.get(ecosystemId) ?? null
      out.push({
        id: ecosystemId,
        vs_id: vsId,
        vid: vsId === null ? null : (vidOf.get(vsId) ?? null),
        pending_tasks: inEcosystem.length,
        schemas: [...bySchema.entries()].map(([schemaId, entryIds]) => ({
          id: schemaId,
          title: schemaOf.get(schemaId)?.title ?? null,
          description: schemaOf.get(schemaId)?.description ?? null,
          pending_tasks: entryIds.length,
          pending_accreditations: entryIds.map((id) => entries.get(id)).filter((e): e is Body => e !== undefined),
        })),
      })
    }
    return { ecosystems: out }
  },
})
