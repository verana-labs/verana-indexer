import { applyIdPage, type Body, notFound, type RouteCtx, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'
import { versions } from './view'

export const HISTORY_TYPES = ['ECOSYSTEM', 'GOVERNANCE_FRAMEWORK_VERSION', 'GOVERNANCE_FRAMEWORK_DOCUMENT'] as const

// Keys of the versions of the ecosystem and of the documents of those versions; a row never changes its ecosystem
async function frameworkKeys(ctx: RouteCtx, id: string): Promise<{ versions: string[]; documents: string[] }> {
  const own = (await ctx
    .db('governance_framework_version_v')
    .where('ecosystem_id', id)
    .distinct('entry_id')
    .orderBy('entry_id')) as { entry_id: string }[]
  const versionIds = own.map((r) => String(r.entry_id))
  const docs =
    versionIds.length === 0
      ? []
      : ((await ctx
          .db('governance_framework_document_v')
          .whereIn('gfv_id', versionIds)
          .distinct('entry_id')
          .orderBy('entry_id')) as { entry_id: string }[])
  return { versions: versionIds, documents: docs.map((r) => String(r.entry_id)) }
}

// The items of the ecosystem (its key), and of its versions and documents (their own keys)
export async function ecosystemHistory(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const id = String(ctx.params.id)
  const exists = await versions(ctx, 'ecosystem_v', 'v').where('v.entry_id', id).first('v.entry_id')
  if (!exists) throw notFound(`no ecosystem ${id}`)

  const types = (ctx.params.entity_types as string[] | undefined) ?? [...HISTORY_TYPES]
  const keys = await frameworkKeys(ctx, id)
  const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view).where((b) => {
    b.whereRaw('false')
    if (types.includes('ECOSYSTEM')) b.orWhere((c) => c.where({ entity_type: 'ECOSYSTEM', entity_key: id }))
    if (types.includes('GOVERNANCE_FRAMEWORK_VERSION'))
      b.orWhere((c) => c.where('entity_type', 'GOVERNANCE_FRAMEWORK_VERSION').whereIn('entity_key', keys.versions))
    if (types.includes('GOVERNANCE_FRAMEWORK_DOCUMENT'))
      b.orWhere((c) => c.where('entity_type', 'GOVERNANCE_FRAMEWORK_DOCUMENT').whereIn('entity_key', keys.documents))
  })
  const rows = (await applyIdPage(q.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
  return { entity_type: 'ECOSYSTEM', entity_key: id, activity: rows.map(renderActivityItem) }
}
