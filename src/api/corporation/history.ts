import { applyIdPage, atHeight, type Body, notFound, type RouteCtx, upToHeight } from '../framework'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../indexer/activity'

export const HISTORY_TYPES = [
  'CORPORATION',
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'GROUP',
] as const

// Keys of the framework versions of the corporation and of their documents; an ecosystem's versions link its owner too
async function frameworkKeys(ctx: RouteCtx, id: string): Promise<{ versions: string[]; documents: string[] }> {
  const own = (await ctx.db('governance_framework_version_v').where('corporation_id', id).distinct('entry_id')) as {
    entry_id: string
  }[]
  const versions = own.map((r) => String(r.entry_id))
  const docs =
    versions.length === 0
      ? []
      : ((await ctx.db('governance_framework_document_v').whereIn('gfv_id', versions).distinct('entry_id')) as {
          entry_id: string
        }[])
  return { versions, documents: docs.map((r) => String(r.entry_id)) }
}

// The items of the corporation (its key), of its versions and documents, acceptances and group (linked to it)
export async function corporationHistory(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const id = String(ctx.params.id)
  const exists = await atHeight(ctx.db('corporation_v as v'), ctx.view, { alias: 'v', current: true })
    .where('v.entry_id', id)
    .first('v.entry_id')
  if (!exists) throw notFound(`no corporation ${id}`)

  const types = (ctx.params.entity_types as string[] | undefined) ?? [...HISTORY_TYPES]
  const keys = await frameworkKeys(ctx, id)
  const framework = types.filter((t) => t === 'GOVERNANCE_FRAMEWORK_VERSION' || t === 'GOVERNANCE_FRAMEWORK_DOCUMENT')
  const linked = types.filter((t) => t !== 'CORPORATION' && !framework.includes(t))
  const q = upToHeight(ctx.db('activity_items'), 'height', ctx.view).where((b) => {
    b.whereRaw('false')
    if (types.includes('CORPORATION')) b.orWhere((c) => c.where({ entity_type: 'CORPORATION', entity_key: id }))
    if (types.includes('GOVERNANCE_FRAMEWORK_VERSION'))
      b.orWhere((c) => c.where('entity_type', 'GOVERNANCE_FRAMEWORK_VERSION').whereIn('entity_key', keys.versions))
    if (types.includes('GOVERNANCE_FRAMEWORK_DOCUMENT'))
      b.orWhere((c) => c.where('entity_type', 'GOVERNANCE_FRAMEWORK_DOCUMENT').whereIn('entity_key', keys.documents))
    if (linked.length > 0)
      b.orWhere((c) => c.whereIn('entity_type', linked).whereRaw('corporation_ids @> ?::int8[]', [`{${id}}`]))
  })
  const rows = (await applyIdPage(q.select(...ACTIVITY_COLUMNS), ctx.page, 'id')) as ActivityRow[]
  return { entity_type: 'CORPORATION', entity_key: id, activity: rows.map(renderActivityItem) }
}
