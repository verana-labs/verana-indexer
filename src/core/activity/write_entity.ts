import { type ActivityItem, type EntityDef, type Fields, type ItemContext, type WriteResult } from '../types'
import { toSource } from './item_writer'

export const hasModified = (def: EntityDef): boolean =>
  def.fields.some((f) => f.name === 'modified' && f.kind === 'item')

// The item first (it reads `previous` from the current version), then the version. An entity with an item-kind
// `modified` gets the time of the item in both.
export async function writeEntity(
  context: ItemContext,
  def: EntityDef,
  entryId: number,
  key: string,
  fields: Fields
): Promise<{ item: ActivityItem; written: WriteResult }> {
  const src = toSource(context)
  const all = hasModified(def) ? { ...fields, modified: src.timeNs } : fields
  const item = await src.ctx.items.emit(context, def, entryId, key, all)
  const written = await src.ctx.store.write(src.ctx.trx, def, entryId, src.height, all)
  return { item, written }
}
