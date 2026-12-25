import { pgArray } from '../../core/pg_array'
import type { Db } from '../../core/types'
import { vsRowsOf } from '../../modules/ec/vs_history'
import type { ListingWorld } from '../eval/vtjscs'

type Row = Record<string, unknown>

// What the listing condition of `vtjscs` reads at the end of block `height`, for the given schemas: the ecosystem of each
// schema, and every identifier the ecosystem's entry or a former entry of it was known by
export async function listingWorldAt(db: Db, height: number, schemaIds: readonly string[]): Promise<ListingWorld> {
  const h = String(height)
  const schemas =
    schemaIds.length === 0
      ? []
      : ((await db('credential_schema_v')
          .whereRaw('entry_id = ANY(?::int8[])', [pgArray([...schemaIds])])
          .where('valid_from', '<=', h)
          .where((q) => q.whereNull('valid_to').orWhere('valid_to', '>', h))
          .select('entry_id', 'ecosystem_id')) as Row[])
  const ecosystemOfSchema = new Map(schemas.map((r) => [String(r.entry_id), String(r.ecosystem_id)]))
  const ecosystemIds = [...new Set(ecosystemOfSchema.values())]
  const entryIds = new Map<string, Set<string>>()
  if (ecosystemIds.length > 0)
    for (const m of await vsRowsOf(db, ecosystemIds, height)) {
      const set = entryIds.get(String(m.ecosystemId)) ?? new Set<string>()
      set.add(String(m.vsId))
      entryIds.set(String(m.ecosystemId), set)
    }
  const allEntries = [...new Set([...entryIds.values()].flatMap((s) => [...s]))]
  const vidsOf = new Map<string, Set<string>>()
  if (allEntries.length > 0) {
    const vids = (await db('vid_history')
      .whereRaw('vs_id = ANY(?::int8[])', [pgArray(allEntries)])
      .where('acquired_height', '<=', h)
      .select('vs_id', 'vid')) as Row[]
    for (const r of vids) {
      const set = vidsOf.get(String(r.vs_id)) ?? new Set<string>()
      set.add(String(r.vid))
      vidsOf.set(String(r.vs_id), set)
    }
  }
  return {
    ecosystemOf: (schemaId) => ecosystemOfSchema.get(schemaId) ?? null,
    identifiersOf: (ecosystemId) =>
      new Set([...(entryIds.get(ecosystemId) ?? [])].flatMap((id) => [...(vidsOf.get(id) ?? [])])),
  }
}
