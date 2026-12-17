import { encoders } from '../../core/encode'
import { compositeKey, type EntityDef, type FieldEncoder, type RouteHook, splitKey } from '../../core/types'
import { derived, stored } from '../_fields'
import { roleName } from '../ac/roles'
import { ecosystemOfId } from '../ec/entities'
import type { ParticipationRef } from './participation'

export const ECOSYSTEM_BAR_TYPE = 'ECOSYSTEM_BAR'

export const BAR_END_REASONS = ['CLEARED', 'GENESIS_REMOVED'] as const

export const BAR_CHANGES = ['added', 'removed'] as const
export type BarChange = (typeof BAR_CHANGES)[number]

// A barred participation of the list, in the order it was added
export interface BarEntry {
  vs_id: string
  schema_id: string
  role: string
}

// `<ecosystem_id>/<corporation_id>`, the entity key of the bar items
export const barKey = (ecosystemId: number | string, corporationId: number | string): string =>
  compositeKey(ecosystemId, corporationId)

export function parseBarKey(key: string): { ecosystemId: number; corporationId: number } {
  const parts = splitKey(key)
  const [ecosystemId, corporationId] = parts.map(Number)
  if (parts.length !== 2 || !Number.isSafeInteger(ecosystemId) || !Number.isSafeInteger(corporationId))
    throw new Error(`not a bar key: ${key}`)
  return { ecosystemId, corporationId }
}

export const entryOf = (ref: ParticipationRef): BarEntry => ({
  vs_id: String(ref.vsId),
  schema_id: String(ref.schemaId),
  role: ref.role,
})

const same = (a: BarEntry, b: BarEntry): boolean =>
  a.vs_id === b.vs_id && a.schema_id === b.schema_id && a.role === b.role

// The stored list of a bar row
export function entriesOf(list: unknown): BarEntry[] {
  if (!Array.isArray(list)) return []
  return list.map((e) => {
    const o = e as Record<string, unknown>
    const role = roleName(o.role)
    if (role === null) throw new Error(`bar entry with unknown role ${String(o.role)}`)
    return { vs_id: String(o.vs_id), schema_id: String(o.schema_id), role }
  })
}

// The list after a `bar_change`: `added` appends the participation, `removed` takes it out. The node emits a change
// only when the list changes, so a repeated add or a removal of an absent key is an inconsistency.
export function applyBarChange(list: BarEntry[], change: BarChange, entry: BarEntry): BarEntry[] {
  const at = list.findIndex((e) => same(e, entry))
  if (change === 'added') {
    if (at >= 0) throw new Error(`bar already lists ${entry.vs_id}/${entry.schema_id}/${entry.role}`)
    return [...list, entry]
  }
  if (at < 0) throw new Error(`bar does not list ${entry.vs_id}/${entry.schema_id}/${entry.role}`)
  return list.filter((_, i) => i !== at)
}

const participations: FieldEncoder = (v) => entriesOf(v) as unknown as ReturnType<FieldEncoder>

// The ecosystem's service entry and every entry of the barred corporation; the key names both, so a marker-only item
// (a bar cleared, or removed by a restart) routes as the others do
export const barRoute: RouteHook = async (ctx, entry) => {
  const { ecosystemId, corporationId } = parseBarKey(entry.key)
  const eco = await ecosystemOfId(ctx, ecosystemId, entry.validFrom)
  return {
    vsIds: eco.vsIds,
    corporationIds: [corporationId],
    corpAll: true,
    vidRefs: [],
    accounts: [],
    exchangeId: null,
    network: false,
  }
}

// TD-QRY-7/-8 object: one row per (ecosystem, corporation) while any participation of the corporation is barred in the
// ecosystem. The row ends CLEARED with the list as it was before the last removal; a bar made again is a new row.
// Genesis bars are seeded, and a restart ends those the export lacks (GENESIS_REMOVED).
export const ECOSYSTEM_BAR: EntityDef = {
  type: ECOSYSTEM_BAR_TYPE,
  table: 'ecosystem_bar',
  key: { kind: 'composite', parts: ['ecosystem_id', 'corporation_id'], reusable: true },
  deletable: true,
  seeded: true,
  fields: [
    stored('ecosystem_id', 'int8', encoders.int64, { source: 'event ecosystem_id; genesis ecosystem_id' }),
    stored('corporation_id', 'int8', encoders.int64, { source: 'event corporation_id; genesis corporation_id' }),
    stored('participations', 'jsonb', participations, { source: 'bar_change added appends, removed takes out' }),
    derived('id', 'entry id of the row'),
  ],
  route: barRoute,
}
