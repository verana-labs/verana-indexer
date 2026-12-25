import type { Db, SeedCtx, SeedRecord } from '../../core/types'
import { CORPORATION_TYPE } from '../co/entities'
import { CREDENTIAL_SCHEMA_TYPE } from '../cs/entities'
import { ECOSYSTEM_TYPE } from '../ec/entities'
import { VERIFIABLE_SERVICE_TYPE } from '../vs/entities'
import { FIAT_FLAG } from './block_end'
import {
  addCorporationCounted,
  addEcosystemCreated,
  addSchemaCreated,
  addVerifiableServiceRegistered,
  moveEcosystem,
  moveSchema,
} from './m7_metrics'

interface Held {
  archived: boolean
  ecosystemId: number
}

// The entries of a table the index held after block `before`, by entry id
async function heldEntries(db: Db, table: string, before: number, columns: string[]): Promise<Map<number, Held>> {
  const out = new Map<number, Held>()
  if (before < 1) return out
  const rows = (await db(`${table}_v`)
    .where('valid_from', '<=', String(before))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(before)))
    .select('entry_id', ...columns)) as Record<string, unknown>[]
  for (const r of rows)
    out.set(Number(r.entry_id), {
      archived: r.archived === true,
      ecosystemId: r.ecosystem_id === undefined ? 0 : Number(r.ecosystem_id),
    })
  return out
}

const ids = (records: SeedRecord[]): number[] => records.map((r) => Number(r.key))

// The count metrics a genesis seeds: what the export holds that the index did not hold, at the initial height. A first
// genesis counts every record; a restart counts the new ones and the entities whose archived flag moved. Entities of these
// types are never deleted, so an export that lacks one removes nothing. The price of the network `tu` is asked for too, as
// the peg of the segment may differ from the one held.
export async function seedStatsMetrics(_appState: unknown, ctx: SeedCtx): Promise<void> {
  const before = ctx.genesis.initialHeight - 1
  ctx.metrics.flag(FIAT_FLAG)

  const corporations = await heldEntries(ctx.trx, 'corporation', before, [])
  for (const id of ids(ctx.seeded(CORPORATION_TYPE))) if (!corporations.has(id)) addCorporationCounted(ctx)

  const services = await heldEntries(ctx.trx, 'verifiable_service', before, [])
  for (const id of ids(ctx.seeded(VERIFIABLE_SERVICE_TYPE))) if (!services.has(id)) addVerifiableServiceRegistered(ctx)

  const ecosystems = await heldEntries(ctx.trx, 'ecosystem', before, ['archived'])
  for (const r of ctx.seeded(ECOSYSTEM_TYPE)) {
    const id = Number(r.key)
    const held = ecosystems.get(id)
    const archived = r.fields.archived === true
    if (held === undefined) addEcosystemCreated(ctx, id, archived)
    else if (held.archived !== archived) moveEcosystem(ctx, id, archived)
  }

  const schemas = await heldEntries(ctx.trx, 'credential_schema', before, ['archived', 'ecosystem_id'])
  for (const r of ctx.seeded(CREDENTIAL_SCHEMA_TYPE)) {
    const id = Number(r.key)
    const held = schemas.get(id)
    const archived = r.fields.archived === true
    const ecosystemId = Number(r.fields.ecosystem_id)
    if (held === undefined) addSchemaCreated(ctx, id, ecosystemId, archived)
    else if (held.archived !== archived) moveSchema(ctx, id, ecosystemId, archived)
  }
}
