import type { Knex } from 'knex'
import { Applier, type ApplierOptions } from '../../../../src/core/apply/applier'
import type { BlockSource } from '../../../../src/core/fetch/source'
import { buildRegistry, type Registry } from '../../../../src/core/registry'
import type { EntityDef, ModuleDef } from '../../../../src/core/types'
import { decode } from '../../../fixtures/core/apply/blocks'
import fxCore, { COMPOSITE, NUMERIC, SINGLE, TIMED } from '../../../fixtures/modules_m1a/fx_core'
import { openTestDb, type TestDb } from '../harness'

export const FX_DEFS = [NUMERIC, COMPOSITE, TIMED, SINGLE]

export const fxRegistry = (extra: ModuleDef[] = []): Registry => buildRegistry([fxCore, ...extra])

// The appliers of these tests lay their partitions out in steps of 1000
export async function openStepDb(defs: EntityDef[]): Promise<TestDb> {
  const t = await openTestDb({}, defs)
  await t.db('indexer_state').update({ partition_step: '1000' })
  return t
}

export const openApplierDb = (): Promise<TestDb> => openStepDb(FX_DEFS)

export function makeApplier(t: TestDb, source: BlockSource, over: Partial<ApplierOptions> = {}): Applier {
  return new Applier({
    db: t.db,
    registry: fxRegistry(),
    source,
    decode,
    partitionStep: 1000,
    follow: false,
    sleep: async () => undefined,
    ...over,
  })
}

const TABLES = [
  'segments',
  'blocks',
  'txs',
  'activity_items',
  'fx_numeric_v',
  'fx_composite_v',
  'fx_composite_keys',
  'fx_time_v',
  'fx_singleton_v',
  'fx_singleton_keys',
  'entity_metric_changes',
  'entity_metric_current',
  'group_proposal_messages',
  'event_skips',
]

// Every table the applier fills, in a stable order; wall-clock columns of indexer_state are left out
export async function snapshot(db: Knex): Promise<Record<string, unknown[]>> {
  const out: Record<string, unknown[]> = {}
  for (const table of TABLES) {
    const rows = (await db(table).select()) as Record<string, unknown>[]
    out[table] = rows
      .map((r) => JSON.stringify(r))
      .sort()
      .map((s) => JSON.parse(s) as unknown)
  }
  out.indexer_state = await db('indexer_state').select(
    'chain_applied_height',
    'processed_height',
    'processed_time_ns',
    'history_complete',
    'vpr_id'
  )
  return out
}

export async function state(db: Knex) {
  return (await db('indexer_state').where('id', 1).first()) as Record<string, unknown>
}

export async function items(db: Knex) {
  return (await db('activity_items').orderBy('id')) as Record<string, unknown>[]
}
