import { randomBytes } from 'node:crypto'
import path from 'node:path'
import knexFactory, { type Knex } from 'knex'
import { listMigrationFiles } from '../../../src/common/utils/migrations'
import { ActivityItemWriter, type ItemWriterOptions } from '../../../src/core/activity/item_writer'
import { EntityMetricWriter } from '../../../src/core/metrics/metric_writer'
import { createEntityTables } from '../../../src/core/store/entity_table'
import { VersionStore } from '../../../src/core/store/store'
import type {
  Batch,
  BlockCtx,
  ChainEvent,
  DecodedBlock,
  DecodedMsg,
  EntityDef,
  HandlerCtx,
  Trx,
} from '../../../src/core/types'
import { getConfigForEnv } from '../../../src/knexfile'
import { ALL_FIXTURE_ENTITIES } from '../../fixtures/entities'

const migrationsDir = path.join(process.cwd(), 'src', 'migrations')

export interface TestDb {
  db: Knex
  schema: string
  store: VersionStore
  items: ActivityItemWriter
  metrics: EntityMetricWriter
  close(): Promise<void>
}

// A fresh schema with the core tables and the fixture entities, on its own connection pool
export async function openTestDb(
  options: ItemWriterOptions = {},
  defs: EntityDef[] = ALL_FIXTURE_ENTITIES
): Promise<TestDb> {
  const base = getConfigForEnv('test')
  const admin = knexFactory({ ...base, pool: { min: 0, max: 1 } })
  const schema = `u1_${randomBytes(6).toString('hex')}`
  await admin.raw('CREATE SCHEMA ??', [schema])
  const db = knexFactory({ ...base, searchPath: [schema], pool: { min: 0, max: 4 } })
  for (const file of listMigrationFiles(migrationsDir, '.ts').filter(
    (f) => f.startsWith('m1a_core_') || f.startsWith('m1b_core_')
  )) {
    await (await import(path.join(migrationsDir, file))).up(db)
  }
  for (const def of defs) await createEntityTables(db, def)
  return {
    db,
    schema,
    store: new VersionStore(),
    items: new ActivityItemWriter(options),
    metrics: new EntityMetricWriter(),
    async close() {
      await db.destroy()
      await admin.raw('DROP SCHEMA ?? CASCADE', [schema])
      await admin.destroy()
    },
  }
}

export const noLog = { debug() {}, info() {}, warn() {}, error() {} }

export function blockOf(height: number, timeNs: bigint): DecodedBlock {
  return {
    chainId: 'test-1',
    height,
    timeNs,
    hash: 'AA',
    txs: [],
    preBlock: [],
    beginBlock: [],
    endBlock: [],
  }
}

export function blockCtx(t: TestDb, trx: Trx, height: number, timeNs: bigint): BlockCtx {
  return {
    trx,
    block: blockOf(height, timeNs),
    proposals: { proposal: () => null },
    store: t.store,
    items: t.items,
    metrics: t.metrics,
    log: noLog,
    scheduleAt: () => undefined,
  }
}

export function txBatch(msg: DecodedMsg | null, over: Partial<Batch> = {}): Batch {
  return {
    origin: 'TX',
    txIndex: 0,
    txHash: 'D3A1',
    msgIndex: 0,
    msg,
    proposalId: null,
    signer: null,
    failed: false,
    ante: false,
    events: [],
    ...over,
  }
}

export function chainEvent(type: string, attrs: Record<string, string>, over: Partial<ChainEvent> = {}): ChainEvent {
  return { type, attrs, msgIndex: 0, mode: null, module: 'vs', seq: 0, ...over }
}

export function handlerCtx(
  t: TestDb,
  trx: Trx,
  height: number,
  timeNs: bigint,
  batch: Batch,
  event: ChainEvent
): HandlerCtx {
  return { ...blockCtx(t, trx, height, timeNs), batch, event }
}

// Every row of the given tables, in a stable order, for comparing two runs
export async function dump(db: Knex, tables: string[]): Promise<Record<string, unknown[]>> {
  const out: Record<string, unknown[]> = {}
  for (const table of tables) out[table] = await db(table).select().orderByRaw('1, 2')
  return out
}
