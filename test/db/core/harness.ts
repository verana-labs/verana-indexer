import { randomBytes } from 'node:crypto'
import path from 'node:path'
import knexFactory, { type Knex } from 'knex'
import { listMigrationFiles } from '../../../src/common/utils/migrations'
import { ActivityItemWriter, type ItemWriterOptions } from '../../../src/core/activity/item_writer'
import { EntityMetricWriter } from '../../../src/core/metrics/metric_writer'
import { createEntityTables, tableNames } from '../../../src/core/store/entity_table'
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

// A fresh schema without tables, on its own connection pool
export async function openEmptyDb(): Promise<{ db: Knex; schema: string; close(): Promise<void> }> {
  const base = getConfigForEnv('test')
  const admin = knexFactory({ ...base, pool: { min: 0, max: 1 } })
  const schema = `u1_${randomBytes(6).toString('hex')}`
  await admin.raw('CREATE SCHEMA ??', [schema])
  const db = knexFactory({ ...base, searchPath: [schema], pool: { min: 0, max: 4 } })
  return {
    db,
    schema,
    async close() {
      await db.destroy()
      await admin.raw('DROP SCHEMA ?? CASCADE', [schema])
      await admin.destroy()
    },
  }
}

export async function applyMigrations(db: Knex): Promise<void> {
  for (const file of listMigrationFiles(migrationsDir, '.ts')) {
    await (await import(path.join(migrationsDir, file))).up(db)
  }
}

// A fresh schema with every migration applied and the entities of `defs`
export async function openTestDb(
  options: ItemWriterOptions = {},
  defs: EntityDef[] = ALL_FIXTURE_ENTITIES
): Promise<TestDb> {
  const { db, schema, close } = await openEmptyDb()
  await applyMigrations(db)
  // the module migrations have created the tables of their entities
  for (const def of defs) if (!(await db.schema.hasTable(tableNames(def).versions))) await createEntityTables(db, def)
  return {
    db,
    schema,
    store: new VersionStore(),
    items: new ActivityItemWriter(options),
    metrics: new EntityMetricWriter(),
    close,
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
