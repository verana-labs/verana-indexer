import type { Knex } from 'knex'
import knex from '../../../src/common/utils/db_connection'
import { createEntityTables, dropEntityTables as dropTables } from '../../../src/core/store/entity_table'
import {
  type Batch,
  type BlockCtx,
  type ChainEvent,
  type DecodedBlock,
  type EntityDef,
  emptyRouting,
  type FieldDef,
  type HandlerCtx,
  type ItemWriter,
  type Json,
  type Logger,
  type MetricWriter,
  type Store,
  type Trx,
} from '../../../src/core/types'
import { NO_PROPOSALS } from './_fixtures'
import { under } from './_stubs'

export const db: Knex = knex

// test files run in parallel workers on one database: each worker has its own tables
const W = process.env.JEST_WORKER_ID ?? '1'

const asText = (v: unknown): Json => (v === null || v === undefined ? null : String(v))
const text = (name: string): FieldDef => ({ name, kind: 'stored', sql: 'text', nullable: true, encode: asText })
const seconds = (v: unknown): Json =>
  v === null || v === undefined ? null : under.encodeTimeNs(BigInt(v as bigint), 'seconds')

const base = { fields: [text('label'), text('amount')], route: () => emptyRouting() }

// composite key, reusable, deletable (a grant-like entity)
export const COMP: EntityDef = {
  ...base,
  type: 'SPEC_COMPOSITE',
  table: `t7spec_comp_w${W}`,
  key: { kind: 'composite', parts: ['a', 'b'], reusable: true },
  deletable: true,
}

// a second composite entity, to check the counters are per type
export const OTHER: EntityDef = { ...COMP, type: 'SPEC_OTHER', table: `t7spec_other_w${W}` }

// on-chain numeric id, deletable
export const CHAIN: EntityDef = {
  ...base,
  type: 'SPEC_CHAIN',
  table: `t7spec_chain_w${W}`,
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: true,
}

// never deleted, with a whole-second time field
export const KEEP: EntityDef = {
  type: 'SPEC_KEEP',
  table: `t7spec_keep_w${W}`,
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  fields: [text('label'), { name: 'expiration', kind: 'stored', sql: 'int8', nullable: true, encode: seconds }],
  deletable: false,
  route: () => emptyRouting(),
}

export const ALL_DEFS = [COMP, OTHER, CHAIN, KEEP]

// the DDL helpers of the store
export async function resetEntityTables(): Promise<void> {
  for (const def of ALL_DEFS) {
    await dropTables(db, def)
    await createEntityTables(db, def)
  }
}

export async function dropEntityTables(): Promise<void> {
  for (const def of ALL_DEFS) await dropTables(db, def)
}

export const noLog: Logger = {
  debug: () => undefined,
  info: () => undefined,
  warn: () => undefined,
  error: () => undefined,
}

export const noMetrics: MetricWriter = {
  add: () => undefined,
  touch: () => undefined,
  flag: () => undefined,
  flush: async () => undefined,
  read: async () => 0n,
  reset: () => undefined,
}

export function handlerCtx(o: {
  trx: Trx
  store: Store
  items: ItemWriter
  block: DecodedBlock
  batch: Batch
  event: ChainEvent
}): HandlerCtx {
  const blockCtx: BlockCtx = {
    trx: o.trx,
    block: o.block,
    proposals: NO_PROPOSALS,
    store: o.store,
    items: o.items,
    metrics: noMetrics,
    log: noLog,
    scheduleAt: () => undefined,
  }
  return { ...blockCtx, batch: o.batch, event: o.event }
}

export function batchOf(o: Partial<Batch> & Pick<Batch, 'origin'>): Batch {
  return {
    txIndex: null,
    txHash: null,
    msgIndex: null,
    msg: null,
    proposalId: null,
    signer: null,
    failed: false,
    ante: false,
    events: [],
    ...o,
  }
}
