import { toBech32 } from '@cosmjs/encoding'
import { loadRoutes } from '../../src/api/framework/registry'
import { genesisSource } from '../../src/core/activity/item_writer'
import { writeEntity } from '../../src/core/activity/write_entity'
import { loadRegistry } from '../../src/core/registry'
import { ensureBlockPartitions } from '../../src/core/store/partitions'
import type { ChainEvent, EntityDef, Fields } from '../../src/core/types'
import { CORPORATION } from '../../src/modules/co/entities'
import { ECOSYSTEM } from '../../src/modules/ec/entities'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
} from '../../src/modules/gf/entities'
import { GF_PARAMS_ENTITY } from '../../src/modules/gf/params'
import { VERIFIABLE_SERVICE } from '../../src/modules/vs/entities'
import { type ApiFixture, openApiFixture } from '../db/api/harness'
import { blockCtx, chainEvent, handlerCtx, txBatch } from '../db/core/harness'

export const SEC = 1_000_000_000n
export const T0 = 1764597200n

// Whole seconds of block h and its block time, which has a fraction
export const sec = (h: number): bigint => (T0 + BigInt(h) * 10n) * SEC
export const blockTime = (h: number): bigint => sec(h) + 500_000_000n
export const iso = (ns: bigint): string => new Date(Number(ns / 1_000_000n)).toISOString().replace('.000Z', 'Z')
export const isoBlock = (h: number): string => iso(blockTime(h))

export const account = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))
const SIGNER = account(1)

// Blocks 1-30 of the first segment, 41-50 of the second (31-40 hold no block)
export const SEGMENTS = [
  { seq: 1, kind: 'FIRST', initial: 1, last: 30, chain: 'gf-1' },
  { seq: 2, kind: 'EXPORTED', initial: 41, last: null, chain: 'gf-2' },
]
export const HEIGHTS = [...Array.from({ length: 30 }, (_, i) => i + 1), ...Array.from({ length: 10 }, (_, i) => i + 41)]
export const LAST = 50

export interface GfWorld extends ApiFixture {
  put(def: EntityDef, id: number, height: number, fields: Fields): Promise<void>
  entry(def: EntityDef, key: string): Promise<number>
  // an item first and the version after it, as a handler writes
  write(
    def: EntityDef,
    id: number,
    key: string,
    fields: Fields,
    height: number,
    event?: ChainEvent | 'genesis'
  ): Promise<void>
}

// An API over the real routes with the state of every module empty: blocks, segments and the rows the tests write
export async function openGfWorld(): Promise<GfWorld> {
  const fx = await openApiFixture({ replay: false, registry: await loadRegistry(), routes: await loadRoutes() })
  const { db } = fx.t
  await db.transaction(async (trx) => {
    await ensureBlockPartitions(trx, 1, 1000)
    for (const h of HEIGHTS)
      await trx('blocks').insert({
        height: h,
        time_ns: blockTime(h).toString(),
        hash: `H${h}`,
        tx_count: 0,
        segment: h <= 30 ? 1 : 2,
      })
    for (const s of SEGMENTS)
      await trx('segments').insert({
        seq: s.seq,
        chain_id: s.chain,
        kind: s.kind,
        initial_height: s.initial,
        genesis_time_ns: sec(s.initial).toString(),
        last_height: s.last,
        vpr_id: 'vpr-gf',
      })
    await trx('indexer_state')
      .where('id', 1)
      .update({
        chain_applied_height: LAST,
        processed_height: LAST,
        processed_time_ns: blockTime(LAST).toString(),
        processed_at_ns: ((BigInt(Date.now()) * SEC) / 1000n).toString(),
        heartbeat_at_ns: ((BigInt(Date.now()) * SEC) / 1000n).toString(),
        history_complete: true,
        is_running: true,
        vpr_id: 'vpr-gf',
      })
  })
  const world: GfWorld = Object.assign(fx, {
    put: (def: EntityDef, id: number, height: number, fields: Fields) =>
      db.transaction((trx) => fx.t.store.write(trx, def, id, height, fields)).then(() => undefined),
    entry: (def: EntityDef, key: string) => db.transaction((trx) => fx.t.store.newEntry(trx, def, key)),
    write: (def: EntityDef, id: number, key: string, fields: Fields, height: number, event?: ChainEvent | 'genesis') =>
      db
        .transaction(async (trx) => {
          const timeNs = blockTime(height)
          const source =
            event === 'genesis'
              ? genesisSource(blockCtx(fx.t, trx, height, timeNs), height, timeNs)
              : handlerCtx(
                  fx.t,
                  trx,
                  height,
                  timeNs,
                  txBatch(null, { events: [event ?? chainEvent('x', {}, { module: 'gf' })], signer: SIGNER }),
                  event ?? chainEvent('x', {}, { module: 'gf' })
                )
          await writeEntity(source, def, id, key, fields)
          await fx.t.items.flush(trx)
        })
        .then(() => undefined),
  })
  return world
}

export {
  CORPORATION,
  chainEvent,
  ECOSYSTEM,
  ECOSYSTEM_ACCEPTANCE,
  GF_PARAMS_ENTITY,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
  VERIFIABLE_SERVICE,
}
