import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule, type HandlerCtx } from '../../../src/core/types'
import { anchorDigest } from '../../../src/modules/di/anchor'
import { endDigest, endedAtGenesis, locateDue, locateExpired, sweepDigest } from '../../../src/modules/di/end'
import { DIGEST } from '../../../src/modules/di/entities'
import { diExpiry } from '../../../src/modules/di/expiry'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { FX_DEFS, items, makeApplier, openStepDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([...FX_DEFS, DIGEST])
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const D = 'AAECAwQ='

const attrNs = (ctx: HandlerCtx, name: string): bigint | null => {
  const raw = ctx.event.attrs[name]
  return raw ? BigInt(raw) : null
}

// Stands in for the di handlers of the later units, on the real entity and shared functions
const diFx = defineModule({
  name: 'di',
  entities: [DIGEST],
  seedAfter: [],
  skips: [],
  ticks: [diExpiry],
  seed: () => [],
  handlers: {
    async 'di/store_digest'(ctx) {
      await anchorDigest(ctx, {
        digest: ctx.event.attrs.digest ?? D,
        vsId: Number(ctx.event.attrs.vs_id ?? 7),
        schemaId: ctx.event.attrs.schema_id ? Number(ctx.event.attrs.schema_id) : null,
        createdNs: attrNs(ctx, 'now') as bigint,
        expiresNs: attrNs(ctx, 'expires'),
        source: ctx.event.attrs.source === 'CREDENTIAL_ISSUANCE' ? 'CREDENTIAL_ISSUANCE' : 'STORE_DIGEST',
        anchoringRecordId: null,
      })
    },
    async 'di/expire_digest'(ctx) {
      const row = await locateExpired(
        ctx,
        {
          digest: ctx.event.attrs.digest ?? D,
          vsId: Number(ctx.event.attrs.vs_id ?? 7),
          schemaId: ctx.event.attrs.schema_id ? Number(ctx.event.attrs.schema_id) : null,
          expiresNs: attrNs(ctx, 'expires') as bigint,
        },
        ctx.block.height
      )
      if (row) await sweepDigest(ctx, row, { skipped: false })
    },
    async 'di/expire_digest_skipped'(ctx) {
      const row = await locateDue(ctx, ctx.event.attrs.digest ?? D, ctx.block)
      if (row) await sweepDigest(ctx, row, { skipped: true })
    },
  },
})

const run = (blocks: ReturnType<typeof emptyBlocks>) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), {
    registry: buildRegistry([fxCore, diFx]),
  }).run()

const di = (type: string, attrs: Record<string, string>, over = {}) => vev(type, attrs, 0, { module: 'di', ...over })
const endEv = (type: string, attrs: Record<string, string>) => di(type, attrs, { msgIndex: null, mode: 'EndBlock' })

const store = (now: number, expires: number | null, extra: Record<string, string> = {}) =>
  tx([
    di('store_digest', {
      now: at(now).toString(),
      ...(expires === null ? {} : { expires: at(expires).toString() }),
      ...extra,
    }),
  ])

const rows = async () => (await t.db('digest_v').orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const live = async (entry: number) =>
  (await t.db('digest_v').where({ entry_id: entry }).whereNull('valid_to').first()) as Record<string, unknown>
const diItems = async () => (await items(t.db)).filter((i) => i.entity_type === 'DIGEST')

describe('the digest expiry source', () => {
  test('a row is ended at the first block at or after expires, with no item, no hash and no sweep', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 4)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({
      deleted: true,
      deleted_height: '5',
      deleted_at: at(4).toString(),
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
      swept_height: null,
    })
    expect((await diItems()).map((i) => i.height)).toEqual(['2'])
  })

  test('the first block at or after, when blocks skip the exact time', async () => {
    const blocks = [blk(1, T0), blk(2, at(1), { txs: [store(1, 2)] }), blk(3, at(3))]
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '3', deleted_at: at(2).toString() })
  })

  test('a row with no expiry is never armed and the tick has nothing due', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, null)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: false })
    expect(await t.db.transaction((trx) => diExpiry.nextDue(trx))).toBeNull()
  })

  test('a backlog is ended in (expires, id) order with no cap, and the sweeps come later', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), {
      txs: [store(1, 3, { digest: 'AQ==' }), store(1, 3, { digest: 'Ag==' }), store(1, 2, { digest: 'Aw==' })],
    })
    blocks[4] = blk(5, at(5))
    blocks[5] = blk(6, at(6), {
      endBlock: [endEv('expire_digest', { digest: 'Aw==', expires: at(2).toString() })],
    })
    const order: number[] = []
    const probe = {
      ...diExpiry,
      async run(ctx: Parameters<typeof diExpiry.run>[0], h: number, ns: bigint, after: bigint) {
        const storeProxy = Object.create(ctx.store)
        storeProxy.write = (...args: Parameters<typeof ctx.store.write>) => {
          order.push(args[2])
          return ctx.store.write(...args)
        }
        await diExpiry.run({ ...ctx, store: storeProxy }, h, ns, after)
      },
    }
    const reg = buildRegistry([fxCore, { ...diFx, ticks: [probe] }])
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), { registry: reg }).run()
    expect(order).toEqual([3, 1, 2])
    const ended = await t.db('digest_v').whereNull('valid_to').orderBy('entry_id')
    expect(ended.map((r) => [r.entry_id, r.deleted_height, r.swept_height])).toEqual([
      ['1', '4', null],
      ['2', '4', null],
      ['3', '3', '6'],
    ])
  })
})

describe('the end function', () => {
  test('it ends a due row once and reports the other cases', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5)] })
    await run(blocks)
    const call = (id: number, h: number, ns: bigint) =>
      t.db.transaction((trx) => endDigest({ trx, store: t.store }, id, { height: h, timeNs: ns }))
    expect(await call(99, 4, at(9))).toBe('absent')
    expect(await call(1, 4, at(4))).toBe('not_due')
    expect(await call(1, 6, at(6))).toBe('ended')
    expect(await call(1, 7, at(7))).toBe('already_ended')
    expect(await live(1)).toMatchObject({
      deleted: true,
      deleted_height: '6',
      deleted_at: at(5).toString(),
      end_reason: 'EXPIRED',
    })
  })

  test('a genesis row that is due ends at the initial height and one that is not stays', () => {
    const due = { expires: at(-1), deleted: false }
    expect(endedAtGenesis(due, T0, 1)).toMatchObject({
      deleted: true,
      deleted_height: 1,
      deleted_at: at(-1),
      end_reason: 'EXPIRED',
      swept_height: null,
    })
    expect(endedAtGenesis({ expires: at(9), deleted: false }, T0, 1)).toBeNull()
    expect(endedAtGenesis({ expires: null, deleted: false }, T0, 1)).toBeNull()
  })
})

describe('the sweep events', () => {
  test('expire_digest in the end block of the expiry finds the row ended by the end function and sweeps it', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 4)] })
    blocks[4] = blk(5, at(4), { endBlock: [endEv('expire_digest', { expires: at(4).toString() })] })
    await run(blocks)
    expect(await t.db('digest_v').where({ entry_id: 1 }).count('* as n')).toEqual([{ n: '2' }])
    expect(await live(1)).toMatchObject({
      deleted: true,
      deleted_height: '5',
      deleted_at: at(4).toString(),
      end_reason: 'EXPIRED',
      swept_height: '5',
    })
    const list = await diItems()
    expect(list.map((i) => i.height)).toEqual(['2', '5'])
    expect(list[1]).toMatchObject({ previous: { deleted: false } })
  })

  test('a sweep later than the end moves only swept_height, and the item names the unset marker', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 3)] })
    blocks[7] = blk(8, at(8), { endBlock: [endEv('expire_digest', { expires: at(3).toString() })] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted_height: '4', swept_height: '8', deleted_at: at(3).toString() })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last.height).toBe('8')
    expect(last.previous).toMatchObject({ deleted: false })
    expect(last.changes).toMatchObject({ deleted: true, end_reason: 'EXPIRED' })
  })

  test('a skipped sweep ends the row if the tick has not and leaves swept_height null for good', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 3)] })
    blocks[5] = blk(6, at(6), { endBlock: [endEv('expire_digest_skipped', {})] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '4', swept_height: null })
    expect((await diItems()).map((i) => i.height)).toEqual(['2', '6'])
  })

  test('a sweep that names no row does nothing', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 30)] })
    blocks[2] = blk(3, at(2), { endBlock: [endEv('expire_digest', { expires: at(9).toString() })] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: false, swept_height: null })
  })
})

describe('anchoring', () => {
  test('a live row blocks a second anchoring and changes nothing', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 50)] })
    blocks[2] = blk(3, at(2), { txs: [store(2, 90)] })
    await run(blocks)
    expect((await rows()).length).toBe(1)
    expect(await live(1)).toMatchObject({ expires: at(50).toString(), created: at(1).toString() })
    expect((await diItems()).length).toBe(1)
  })

  test('a revoked row that has not expired still blocks re-anchoring', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 50)] })
    await run(blocks)
    await t
      .db('digest_v')
      .where({ entry_id: 1 })
      .update({ revoked: at(2).toString() })
    const result = await t.db.transaction(async (trx) => {
      const ctx = {
        trx,
        store: t.store,
        items: t.items,
        block: { height: 4, timeNs: at(3) },
        scheduleAt: () => undefined,
      } as never
      return anchorDigest(ctx, {
        digest: D,
        vsId: 7,
        schemaId: null,
        createdNs: at(3),
        expiresNs: at(90),
        source: 'STORE_DIGEST',
        anchoringRecordId: null,
      })
    })
    expect(result).toMatchObject({ created: false, entryId: 1 })
    expect(result.fields.revoked).toBe(at(2))
    expect((await rows()).length).toBe(1)
  })

  test('a due row is ended first by the issuance, which creates the next row; the trailing expire names the old one', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5)] })
    // the issuance runs at the block of the expiry, before the tick; the end block expire follows it
    blocks[4] = blk(5, at(5), {
      txs: [store(5, 20, { source: 'CREDENTIAL_ISSUANCE' })],
      endBlock: [endEv('expire_digest', { expires: at(5).toString() })],
    })
    await run(blocks)
    const all = await rows()
    expect(all.filter((r) => r.valid_to === null).map((r) => [r.entry_id, r.deleted, r.swept_height])).toEqual([
      ['1', true, '5'],
      ['2', false, null],
    ])
    expect(await live(1)).toMatchObject({ deleted_height: '5', deleted_at: at(5).toString(), end_reason: 'EXPIRED' })
    expect(await live(2)).toMatchObject({ source: 'CREDENTIAL_ISSUANCE', expires: at(20).toString() })
  })

  test('a store after the expire of the same block finds the row already ended and creates the next', async () => {
    const blocks = [
      blk(1, T0),
      blk(2, at(1), { txs: [store(1, 5)] }),
      blk(3, at(7), { endBlock: [endEv('expire_digest', { expires: at(5).toString() })] }),
      blk(4, at(8), { txs: [store(8, 40)] }),
    ]
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, swept_height: '3' })
    expect(await live(2)).toMatchObject({ deleted: false, expires: at(40).toString(), created: at(8).toString() })
    const keys = (await t.db('digest_keys').select()) as Record<string, unknown>[]
    expect(keys.length).toBe(2)
  })

  test('the new row of a reused digest arms its own end', async () => {
    const blocks = emptyBlocks(1, 14, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 3)] })
    blocks[4] = blk(5, at(5), { txs: [store(5, 9)] })
    await run(blocks)
    expect(await live(2)).toMatchObject({ deleted: true, deleted_at: at(9).toString(), end_reason: 'EXPIRED' })
  })
})
