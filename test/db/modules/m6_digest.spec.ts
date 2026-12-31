import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { setPolicy } from '../../../src/core/store/policy_map'
import { type ChainEvent, type DecodedMsg, type DecodedTx, defineModule } from '../../../src/core/types'
import { anchorDigest } from '../../../src/modules/di/anchor'
import { digestUnit } from '../../../src/modules/di/digest'
import { DIGEST } from '../../../src/modules/di/entities'
import { diExpiry } from '../../../src/modules/di/expiry'
import {
  blk,
  emptyBlocks,
  exportDoc,
  genesisDoc,
  isoOf,
  MemorySource,
  SEC,
  T0,
  tx,
  vev,
} from '../../fixtures/core/apply/blocks'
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
const iso = (n: number) => isoOf(at(n))
const D = 'AAECAwQ='
const D2 = 'BQYHCAk='
const CORPORATION = 'verana1corporation'

// The issuance of the ac module, for the digest it carries: the exchange the trailing expiry belongs to
const acFx = defineModule({
  name: 'ac',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {
    async 'ac/credential_issuance'(ctx) {
      await anchorDigest(ctx, {
        digest: ctx.event.attrs.credential_digest,
        vsId: Number(ctx.event.attrs.issuer_vs_id),
        schemaId: Number(ctx.event.attrs.schema_id),
        createdNs: BigInt(ctx.event.attrs.now_ns),
        expiresNs: ctx.event.attrs.until_ns ? BigInt(ctx.event.attrs.until_ns) : null,
        source: 'CREDENTIAL_ISSUANCE',
        anchoringRecordId: null,
      })
    },
  },
})

const diModule = defineModule({
  name: 'di',
  entities: [DIGEST],
  seedAfter: [],
  skips: [],
  ticks: [diExpiry],
  handlers: digestUnit.handlers,
  seed: digestUnit.seed,
})

const registry = () => buildRegistry([fxCore, diModule, acFx])

const run = (
  blocks: ReturnType<typeof emptyBlocks>,
  appState: unknown = {},
  over: { initial?: number; time?: bigint } = {}
) => {
  const first = blocks[0].height
  return makeApplier(
    t,
    new MemorySource(genesisDoc('test-1', over.initial ?? first, over.time ?? G_TIME, appState), blocks),
    { registry: registry() }
  ).run()
}

const di = (type: string, attrs: Record<string, string>, over: Partial<ChainEvent> = {}) =>
  vev(type, attrs, 0, { module: 'di', ...over })
const endEv = (type: string, attrs: Record<string, string>) => di(type, attrs, { msgIndex: null, mode: 'EndBlock' })
const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

const store = (
  now: number,
  expires: number | null,
  extra: Record<string, string> = {},
  over: Partial<DecodedTx> = {}
) =>
  tx(
    [
      di('store_digest', {
        digest: D,
        vs_id: '7',
        now: iso(now),
        ...(expires === null ? {} : { expires: iso(expires) }),
        ...extra,
      }),
    ],
    over,
    [msg('/verana.di.v1.MsgStoreDigest', { corporation: CORPORATION, digest: D, vsId: '7' })]
  )

const revoke = (now: number, extra: Record<string, string> = {}) =>
  tx([di('revoke_digest', { digest: D, vs_id: '7', now: iso(now), ...extra })], {}, [
    msg('/verana.di.v1.MsgRevokeDigest', { corporation: CORPORATION, digest: D }),
  ])

const expire = (n: number, extra: Record<string, string> = {}) =>
  endEv('expire_digest', { digest: D, vs_id: '7', expires: iso(n), ...extra })

const _issuance = (now: number, until: number | null, exchange = 'ex-1') =>
  tx([
    vev(
      'credential_issuance',
      {
        credential_digest: D,
        issuer_vs_id: '7',
        schema_id: '3',
        exchange_id: exchange,
        now_ns: at(now).toString(),
        ...(until === null ? {} : { until_ns: at(until).toString() }),
      },
      0,
      { module: 'ac' }
    ),
  ])

const rows = async () => (await t.db('digest_v').orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const live = async (entry: number) =>
  (await t.db('digest_v').where({ entry_id: entry }).whereNull('valid_to').first()) as Record<string, unknown>
const diItems = async () => (await items(t.db)).filter((i) => i.entity_type === 'DIGEST')

describe('store_digest', () => {
  test('D1 D3 a store creates the row and one item with the visible fields, the hidden ones stored', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 50)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({
      digest: D,
      vs_id: '7',
      schema_id: null,
      created: at(1).toString(),
      expires: at(50).toString(),
      revoked: null,
      source: 'STORE_DIGEST',
      created_height: '2',
      anchoring_record_id: null,
      revoked_height: null,
      deleted: false,
    })
    const [item, ...rest] = await diItems()
    expect(rest).toEqual([])
    expect(item).toMatchObject({
      origin: 'TX',
      entity_key: D,
      event_type: 'store_digest',
      previous: {},
      changes: {
        digest: D,
        vs_id: '7',
        schema_id: null,
        created: iso(1).replace('.000000000', ''),
        expires: iso(50).replace('.000000000', ''),
        revoked: null,
      },
    })
    for (const hidden of ['source', 'created_height', 'revoked_height', 'revoked_tx_hash', 'anchoring_record_id'])
      expect(item.changes).not.toHaveProperty(hidden)
  })

  test('D3 a store with no expiry leaves expires null and arms nothing', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, null)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ expires: null, deleted: false })
    expect(await t.db.transaction((trx) => diExpiry.nextDue(trx))).toBeNull()
  })

  test('D3 a store that meets a live entry means the index and the node disagree: the applier stops', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 50)] })
    blocks[2] = blk(3, at(2), { txs: [store(2, 90)] })
    const result = await run(blocks)
    expect(result.error).not.toBeNull()
    expect(JSON.stringify(result.error)).toContain('a live entry holds the digest')
  })

  test('D3 D9 a due entry is replaced: the expire event of the batch comes first, then the new row', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5)] })
    blocks[6] = blk(7, at(7), {
      txs: [
        tx(
          [
            di('expire_digest', { digest: D, vs_id: '7', expires: iso(5) }),
            di('store_digest', { digest: D, vs_id: '7', now: iso(7), expires: iso(60) }),
          ],
          {},
          [msg('/verana.di.v1.MsgStoreDigest', { corporation: CORPORATION, digest: D })]
        ),
      ],
    })
    await run(blocks)
    expect(await live(1)).toMatchObject({
      deleted: true,
      deleted_height: '6',
      swept_height: '7',
      deleted_at: at(5).toString(),
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
    expect(await live(2)).toMatchObject({ deleted: false, created: at(7).toString(), created_height: '7' })
    const list = await diItems()
    expect(list.map((i) => [i.height, i.event_type, i.entity_key])).toEqual([
      ['2', 'store_digest', D],
      ['7', 'expire_digest', D],
      ['7', 'store_digest', D],
    ])
  })
})

describe('the creation fee of a digest', () => {
  const coin = (amount: string) => ({ denom: 'uvna', amount })
  const again = (extra: Record<string, string>) =>
    tx(
      [
        di('expire_digest', { digest: D, vs_id: '7', expires: iso(5) }),
        di('store_digest', { digest: D, vs_id: '7', now: iso(7), expires: iso(60), ...extra }),
      ],
      {},
      [msg('/verana.di.v1.MsgStoreDigest', { corporation: CORPORATION, digest: D })]
    )

  test.each(['250', '0'])('the store_digest that creates the row gives its fee, %s', async (fee) => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 50, { creation_fee: fee })] })
    await run(blocks)
    expect((await live(1)).creation_fee).toEqual(coin(fee))
    expect((await diItems())[0]).toMatchObject({ changes: { creation_fee: coin(fee) } })
  })

  test('a row that replaces an ended one takes the fee of its own store_digest', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5, { creation_fee: '250' })] })
    blocks[6] = blk(7, at(7), { txs: [again({ creation_fee: '9' })] })
    await run(blocks)
    expect((await live(1)).creation_fee).toEqual(coin('250'))
    expect((await live(2)).creation_fee).toEqual(coin('9'))
  })

  test('a row an issuance creates has none, also in place of a stored one', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5, { creation_fee: '250' })] })
    blocks[5] = blk(6, at(6), {
      txs: [tx([..._issuance(6, 60).events, di('expire_digest', { digest: D, vs_id: '7', expires: iso(5) })])],
    })
    await run(blocks)
    expect((await live(2)).source).toBe('CREDENTIAL_ISSUANCE')
    expect((await live(2)).creation_fee).toBeNull()
  })

  test('a first genesis gives no fee, a restart keeps the one the indexer holds', async () => {
    const entry = { digest: D2, vs_id: '7', schema_id: '0', created: iso(-100), revoked: null, expires: iso(500) }
    await run(emptyBlocks(1, 9, T0), { di: { digests: [entry] } })
    expect((await live(1)).creation_fee).toBeNull()
    await t
      .db('digest_v')
      .where({ entry_id: 1 })
      .update({ creation_fee: JSON.stringify(coin('7')) })
    const source = new MemorySource(
      exportDoc('test-2', 10, at(60), { di: { digests: [{ ...entry, revoked: iso(-5) }] } }),
      emptyBlocks(10, 2, at(61), 'test-2')
    )
    expect((await makeApplier(t, source, { registry: registry() }).run()).error).toBeNull()
    expect(await live(1)).toMatchObject({ revoked: at(-5).toString(), creation_fee: coin('7') })
  })
})

describe('revoke_digest', () => {
  const policy = async () => {
    await t.db.transaction((trx) =>
      setPolicy(trx, { policyAddress: CORPORATION, groupId: 1, corporationId: 5, height: 1 })
    )
  }

  test('D6 the revoke sets revoked, its height, its transaction and the corporation of the message', async () => {
    await policy()
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 90)] })
    blocks[3] = blk(4, at(3), { txs: [revoke(3)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({
      revoked: at(3).toString(),
      revoked_height: '4',
      revoked_tx_hash: '00'.repeat(32),
      revoked_by_corporation_id: '5',
      revoked_accreditation_id: null,
      deleted: false,
    })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last).toMatchObject({
      event_type: 'revoke_digest',
      corporation_id: '5',
      changes: { revoked: iso(3).replace('.000000000', '') },
      previous: { revoked: null },
    })
    expect(Object.keys(last.changes as object)).toEqual(['revoked'])
  })

  test('D6 a revoke through accreditation_id records it on the row and the item', async () => {
    await policy()
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 90)] })
    blocks[3] = blk(4, at(3), { txs: [revoke(3, { accreditation_id: '12' })] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ revoked_accreditation_id: '12' })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last.changes).toMatchObject({ revoked_accreditation_id: '12' })
    expect(last.previous).toMatchObject({ revoked_accreditation_id: null })
  })

  test('D6 a corporation the policy map does not know leaves revoked_by_corporation_id null', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 90)] })
    blocks[3] = blk(4, at(3), { txs: [revoke(3)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ revoked: at(3).toString(), revoked_by_corporation_id: null })
  })

  test('D6 a second revoke, a revoke of a due entry and a revoke of nothing stop the applier', async () => {
    const twice = emptyBlocks(1, 6, T0)
    twice[1] = blk(2, at(1), { txs: [store(1, 90)] })
    twice[3] = blk(4, at(3), { txs: [revoke(3)] })
    twice[4] = blk(5, at(4), { txs: [revoke(4)] })
    expect(JSON.stringify((await run(twice)).error)).toContain('the entry is revoked')
    await t.close()
    t = await openStepDb([...FX_DEFS, DIGEST])
    const nothing = emptyBlocks(1, 4, T0)
    nothing[1] = blk(2, at(1), { txs: [revoke(1)] })
    expect(JSON.stringify((await run(nothing)).error)).toContain('no live entry')
  })

  test('D6 a revoke of an entry the issuance created names its schema; another schema or vs stops the applier', async () => {
    const issue = tx([
      vev(
        'credential_issuance',
        { credential_digest: D, issuer_vs_id: '7', schema_id: '3', exchange_id: 'ex-1', now_ns: at(1).toString() },
        0,
        { module: 'ac' }
      ),
    ])
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [issue] })
    blocks[3] = blk(4, at(3), { txs: [revoke(3, { schema_id: '3' })] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ schema_id: '3', revoked: at(3).toString() })
    await t.close()
    t = await openStepDb([...FX_DEFS, DIGEST])
    const other = emptyBlocks(1, 6, T0)
    other[1] = blk(2, at(1), { txs: [issue] })
    other[3] = blk(4, at(3), { txs: [revoke(3, { schema_id: '4' })] })
    expect(JSON.stringify((await run(other)).error)).toContain('the entry is another one')
    await t.close()
    t = await openStepDb([...FX_DEFS, DIGEST])
    const none = emptyBlocks(1, 6, T0)
    none[1] = blk(2, at(1), { txs: [issue] })
    none[3] = blk(4, at(3), { txs: [revoke(3)] })
    expect(JSON.stringify((await run(none)).error)).toContain('the entry is another one')
  })

  test('D6 a revoke at or after the expiry, before the tick has ended the entry, stops the applier', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5)] })
    blocks[4] = blk(5, at(5), { txs: [revoke(5)] })
    expect(JSON.stringify((await run(blocks)).error)).toMatch(/the entry is due|no live entry/)
  })

  test('D8 D21 a revoked entry still ends at expires with EXPIRED and keeps revoked', async () => {
    const blocks = emptyBlocks(1, 12, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 6)] })
    blocks[3] = blk(4, at(3), { txs: [revoke(3)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({
      revoked: at(3).toString(),
      deleted: true,
      deleted_height: '7',
      end_reason: 'EXPIRED',
    })
  })
})

describe('expiry', () => {
  test('D8 D9 D11 the tick ends the row, the sweep adds only swept_height and the deletion item', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 4)] })
    blocks[7] = blk(8, at(8), { endBlock: [expire(4)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted_height: '5', swept_height: '8', deleted_at: at(4).toString() })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last).toMatchObject({
      origin: 'END_BLOCK',
      event_type: 'expire_digest',
      previous: { deleted: false, swept_height: null },
      changes: { deleted: true, swept_height: '8', end_reason: 'EXPIRED', deleted_tx_hash: null },
    })
  })

  test('D9 the sweep in the end block of the expiry itself: the end function runs first, the item names the unset marker', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 4)] })
    blocks[4] = blk(5, at(4), { endBlock: [expire(4)] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '5', swept_height: '5' })
    expect((await diItems()).at(-1)).toMatchObject({ previous: { deleted: false } })
  })

  test('D12 a skipped sweep keeps swept_height null for good and gives an item with the digest and error', async () => {
    const blocks = emptyBlocks(1, 12, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 4)] })
    blocks[6] = blk(7, at(7), { endBlock: [endEv('expire_digest_skipped', { digest: D, error: 'no way' })] })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '5', swept_height: null })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last).toMatchObject({
      event_type: 'expire_digest_skipped',
      changes: { deleted: true, end_reason: 'EXPIRED' },
      attributes: { digest: D, error: 'no way' },
    })
    expect((last.changes as Record<string, unknown>).swept_height ?? null).toBeNull()
  })

  test('D12 a skipped sweep of a digest nothing is due for stops the applier', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 90)] })
    blocks[2] = blk(3, at(2), { endBlock: [endEv('expire_digest_skipped', { digest: D, error: 'x' })] })
    expect(JSON.stringify((await run(blocks)).error)).toContain('no due entry')
  })

  test('D9 an expire event for no entry stops the applier', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 90)] })
    blocks[2] = blk(3, at(2), { endBlock: [expire(9)] })
    expect(JSON.stringify((await run(blocks)).error)).toContain('no such entry')
  })

  test('D10 an issuance meeting a due entry ends it, creates the next row, and the trailing expire joins the exchange', async () => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [store(1, 5)] })
    blocks[5] = blk(6, at(6), {
      txs: [
        tx([
          vev(
            'credential_issuance',
            {
              credential_digest: D,
              issuer_vs_id: '7',
              schema_id: '3',
              exchange_id: 'ex-1',
              now_ns: at(6).toString(),
              until_ns: at(60).toString(),
            },
            0,
            { module: 'ac' }
          ),
          di('expire_digest', { digest: D, vs_id: '7', expires: iso(5) }),
        ]),
      ],
    })
    await run(blocks)
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '6', swept_height: '6' })
    expect(await live(2)).toMatchObject({ source: 'CREDENTIAL_ISSUANCE', schema_id: '3', vs_id: '7' })
    const stored = await t
      .db('activity_items')
      .where('entity_type', 'DIGEST')
      .orderBy('id')
      .select('event_type', 'exchange_id')
    expect(stored).toEqual([
      { event_type: 'store_digest', exchange_id: null },
      { event_type: 'credential_issuance', exchange_id: 'ex-1' },
      { event_type: 'expire_digest', exchange_id: 'ex-1' },
    ])
  })
})

describe('genesis', () => {
  const exported = (digests: Record<string, unknown>[]) => ({ di: { digests } })
  const entry = (over: Record<string, unknown> = {}) => ({
    digest: D,
    vs_id: '7',
    schema_id: '0',
    created: iso(-100),
    revoked: null,
    expires: null,
    ...over,
  })

  test('D15 a seeded row: schema "0" is null, source GENESIS, created at the initial height, one GENESIS item', async () => {
    await run(emptyBlocks(1, 3, T0), exported([entry(), entry({ digest: D2, schema_id: '9', expires: iso(500) })]))
    const [a, b] = await rows()
    expect(a).toMatchObject({
      schema_id: null,
      source: 'GENESIS',
      created_height: '1',
      anchoring_record_id: null,
      revoked_tx_hash: null,
      deleted: false,
    })
    expect(b).toMatchObject({ schema_id: '9', expires: at(500).toString() })
    const list = await diItems()
    expect(list.map((i) => [i.origin, i.entity_key, i.height])).toEqual([
      ['GENESIS', D, '1'],
      ['GENESIS', D2, '1'],
    ])
    expect(list[0].changes).not.toHaveProperty('source')
  })

  test('D15 a seeded revoked row has revoked_height the initial height and no transaction', async () => {
    await run(emptyBlocks(5, 3, T0), exported([entry({ revoked: iso(-50), expires: iso(500) })]), { initial: 5 })
    expect(await live(1)).toMatchObject({
      revoked: at(-50).toString(),
      revoked_height: '5',
      revoked_tx_hash: null,
      revoked_by_corporation_id: null,
    })
  })

  test('D14 a row due at genesis is seeded ended at the initial height, deleted_at its expiry, swept_height null', async () => {
    await run(emptyBlocks(1, 3, T0), exported([entry({ expires: iso(-20) })]))
    expect(await live(1)).toMatchObject({
      deleted: true,
      deleted_height: '1',
      deleted_at: at(-20).toString(),
      end_reason: 'EXPIRED',
      swept_height: null,
      deleted_tx_hash: null,
    })
    expect((await diItems())[0].changes).toMatchObject({ deleted: true, end_reason: 'EXPIRED' })
  })

  test('D14 the node sweeps the row it exported as due in its first block: the event sets swept_height', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[0] = blk(1, T0, { endBlock: [expire(-20)] })
    await run(blocks, exported([entry({ schema_id: '0', expires: iso(-20) })]))
    expect(await live(1)).toMatchObject({ deleted: true, deleted_height: '1', swept_height: '1' })
  })

  test('D16 a restart keeps an equal live row without an item, ends one the export lacks with GENESIS_REMOVED', async () => {
    const first = exported([entry({ expires: iso(500) }), entry({ digest: D2, expires: iso(600) })])
    await run(emptyBlocks(1, 9, T0), first)
    const before = (await diItems()).length
    const again = exported([entry({ expires: iso(500) })])
    const source = new MemorySource(exportDoc('test-2', 10, at(60), again), emptyBlocks(10, 2, at(61), 'test-2'))
    const result = await makeApplier(t, source, { registry: registry() }).run()
    expect(result.error).toBeNull()
    const added = (await diItems()).slice(before)
    expect(added.map((i) => [i.origin, i.entity_key, i.height])).toEqual([['GENESIS', D2, '10']])
    expect(added[0].changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED' })
    expect(await live(2)).toMatchObject({
      deleted: true,
      end_reason: 'GENESIS_REMOVED',
      deleted_height: '10',
      deleted_at: at(60).toString(),
      deleted_tx_hash: null,
      swept_height: null,
    })
    expect(await live(1)).toMatchObject({ deleted: false })
  })

  test('D16 a restart that changes a live row rewrites it with a GENESIS item', async () => {
    await run(emptyBlocks(1, 9, T0), exported([entry({ expires: iso(500) })]))
    const again = exported([entry({ expires: iso(500), revoked: iso(-5) })])
    const source = new MemorySource(exportDoc('test-2', 10, at(60), again), emptyBlocks(10, 2, at(61), 'test-2'))
    await makeApplier(t, source, { registry: registry() }).run()
    expect(await live(1)).toMatchObject({ revoked: at(-5).toString(), revoked_height: '10' })
    const last = (await diItems()).at(-1) as Record<string, unknown>
    expect(last).toMatchObject({ origin: 'GENESIS', previous: {} })
    expect(last.changes).toMatchObject({ revoked: iso(-5).replace('.000000000', '') })
  })

  test('D16 M5a1 A9 an ended row is not live for the compare: the export row is a new row, the ended one stays', async () => {
    const first = exported([entry({ expires: iso(20) })])
    await run(emptyBlocks(1, 39, T0), first)
    expect(await live(1)).toMatchObject({ deleted: true, end_reason: 'EXPIRED' })
    const source = new MemorySource(
      exportDoc('test-2', 40, at(50), exported([entry({ expires: iso(20) })])),
      emptyBlocks(40, 2, at(51), 'test-2')
    )
    await makeApplier(t, source, { registry: registry() }).run()
    expect((await rows()).filter((r) => r.valid_to === null).map((r) => [r.entry_id, r.deleted])).toEqual([
      ['1', true],
      ['2', true],
    ])
    expect(await live(2)).toMatchObject({ source: 'GENESIS', deleted_height: '40', end_reason: 'EXPIRED' })
  })

  test('D16 a digest the tick ended but the node still stores gets a GENESIS row; the later expire_digest lands on it, not on the old row', async () => {
    await run(emptyBlocks(1, 39, T0), exported([entry({ expires: iso(20) })]))
    const blocks = emptyBlocks(40, 2, at(51), 'test-2')
    blocks[0] = blk(40, at(51), { endBlock: [expire(20)] }, 'test-2')
    const source = new MemorySource(exportDoc('test-2', 40, at(50), exported([entry({ expires: iso(20) })])), blocks)
    const result = await makeApplier(t, source, { registry: registry() }).run()
    expect(result.error).toBeNull()
    expect(await live(1)).toMatchObject({ source: 'GENESIS', deleted: true, end_reason: 'EXPIRED', swept_height: null })
    expect(await live(2)).toMatchObject({ source: 'GENESIS', created_height: '40', deleted: true, swept_height: '40' })
  })
})
