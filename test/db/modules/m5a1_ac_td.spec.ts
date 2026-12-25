import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { writeEntity } from '../../../src/core/activity/write_entity'
import { buildRegistry } from '../../../src/core/registry'
import { persistedFields } from '../../../src/core/store/entity_table'
import { defineModule, type EntityDef, type Fields, type HandlerCtx } from '../../../src/core/types'
import { endAccreditation, endMarker } from '../../../src/modules/ac/end'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { acExpiry, armAccreditationExpiry } from '../../../src/modules/ac/expiry'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { applyDepositChange, ensureLiveDeposit, liveDeposit } from '../../../src/modules/td/deposit'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { items, makeApplier, openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const REF = { vsId: 7, schemaId: 3, role: 'ISSUER' }

const accreditationFields = (id: number, until: bigint | null, state = 'VALIDATED'): Fields => ({
  id,
  schema_id: REF.schemaId,
  role: REF.role,
  vs_id: REF.vsId,
  created: T0,
  effective_from: T0,
  effective_until: until,
  validation_fees: '0',
  issuance_fees: '0',
  verification_fees: '0',
  validator_accreditation_id: null,
  onboarding_state: state,
  onboarding_exp: null,
  onboarding_last_state_change: T0,
  onboarding_fees: '0',
  onboarding_deposit: '0',
  onboarding_funding_account: '',
  onboarding_summary_digest: '',
  issuance_fee_discount: '0',
  verification_fee_discount: '0',
  vua_reward_rate: null,
})

const ids = (ctx: HandlerCtx): number[] =>
  (ctx.event.attrs.accreditation_ids ?? '').split(',').filter(Boolean).map(Number)

// Stands in for the ac handlers of the later units, on the real entities and shared functions
const acFx = defineModule({
  name: 'ac',
  entities: [ACCREDITATION, PARTICIPATION_TRUST_DEPOSIT],
  seedAfter: [],
  skips: [],
  ticks: [acExpiry],
  seed: () => [],
  handlers: {
    async 'ac/start_onboarding'(ctx) {
      const id = Number(ctx.event.attrs.accreditation_id)
      const until = ctx.event.attrs.until ? BigInt(ctx.event.attrs.until) : null
      const state = ctx.event.attrs.state ?? 'VALIDATED'
      const fields = accreditationFields(id, until, state)
      const entry = await ctx.store.newEntry(ctx.trx, ACCREDITATION, String(id))
      await writeEntity(ctx, ACCREDITATION, entry, String(id), fields)
      armAccreditationExpiry(ctx, fields)
      const slot = await ensureLiveDeposit(ctx, REF)
      const held = (slot.fields.accreditation_ids as bigint[]).map(Number)
      await applyDepositChange(ctx, slot, { accreditation_ids: [...held, id].map(BigInt) })
    },
    async 'ac/set_until'(ctx) {
      const id = Number(ctx.event.attrs.accreditation_id)
      const until = BigInt(ctx.event.attrs.until)
      await writeEntity(ctx, ACCREDITATION, id, String(id), { effective_until: until })
      armAccreditationExpiry(ctx, { ...accreditationFields(id, until) })
    },
    async 'ac/revoke_accreditation'(ctx) {
      for (const id of ids(ctx)) {
        const marker = endMarker('REVOKED', {
          height: ctx.block.height,
          deletedAtNs: ctx.block.timeNs,
          txHash: ctx.batch.txHash,
        })
        await writeEntity(ctx, ACCREDITATION, id, String(id), marker)
        const slot = await ensureLiveDeposit(ctx, REF)
        const rest = (slot.fields.accreditation_ids as bigint[]).filter((x) => Number(x) !== id)
        await applyDepositChange(ctx, slot, { accreditation_ids: rest })
      }
    },
    async 'ac/expire_accreditation'(ctx) {
      const id = Number(ctx.event.attrs.accreditation_id)
      await endAccreditation(ctx, id, ctx.block)
      const slot = await ensureLiveDeposit(ctx, REF)
      const rest = (slot.fields.accreditation_ids as bigint[]).filter((x) => Number(x) !== id)
      await applyDepositChange(ctx, slot, { accreditation_ids: rest })
    },
  },
})

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, int4: 0, bool: false, text: '', 'int8[]': [], 'text[]': [] }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

// The service entry and the schema the deposit's metrics are placed by
const scaffoldFx = defineModule({
  name: 'vs',
  entities: [VERIFIABLE_SERVICE, CREDENTIAL_SCHEMA],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {},
  seed: () => [
    {
      entityType: 'VERIFIABLE_SERVICE',
      key: String(REF.vsId),
      fields: blankRow(VERIFIABLE_SERVICE, { id: REF.vsId, corporation_id: 70 }),
    },
    {
      entityType: 'CREDENTIAL_SCHEMA',
      key: String(REF.schemaId),
      fields: blankRow(CREDENTIAL_SCHEMA, { id: REF.schemaId, ecosystem_id: 2, root_accreditation_ids: [] }),
    },
  ],
})

const registry = () => buildRegistry([fxCore, scaffoldFx, acFx])
const run = (blocks: ReturnType<typeof emptyBlocks>) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), { registry: registry() }).run()

const ac = (type: string, attrs: Record<string, string>, over = {}) => vev(type, attrs, 0, { module: 'ac', ...over })

const start = (id: number, until: bigint | null, state = 'VALIDATED') =>
  tx([ac('start_onboarding', { accreditation_id: String(id), ...(until ? { until: until.toString() } : {}), state })])

const version = async (id: number) =>
  (await t.db('accreditation_v').where({ entry_id: id }).whereNull('valid_to').first()) as Record<string, unknown>

describe('the accreditation expiry source', () => {
  test('a VALIDATED entry is ended at the first block at or after its end, with no item and no hash', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(4))] })
    await run(blocks)
    expect(await version(1)).toMatchObject({
      deleted: true,
      deleted_height: '5',
      deleted_at: at(4).toString(),
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
      swept_height: null,
    })
    const list = (await items(t.db)).filter((i) => i.entity_type === 'ACCREDITATION')
    expect(list.map((i) => i.height)).toEqual(['2'])
  })

  test('the first block at or after the end, when blocks skip the exact time', async () => {
    const blocks = [blk(1, T0), blk(2, at(1), { txs: [start(1, at(2) + 500_000_000n)] }), blk(3, at(2)), blk(4, at(4))]
    await run(blocks)
    expect(await version(1)).toMatchObject({
      deleted: true,
      deleted_height: '4',
      deleted_at: (at(2) + 500_000_000n).toString(),
    })
  })

  test('a renewal, an entry with no end and an ended one are never armed', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(3), 'PENDING'), start(2, null)] })
    await run(blocks)
    expect(await version(1)).toMatchObject({ deleted: false })
    expect(await version(2)).toMatchObject({ deleted: false })
    expect(await t.db.transaction((trx) => acExpiry.nextDue(trx))).toBeNull()
  })

  test('an entry moved to a later end is not ended at the old one, and one moved earlier is', async () => {
    const blocks = emptyBlocks(1, 12, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(3)), start(2, at(10))] })
    blocks[2] = blk(3, at(2), {
      txs: [
        tx([ac('set_until', { accreditation_id: '1', until: at(8).toString() })]),
        tx([ac('set_until', { accreditation_id: '2', until: at(5).toString() })]),
      ],
    })
    await run(blocks)
    expect(await version(1)).toMatchObject({ deleted: true, deleted_height: '9' })
    expect(await version(2)).toMatchObject({ deleted: true, deleted_height: '6' })
  })

  test('a backlog ends in (effective_until, id) order, all at the block that finds them', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [start(3, at(3)), start(1, at(3)), start(2, at(2))] })
    blocks[3] = blk(4, at(4))
    const order: number[] = []
    const probe = {
      ...acExpiry,
      async run(ctx: Parameters<typeof acExpiry.run>[0], h: number, ns: bigint, after: bigint) {
        const store = Object.create(ctx.store)
        store.write = (...args: Parameters<typeof ctx.store.write>) => {
          order.push(args[2])
          return ctx.store.write(...args)
        }
        await acExpiry.run({ ...ctx, store }, h, ns, after)
      },
    }
    const reg = buildRegistry([fxCore, scaffoldFx, { ...acFx, ticks: [probe] }])
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), { registry: reg }).run()
    expect(order).toEqual([2, 1, 3])
    const rows = await t.db('accreditation_v').whereNull('valid_to').orderBy('entry_id')
    expect(rows.map((r) => [r.entry_id, r.deleted_height])).toEqual([
      ['1', '4'],
      ['2', '3'],
      ['3', '4'],
    ])
  })
})

describe('the end function', () => {
  test('it ends a due entry once and reports the other cases', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(5))] })
    await run(blocks)
    const block = (h: number, ns: bigint) => ({ height: h, timeNs: ns })
    const call = (id: number, h: number, ns: bigint) =>
      t.db.transaction((trx) => endAccreditation({ trx, store: t.store, metrics: t.metrics }, id, block(h, ns)))
    expect(await call(99, 4, at(9))).toBe('absent')
    expect(await call(1, 4, at(4))).toBe('not_due')
    expect(await call(1, 6, at(6))).toBe('ended')
    expect(await call(1, 7, at(7))).toBe('already_ended')
    expect(await version(1)).toMatchObject({
      deleted: true,
      deleted_height: '6',
      deleted_at: at(5).toString(),
      end_reason: 'EXPIRED',
    })
  })

  test('A4 the expire event of the block finds the entry already ended by the end function and the tick adds nothing', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(4))] })
    blocks[4] = blk(5, at(4), {
      endBlock: [ac('expire_accreditation', { accreditation_id: '1' }, { msgIndex: null, mode: 'EndBlock' })],
    })
    await run(blocks)
    expect(await t.db('accreditation_v').where({ entry_id: 1 }).count('* as n')).toEqual([{ n: '2' }])
    expect(await version(1)).toMatchObject({
      deleted: true,
      deleted_height: '5',
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
  })

  test('an entry revoked before its end keeps the revoke and is not ended again', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(6))] })
    blocks[2] = blk(3, at(2), { txs: [tx([ac('revoke_accreditation', { accreditation_ids: '1' })])] })
    await run(blocks)
    expect(await version(1)).toMatchObject({ deleted: true, deleted_height: '3', end_reason: 'REVOKED' })
  })
})

const deposit = async () =>
  (await t.db('participation_trust_deposit_v').orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const depositItems = async () => (await items(t.db)).filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT')

describe('ensure live deposit and the emptiness test', () => {
  test('asking twice before the first change gives the same new row, and none exists until the change is applied', async () => {
    const [a, b] = await t.db.transaction(async (trx) => {
      const ctx = { trx, store: t.store, block: { height: 5, timeNs: at(1) } } as never
      return [await ensureLiveDeposit(ctx, REF), await ensureLiveDeposit(ctx, REF)]
    })
    expect(a).toMatchObject({ created: true, key: '7/3/ISSUER' })
    expect(b.entryId).toBe(a.entryId)
    expect(await deposit()).toEqual([])
    const ctx = { trx: t.db, store: t.store, block: { height: 5, timeNs: at(1) } } as never
    expect(await liveDeposit(ctx, REF)).toBeNull()
  })

  test('the creating change writes the whole state with previous empty, a later change only what changed', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(50))] })
    blocks[2] = blk(3, at(2), { txs: [start(2, at(50))] })
    await run(blocks)
    const [first, second] = await depositItems()
    expect(first).toMatchObject({ previous: {} })
    expect(Object.keys(first.changes as object).sort()).toEqual(
      [
        'accreditation_ids',
        'excluded',
        'fiat_cost',
        'role',
        'schema_id',
        'slash_count',
        'tu',
        'unrepaid_fiat',
        'unrepaid_slash',
        'vs_id',
      ].sort()
    )
    expect(second.changes).toEqual({ accreditation_ids: ['1', '2'] })
    expect(second.previous).toEqual({ accreditation_ids: ['1'] })
    expect(await deposit()).toHaveLength(2)
  })

  test('A13 a slash cascade empties the deposit only at the last revoke of the batch', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(50)), start(2, at(50)), start(3, at(50))] })
    const cascade = tx([
      ac('revoke_accreditation', { accreditation_ids: '1', vs_id: '7', schema_id: '3', role: 'ISSUER' }),
      ac('revoke_accreditation', { accreditation_ids: '2', vs_id: '7', schema_id: '3', role: 'ISSUER' }),
      ac('revoke_accreditation', { accreditation_ids: '3', vs_id: '7', schema_id: '3', role: 'ISSUER' }),
    ])
    blocks[2] = blk(3, at(2), { txs: [cascade] })
    await run(blocks)
    const rows = (await deposit()).filter((r) => r.valid_to === null)
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({
      deleted: true,
      deleted_height: '3',
      deleted_at: at(2).toString(),
      end_reason: 'EMPTIED',
      deleted_tx_hash: '00'.repeat(32),
    })
    const last = (await depositItems()).slice(-3)
    expect(last.map((i) => Object.keys(i.changes as object).includes('end_reason'))).toEqual([false, false, true])
    expect(last[2].changes).toMatchObject({ accreditation_ids: [], end_reason: 'EMPTIED', deleted: true })
  })

  test('a deposit that was emptied starts a new row with a new entry id, the old one stays readable', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(50))] })
    blocks[2] = blk(3, at(2), {
      txs: [tx([ac('revoke_accreditation', { accreditation_ids: '1', vs_id: '7', schema_id: '3', role: 'ISSUER' })])],
    })
    blocks[3] = blk(4, at(3), { txs: [start(2, at(50))] })
    await run(blocks)
    const live = (await deposit()).filter((r) => r.valid_to === null)
    expect(live.map((r) => [r.entry_id, r.deleted])).toEqual([
      ['1', true],
      ['2', false],
    ])
    expect((await depositItems()).map((i) => i.entity_key)).toEqual(['7/3/ISSUER', '7/3/ISSUER', '7/3/ISSUER'])
    expect(await t.db('participation_trust_deposit_keys').orderBy('entry_id').select('entry_id', 'live')).toEqual([
      { entry_id: '1', live: false },
      { entry_id: '2', live: true },
    ])
  })

  test('an end block expiry empties the deposit with no hash', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(4))] })
    blocks[4] = blk(5, at(4), {
      endBlock: [
        ac(
          'expire_accreditation',
          { accreditation_id: '1', vs_id: '7', schema_id: '3', role: 'ISSUER' },
          { msgIndex: null, mode: 'EndBlock' }
        ),
      ],
    })
    await run(blocks)
    const row = (await deposit()).find((r) => r.valid_to === null)
    expect(row).toMatchObject({ deleted: true, deleted_height: '5', end_reason: 'EMPTIED', deleted_tx_hash: null })
  })

  test('the ledger columns hold exact decimals and a ledger value keeps the deposit alive', async () => {
    const ledger = defineModule({
      ...acFx,
      handlers: {
        ...acFx.handlers,
        async 'ac/set_ledger'(ctx) {
          const slot = await ensureLiveDeposit(ctx, REF)
          await applyDepositChange(
            ctx,
            slot,
            { tu: ctx.event.attrs.tu, slash_count: Number(ctx.event.attrs.count) },
            { item: false }
          )
        },
      },
    })
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [start(1, at(50))] })
    blocks[2] = blk(3, at(2), {
      txs: [tx([ac('set_ledger', { tu: '0.000003501502002502', count: '2' })])],
    })
    blocks[3] = blk(4, at(3), {
      txs: [tx([ac('revoke_accreditation', { accreditation_ids: '1', vs_id: '7', schema_id: '3', role: 'ISSUER' })])],
    })
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), {
      registry: buildRegistry([fxCore, scaffoldFx, ledger]),
    }).run()
    const live = (await deposit()).find((r) => r.valid_to === null)
    expect(live).toMatchObject({ deleted: false, tu: '0.000003501502002502', slash_count: 2, accreditation_ids: [] })
    expect((await depositItems()).map((i) => i.height)).toEqual(['2', '4'])
  })
})
