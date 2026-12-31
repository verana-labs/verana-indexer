import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import type { ChainEvent, DecodedBlock, DecodedTx } from '../../../src/core/types'
import deModule from '../../../src/modules/de'
import { allowanceExpiryNs } from '../../../src/modules/de/allowance_expiry'
import {
  closeSlot,
  exportedSlots,
  MSG_GRANT_ALLOWANCE,
  MSG_GRANT_DELEGATE_AUTHORIZATION,
  openSlot,
  slotAt,
  slotExpiry,
  slotKey,
  slotsPresent,
} from '../../../src/modules/de/slots'
import { blk, emptyBlocks, genesisDoc, isoOf, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { account } from '../../unit/modules/de/helpers'
import { makeApplier, openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

const slotPresent = async (db: TestDb['db'], granter: string, grantee: string, height: number) =>
  (await slotAt(db, granter, grantee, height)) !== null

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const G_TIME = T0 - 5n * SEC
const GRANTER = account(1)
const GRANTEE = account(2)
const OTHER = account(3)

// The de module of the product on the fixture core; its seed order names modules this registry lacks
const registry = () => buildRegistry([fxCore, { ...deModule, seedAfter: [] }])

// every genesis of the node carries the de params
const withParams = (appState: Record<string, object>) => ({
  ...appState,
  de: { params: { vs_account_fee_period: '86400s' }, ...appState.de },
})

const run = (blocks: DecodedBlock[], appState: Record<string, object> = {}) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, withParams(appState)), blocks), {
    registry: registry(),
  }).run()

const fg = (type: string, granter = GRANTER, grantee = GRANTEE, msgIndex: number | null = 0): ChainEvent =>
  vev(type, { granter, grantee }, msgIndex, { module: 'feegrant' })

const grantMsg = (expiration?: bigint, granter = GRANTER, grantee = GRANTEE) => ({
  typeUrl: MSG_GRANT_ALLOWANCE,
  inner: null,
  value: {
    granter,
    grantee,
    allowance: {
      '@type': '/cosmos.feegrant.v1beta1.BasicAllowance',
      ...(expiration === undefined ? {} : { expiration: isoOf(expiration) }),
    },
  },
})

const grant = (expiration?: bigint, granter = GRANTER, grantee = GRANTEE): DecodedTx =>
  tx([fg('set_feegrant', granter, grantee)], {}, [grantMsg(expiration, granter, grantee)])

const revoke = (granter = GRANTER, grantee = GRANTEE): DecodedTx => tx([fg('revoke_feegrant', granter, grantee)])

const rows = async () =>
  (await t.db('feegrant_slot').orderBy(['granter', 'grantee', 'valid_from'])) as Record<string, string | null>[]
const spans = async () => (await rows()).map((r) => [r.valid_from, r.valid_to])

describe('slot primitives', () => {
  test('a slot holds an allowance from its height until it is closed', async () => {
    await t.db.transaction(async (trx) => {
      await openSlot(trx, GRANTER, GRANTEE, 5, null)
      await closeSlot(trx, GRANTER, GRANTEE, 9)
    })
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 4)).toBe(false)
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 5)).toBe(true)
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 8)).toBe(true)
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 9)).toBe(false)
  })

  test('another spelling of an address reaches the same slot', async () => {
    await t.db.transaction((trx) => openSlot(trx, GRANTER.toUpperCase(), GRANTEE, 5, null))
    expect(await slotPresent(t.db, GRANTER, GRANTEE.toUpperCase(), 6)).toBe(true)
    expect(slotKey(GRANTER.toUpperCase(), GRANTEE)).toBe(slotKey(GRANTER, GRANTEE))
  })

  test('a second grant while one is open only replaces the prune time', async () => {
    await t.db.transaction(async (trx) => {
      await openSlot(trx, GRANTER, GRANTEE, 5, at(10))
      await openSlot(trx, GRANTER, GRANTEE, 7, at(20))
    })
    expect(await rows()).toEqual([
      { granter: GRANTER, grantee: GRANTEE, valid_from: '5', valid_to: null, expires_at: at(20).toString() },
    ])
  })

  test('closing and reopening gives two spans; a span that would be empty is dropped', async () => {
    await t.db.transaction(async (trx) => {
      await openSlot(trx, GRANTER, GRANTEE, 5, null)
      await closeSlot(trx, GRANTER, GRANTEE, 8)
      await openSlot(trx, GRANTER, GRANTEE, 8, null)
      await closeSlot(trx, GRANTER, GRANTEE, 8)
    })
    expect(await spans()).toEqual([['5', '8']])
  })

  test('closing a slot that holds nothing says so', async () => {
    await t.db.transaction(async (trx) => {
      expect(await closeSlot(trx, GRANTER, GRANTEE, 3)).toBe(false)
      await openSlot(trx, GRANTER, GRANTEE, 3, null)
      expect(await closeSlot(trx, GRANTER, GRANTEE, 4)).toBe(true)
      expect(await closeSlot(trx, GRANTER, GRANTEE, 5)).toBe(false)
    })
  })

  test('slotAt returns the span and slotsPresent answers many pairs in one query', async () => {
    await t.db.transaction(async (trx) => {
      await openSlot(trx, GRANTER, GRANTEE, 5, at(9))
      await openSlot(trx, GRANTER, OTHER, 5, null)
      await closeSlot(trx, GRANTER, OTHER, 7)
    })
    expect(await slotAt(t.db, GRANTER, GRANTEE, 6)).toEqual({
      granter: GRANTER,
      grantee: GRANTEE,
      validFrom: 5,
      validTo: null,
      expiresAt: at(9),
    })
    expect(await slotAt(t.db, GRANTER, GRANTEE, 4)).toBeNull()
    const pairs = [
      { granter: GRANTER, grantee: GRANTEE },
      { granter: GRANTER, grantee: OTHER },
    ]
    expect([...(await slotsPresent(t.db, pairs, 6))].sort()).toEqual(
      [slotKey(GRANTER, GRANTEE), slotKey(GRANTER, OTHER)].sort()
    )
    expect([...(await slotsPresent(t.db, pairs, 7))]).toEqual([slotKey(GRANTER, GRANTEE)])
    expect((await slotsPresent(t.db, [], 7)).size).toBe(0)
  })

  test('the unique open index refuses a second open slot of a pair', async () => {
    await t.db('feegrant_slot').insert({ granter: GRANTER, grantee: GRANTEE, valid_from: '1', valid_to: null })
    await expect(
      t.db('feegrant_slot').insert({ granter: GRANTER, grantee: GRANTEE, valid_from: '2', valid_to: null })
    ).rejects.toThrow()
  })
})

describe('set_feegrant and revoke_feegrant', () => {
  test('a grant opens the slot at its block and a revoke ends it there', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [grant()] })
    blocks[3] = blk(4, at(3), { txs: [revoke()] })
    await run(blocks)
    expect(await spans()).toEqual([['2', '4']])
  })

  test('a grant and a revoke of the same pair in one block leave no span', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [grant(), revoke()] })
    await run(blocks)
    expect(await rows()).toEqual([])
  })

  test('A1 a grant of the node builds an allowance, so a second grant while one is open keeps one span', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [grant()] })
    blocks[2] = blk(3, at(2), { txs: [grant(at(50))] })
    await run(blocks)
    expect(await spans()).toEqual([['2', null]])
    expect((await rows())[0].expires_at).toBe(at(50).toString())
  })

  test('A2 a failed transaction batch moves the slot like any other', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [grant()] })
    blocks[3] = blk(4, at(3), {
      txs: [tx([fg('revoke_feegrant', GRANTER, GRANTEE, null)], { code: 5, codespace: 'sdk' })],
    })
    blocks[5] = blk(6, at(5), {
      txs: [tx([fg('set_feegrant', GRANTER, OTHER, null)], { code: 5, codespace: 'sdk' })],
    })
    await run(blocks)
    expect(await rows()).toEqual([
      expect.objectContaining({ grantee: GRANTEE, valid_from: '2', valid_to: '4' }),
      expect.objectContaining({ grantee: OTHER, valid_from: '6', valid_to: null }),
    ])
  })

  test('the delegate authorization grant takes its prune time from its own terms', async () => {
    const msg = (value: Record<string, unknown>) => ({ typeUrl: MSG_GRANT_DELEGATE_AUTHORIZATION, inner: null, value })
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), {
      txs: [
        tx([fg('set_feegrant', GRANTER, GRANTEE)], {}, [msg({ expiration: isoOf(at(3)) })]),
        tx([fg('set_feegrant', GRANTER, OTHER)], {}, [
          msg({ expiration: isoOf(at(3)), feegrantSpendLimitPeriod: '60s' }),
        ]),
      ],
    })
    await run(blocks)
    const list = await rows()
    expect(list.find((r) => r.grantee === GRANTEE)?.expires_at).toBe(at(3).toString())
    expect(list.find((r) => r.grantee === OTHER)?.expires_at).toBeNull()
  })

  test('use_feegrant and update_feegrant never change a slot', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [grant()] })
    blocks[3] = blk(4, at(3), {
      txs: [tx([fg('use_feegrant', GRANTER, GRANTEE, null), fg('update_feegrant', GRANTER, GRANTEE, null)])],
    })
    await run(blocks)
    expect(await spans()).toEqual([['2', null]])
  })

  test('A14 prune_feegrant is counted as skipped and changes nothing', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [grant()] })
    blocks[2] = blk(3, at(2), { txs: [tx([fg('prune_feegrant', GRANTER, GRANTEE, null)])] })
    await run(blocks)
    expect(await spans()).toEqual([['2', null]])
    const skips = (await t.db('event_skips').select()) as Record<string, unknown>[]
    expect(JSON.stringify(skips)).toContain('prune_feegrant')
  })
})

describe('the due-time tick', () => {
  const expiring = (n: number) => {
    const blocks = emptyBlocks(1, 10, T0)
    blocks[1] = blk(2, at(1), { txs: [grant(at(n))] })
    return blocks
  }

  test('A10 the slot ends at the first block whose time is at or after the expiration', async () => {
    await run(expiring(4))
    expect(await spans()).toEqual([['2', '5']])
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 4)).toBe(true)
    expect(await slotPresent(t.db, GRANTER, GRANTEE, 5)).toBe(false)
  })

  test('blocks that skip the exact time end the slot at the first one after it', async () => {
    const blocks = [
      blk(1, T0),
      blk(2, at(1), { txs: [grant(at(2) + 500_000_000n)] }),
      blk(3, at(2)),
      blk(4, at(4)),
      blk(5, at(5)),
    ]
    await run(blocks)
    expect(await spans()).toEqual([['2', '4']])
  })

  test('a grant that expires in the block of its own grant leaves no span', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [grant(at(1))] })
    await run(blocks)
    expect(await rows()).toEqual([])
  })

  test('a periodic grant, and one with no expiration, never expire', async () => {
    const blocks = emptyBlocks(1, 8, T0)
    blocks[1] = blk(2, at(1), { txs: [grant(), grant(undefined, GRANTER, OTHER)] })
    await run(blocks)
    expect(await spans()).toEqual([
      ['2', null],
      ['2', null],
    ])
  })

  test('a regrant before the time moves the prune time ahead: no span ends at the old one', async () => {
    const blocks = expiring(4)
    blocks[2] = blk(3, at(2), { txs: [grant(at(8))] })
    await run(blocks)
    expect(await spans()).toEqual([['2', '9']])
  })

  test('nextDue is the earliest open prune time and null when none is', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[0] = blk(1, T0, { txs: [grant(at(9)), grant(at(5), GRANTER, OTHER)] })
    await run(blocks)
    expect(await slotExpiry.nextDue(t.db as never)).toBe(at(5))
    await t.db('feegrant_slot').update({ expires_at: null })
    expect(await slotExpiry.nextDue(t.db as never)).toBeNull()
  })

  test('the schedule is rebuilt from the table after the process restarts', async () => {
    const blocks = expiring(6)
    await run(blocks.slice(0, 3))
    expect(await spans()).toEqual([['2', null]])
    await run(blocks)
    expect(await spans()).toEqual([['2', '7']])
  })
})

describe('genesis slots', () => {
  const allowance = (granter: string, grantee: string, expiration?: bigint, periodic = false) => ({
    granter,
    grantee,
    allowance: periodic
      ? {
          '@type': '/cosmos.feegrant.v1beta1.PeriodicAllowance',
          basic: { ...(expiration === undefined ? {} : { expiration: isoOf(expiration) }) },
        }
      : {
          '@type': '/cosmos.feegrant.v1beta1.BasicAllowance',
          ...(expiration === undefined ? {} : { expiration: isoOf(expiration) }),
        },
  })

  test('A2 the node drops an allowance that expires at or before the genesis time', () => {
    const state = {
      feegrant: {
        allowances: [
          allowance(GRANTER, GRANTEE, G_TIME - SEC),
          allowance(GRANTER, OTHER, G_TIME),
          allowance(account(4), GRANTEE, G_TIME + SEC),
          allowance(account(5), GRANTEE),
          allowance(account(6), GRANTEE, G_TIME - SEC, true),
        ],
      },
    }
    expect(exportedSlots(state, G_TIME).map((s) => [s.granter, s.expiresAt])).toEqual([
      [account(4), G_TIME + SEC],
      [account(5), null],
    ])
  })

  test('the kept allowances open at the initial height and expire by tick', async () => {
    const state = {
      feegrant: { allowances: [allowance(GRANTER, GRANTEE, at(3)), allowance(GRANTER, OTHER, G_TIME - SEC)] },
    }
    await run(emptyBlocks(1, 8, T0), state)
    expect(await rows()).toEqual([expect.objectContaining({ grantee: GRANTEE, valid_from: '1', valid_to: '4' })])
  })

  test('a restart on an export ends the slots it lacks, opens the new ones and leaves the kept ones alone', async () => {
    const first = {
      feegrant: { allowances: [allowance(GRANTER, GRANTEE), allowance(GRANTER, OTHER, at(500))] },
    }
    const blocks = emptyBlocks(1, 9, T0)
    blocks[1] = blk(2, at(1), { txs: [grant(undefined, account(4), GRANTEE)] })
    await run(blocks, first)
    expect((await spans()).map(String).sort()).toEqual(['1,', '1,', '2,'])
    const exported = {
      feegrant: {
        allowances: [
          allowance(GRANTER, GRANTEE),
          allowance(GRANTER, OTHER, at(900)),
          allowance(account(5), GRANTEE),
          allowance(account(6), GRANTEE, at(59)),
        ],
      },
    }
    const second = new MemorySource(
      genesisDoc('test-2', 10, at(60), {
        ...withParams(exported),
        // a restart carries the vpr_id of the indexed chain, here the chain id of 'test-1' without its ending
        gf: { network_governance: { vpr_id: 'test' } },
      }),
      emptyBlocks(10, 3, at(61), 'test-2')
    )
    expect((await makeApplier(t, second, { registry: registry() }).run()).error).toBeNull()
    const got = (await rows()).map((r) => [r.granter, r.grantee, r.valid_from, r.valid_to, r.expires_at])
    const want = [
      [GRANTER, GRANTEE, '1', null, null],
      [GRANTER, OTHER, '1', null, at(900).toString()],
      [account(4), GRANTEE, '2', '10', null],
      [account(5), GRANTEE, '10', null, null],
    ]
    const key = (r: unknown[]) => JSON.stringify(r)
    expect(got.map(key).sort()).toEqual(want.map(key).sort())
  })

  test('an allowance with no x/feegrant section is no slot', () => {
    expect(exportedSlots({}, G_TIME)).toEqual([])
    expect(allowanceExpiryNs(undefined)).toBeNull()
  })
})
