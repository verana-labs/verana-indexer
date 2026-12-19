import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { DecodedBlock } from '../../../../src/core/types'
import { accountOfConsensus, valoperOf } from '../../../../src/modules/poa/keys'
import { blk, genesisDoc, MemorySource } from '../../../fixtures/core/apply/blocks'
import type { TestDb } from '../../core/harness'
import {
  AUTHZ,
  addEvents,
  addMsg,
  addr,
  COUNCIL,
  event,
  keyOf,
  makeApplier,
  message,
  msg,
  openPoaDb,
  proposalTx,
  pubkey,
  removeEvents,
  removeMsg,
  SEC,
  selfRemoveMsg,
  T0,
  unjailMsg,
} from './_support'

let t: TestDb
beforeEach(async () => {
  t = await openPoaDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const A1 = addr(1)
const A2 = addr(2)
const A3 = addr(3)
const K1 = keyOf(1)
const K2 = keyOf(2)
const K3 = keyOf(3)

const genesisState = () => ({
  staking: {
    params: { bond_denom: 'uvna' },
    validators: [
      {
        operator_address: valoperOf(A1),
        consensus_pubkey: pubkey(K1),
        jailed: false,
        status: 'BOND_STATUS_UNBONDED',
        tokens: '1000000',
      },
    ],
  },
  poa: { holds: [] },
})

const at = (h: number) => T0 + BigInt(h) * SEC
const tx = (messages: unknown[], events: unknown[]) => ({
  index: 0,
  hash: 'AB'.repeat(32),
  code: 0,
  codespace: '',
  log: '',
  gasWanted: '1',
  gasUsed: '1',
  fee: [],
  feePayer: A1,
  declaredFeePayer: '',
  feeGranter: '',
  messages,
  events,
})
// biome-ignore lint/suspicious/noExplicitAny: the fixture builders type their own shapes
const block = (h: number, over: any = {}): DecodedBlock => blk(h, at(h), over)

async function run(blocks: DecodedBlock[], state: unknown = genesisState()) {
  const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, state), blocks)).run()
  expect(result.error).toBeNull()
}

const seats = async () =>
  (await t
    .db('validator_seat_v as v')
    .join('validator_seat_keys as k', 'k.entry_id', 'v.entry_id')
    .select('v.*', 'k.key as account')
    .orderBy(['v.entry_id', 'v.valid_from'])) as Record<string, unknown>[]
const lastRow = async (account: string, entry?: number) => {
  const rows = (await seats()).filter(
    (r) => r.account === account && (entry === undefined || r.entry_id === String(entry))
  )
  return rows[rows.length - 1]
}
const seatTime = (h: number) => new Date(Number(at(h) / 1_000_000n)).toISOString().replace('.000Z', 'Z')
const items = async () =>
  (await t.db('activity_items').where('entity_type', 'VALIDATOR').orderBy('id')) as Record<string, unknown>[]

const addProposal = (id: number, account: string, k: ReturnType<typeof keyOf>, tokens = '1000000', kept = false) =>
  tx(
    ...(Object.values(proposalTx(id, [addMsg(account, k)], addEvents(account, tokens, k, kept))) as [
      unknown[],
      unknown[],
    ])
  )
const removeProposal = (id: number, account: string, self = false, policy = COUNCIL) =>
  tx(
    ...(Object.values(
      proposalTx(id, [self ? selfRemoveMsg(account) : removeMsg(account)], removeEvents(account, '1000000'), policy)
    ) as [unknown[], unknown[]])
  )

describe('genesis validators (N8 N16 A8)', () => {
  test('a staking validator with tokens is a seat opened at the initial height, with its consensus address', async () => {
    await run([block(1)])
    const [row] = await seats()
    expect(row).toMatchObject({
      account: A1,
      valoper: valoperOf(A1),
      consensus_address: K1.consensus,
      status: 'SEATED',
      jailed: false,
      tokens: { denom: 'uvna', amount: '1000000' },
      added_height: '1',
      add_proposal_id: null,
      removed_at: null,
      unbonded_at: null,
    })
    expect(row.added_at).toBe(G_TIME.toString())
    expect(await accountOfConsensus(t.db, K1.consensus)).toBe(A1)
    const [item] = await items()
    expect(item).toMatchObject({ origin: 'GENESIS', entity_key: A1, network: true, vs_ids: [], event_type: null })
    expect(item.changes).toMatchObject({
      status: 'SEATED',
      jailed: false,
      tokens: { denom: 'uvna', amount: '1000000' },
    })
    expect(item.previous).toEqual({})
  })

  test('a record without tokens is not seated, a held one is unbonding with no removal time, its key is kept', async () => {
    const state = genesisState()
    state.staking.validators.push(
      {
        operator_address: valoperOf(A2),
        consensus_pubkey: pubkey(K2),
        jailed: true,
        status: 'BOND_STATUS_UNBONDING',
        tokens: '0',
      },
      {
        operator_address: valoperOf(A3),
        consensus_pubkey: pubkey(K3),
        jailed: false,
        status: 'BOND_STATUS_UNBONDED',
        tokens: '0',
      }
    )
    ;(state.poa as { holds: unknown[] }).holds.push({ validator_address: valoperOf(A2), last_height: '5' })
    await run([block(1)], state)
    const rows = await seats()
    expect(rows.map((r) => [r.account, r.status, r.jailed, r.removed_at])).toEqual([
      [A1, 'SEATED', false, null],
      [A2, 'UNBONDING', true, null],
    ])
    expect(await accountOfConsensus(t.db, K3.consensus)).toBe(A3)
  })
})

describe('add_validator (N4 N7 N8 N9 N13)', () => {
  test('the tokens are in the bond denom of the genesis', async () => {
    const state = genesisState()
    state.staking.params.bond_denom = 'ubond'
    await run([block(1), block(2, { txs: [addProposal(5, A2, K2, '2500000')] })], state)
    expect((await lastRow(A1))?.tokens).toEqual({ denom: 'ubond', amount: '1000000' })
    expect((await lastRow(A2))?.tokens).toEqual({ denom: 'ubond', amount: '2500000' })
  })

  test('a council proposal seats the account: seat row, key map, item with the proposal', async () => {
    await run([block(1), block(2, { txs: [addProposal(5, A2, K2, '2500000')] })])
    const row = await lastRow(A2)
    expect(row).toMatchObject({
      status: 'SEATED',
      valoper: valoperOf(A2),
      consensus_address: K2.consensus,
      tokens: { denom: 'uvna', amount: '2500000' },
      added_height: '2',
      add_proposal_id: '5',
      jailed: false,
    })
    expect(row.added_at).toBe(at(2).toString())
    expect(await accountOfConsensus(t.db, K2.consensus)).toBe(A2)
    const item = (await items()).find((i) => i.entity_key === A2)
    expect(item).toMatchObject({
      origin: 'PROPOSAL',
      proposal_id: '5',
      event_module: 'poa',
      event_type: 'add_validator',
      msg: 'MsgAddValidator',
      network: true,
      vs_ids: [],
      corp_all: false,
    })
    expect(item?.accounts).toEqual([COUNCIL])
    expect(item?.changes).toMatchObject({ status: 'SEATED', add_proposal_id: '5', consensus_address: K2.consensus })
    expect(item?.attributes).toMatchObject({ validator: A2, tokens: '2500000' })
  })

  test('a re-seat of a kept record has no create_validator and opens a new row after the seat ended', async () => {
    await run([
      block(1),
      block(2, { txs: [removeProposal(6, A1)] }),
      block(3, {
        endBlock: [
          event('complete_unbonding', { amount: '1000000uvna', validator: valoperOf(A1), delegator: A1 }, null, {
            mode: 'EndBlock',
          }),
        ],
      }),
      block(4, { txs: [addProposal(7, A1, K1, '1000000', true)] }),
    ])
    const rows = await seats()
    const last = rows.filter((r) => r.valid_to === null)
    expect(last.map((r) => [r.entry_id, r.status, r.deleted])).toEqual([
      ['1', 'UNBONDED', true],
      ['2', 'SEATED', false],
    ])
  })

  test('a re-seat before the unbonding completed ends the old seat as it was', async () => {
    await run([
      block(1),
      block(2, { txs: [removeProposal(6, A1)] }),
      block(3, { txs: [addProposal(7, A1, K1, '1000000', true)] }),
    ])
    const open = (await seats()).filter((r) => r.valid_to === null)
    expect(open.map((r) => [r.entry_id, r.status, r.deleted, r.end_reason])).toEqual([
      ['1', 'UNBONDING', true, 'RESEATED'],
      ['2', 'SEATED', false, null],
    ])
  })
})

describe('remove_validator and unbonding (N5 N10 N11 N15)', () => {
  test('two seats removed in turn complete their unbondings in the order of the removals', async () => {
    const done = () =>
      event('complete_unbonding', { amount: '1000000uvna', validator: valoperOf(A1), delegator: A1 }, null, {
        mode: 'EndBlock',
      })
    await run([
      block(1),
      block(2, { txs: [removeProposal(6, A1)] }),
      block(3, { txs: [addProposal(7, A1, K1, '1000000', true)] }),
      block(4, { txs: [removeProposal(8, A1)] }),
      block(5, { endBlock: [done()] }),
      block(6, { endBlock: [done()] }),
    ])
    const last = (await seats()).filter((r) => r.valid_to === null)
    expect(last.map((r) => [r.entry_id, r.status, r.removed_height, r.unbonded_height])).toEqual([
      ['1', 'UNBONDED', '2', '5'],
      ['2', 'UNBONDED', '4', '6'],
    ])
    expect(last[0]).toMatchObject({ deleted: true, end_reason: 'RESEATED' })
  })

  test('a council removal starts the unbonding; complete_unbonding ends it; the row stays', async () => {
    await run([
      block(1),
      block(2, { txs: [removeProposal(6, A1)] }),
      block(3, {
        endBlock: [
          event('complete_unbonding', { amount: '1000000uvna', validator: valoperOf(A1), delegator: A1 }, null, {
            mode: 'EndBlock',
          }),
        ],
      }),
    ])
    const rows = await seats()
    expect(rows.map((r) => [r.valid_from, r.valid_to, r.status])).toEqual([
      ['1', '2', 'SEATED'],
      ['2', '3', 'UNBONDING'],
      ['3', null, 'UNBONDED'],
    ])
    expect(rows[1]).toMatchObject({ removal: 'COUNCIL', remove_proposal_id: '6', removed_height: '2' })
    expect(rows[1].removed_at).toBe(at(2).toString())
    expect(rows[2]).toMatchObject({ unbonded_height: '3', deleted: true, end_reason: 'UNBONDED', removal: 'COUNCIL' })
    const all = await items()
    expect(all.map((i) => [i.origin, i.event_type, i.height])).toEqual([
      ['GENESIS', null, '1'],
      ['PROPOSAL', 'remove_validator', '2'],
      ['END_BLOCK', 'complete_unbonding', '3'],
    ])
    expect(all[2].changes).toEqual({ status: 'UNBONDED', unbonded_at: seatTime(3), unbonded_height: '3' })
    expect(all[2].previous).toMatchObject({ status: 'UNBONDING', unbonded_at: null })
  })

  test('the validator corporation own proposal removes by MsgSelfRemoveValidator (SELF with its proposal)', async () => {
    await run([block(1), block(2, { txs: [removeProposal(8, A1, true, A1)] })])
    expect(await lastRow(A1)).toMatchObject({ status: 'UNBONDING', removal: 'SELF', remove_proposal_id: '8' })
  })

  test('an authz execution of the self removal is a TX item with no proposal', async () => {
    const grantee = addr(9)
    await run([
      block(1),
      block(2, {
        txs: [tx([msg(AUTHZ, { grantee }, [selfRemoveMsg(A1)])], [message(0), ...removeEvents(A1, '1000000')])],
      }),
    ])
    expect(await lastRow(A1)).toMatchObject({ status: 'UNBONDING', removal: 'SELF', remove_proposal_id: null })
    const item = (await items()).find((i) => i.event_type === 'remove_validator')
    expect(item).toMatchObject({ origin: 'TX', proposal_id: null, msg: 'MsgSelfRemoveValidator' })
  })

  test('an unbonding completion of another account or of a seat that is not unbonding changes nothing', async () => {
    const done = (valoper: string, delegator: string) =>
      event('complete_unbonding', { amount: '5uvna', validator: valoper, delegator }, null, { mode: 'EndBlock' })
    await run([
      block(1),
      block(2, { endBlock: [done(valoperOf(A1), A1), done(valoperOf(A2), A2)] }),
      block(3, { txs: [removeProposal(6, A1)] }),
      block(4, { endBlock: [done(valoperOf(A1), addr(7))] }),
    ])
    expect((await seats()).filter((r) => r.valid_to === null).map((r) => r.status)).toEqual(['UNBONDING'])
    expect((await items()).filter((i) => i.event_type === 'complete_unbonding')).toHaveLength(0)
  })
})

describe('jail and unjail (N2 N6)', () => {
  const slashEvent = (attrs: Record<string, string>) => event('slash', attrs, null, { mode: 'BeginBlock' })

  test('slash shapes: only those with jailed change the seat; the consensus address maps to the account', async () => {
    await run([
      block(1),
      block(2, {
        beginBlock: [slashEvent({ address: K1.consensus, power: '1', reason: 'double_sign', burned_coins: '5uvna' })],
      }),
      block(3, { beginBlock: [slashEvent({ jailed: K1.consensus })] }),
    ])
    const jailedRows = (await seats()).filter((r) => r.jailed === true)
    expect(jailedRows).toHaveLength(1)
    expect(jailedRows[0]).toMatchObject({ valid_from: '3', valid_to: null, status: 'SEATED' })
    const slashItems = (await items()).filter((i) => i.event_type === 'slash')
    expect(slashItems).toHaveLength(1)
    expect(slashItems[0]).toMatchObject({
      origin: 'END_BLOCK',
      event_module: 'slashing',
      entity_key: A1,
      network: true,
    })
    expect(slashItems[0].changes).toEqual({ jailed: true })
    expect(slashItems[0].previous).toEqual({ jailed: false })
  })

  test('the downtime shape carries address, power, reason and jailed', async () => {
    await run([
      block(1),
      block(2, {
        beginBlock: [
          slashEvent({
            address: K1.consensus,
            power: '1',
            reason: 'missing_signature',
            jailed: K1.consensus,
            burned_coins: '0uvna',
          }),
        ],
      }),
    ])
    expect(await lastRow(A1)).toMatchObject({ jailed: true })
  })

  test('a consensus address of a seat added by a proposal is mapped through the message pubkey', async () => {
    await run([
      block(1),
      block(2, { txs: [addProposal(5, A2, K2)] }),
      block(3, { beginBlock: [slashEvent({ jailed: K2.consensus })] }),
    ])
    expect(await lastRow(A2)).toMatchObject({ jailed: true })
    expect(await lastRow(A1)).toMatchObject({ jailed: false })
  })

  test('an unknown consensus address changes nothing and does not stop the indexer', async () => {
    await run([block(1), block(2, { beginBlock: [slashEvent({ jailed: K3.consensus })] })])
    expect(await lastRow(A1)).toMatchObject({ jailed: false })
  })

  test('a top-level MsgUnjail clears jailed (message hook, no event)', async () => {
    await run([
      block(1),
      block(2, { beginBlock: [slashEvent({ jailed: K1.consensus })] }),
      block(3, { txs: [tx([unjailMsg(valoperOf(A1))], [message(0)])] }),
    ])
    expect(await lastRow(A1)).toMatchObject({ jailed: false, valid_from: '3' })
    const item = (await items()).find((i) => i.height === '3')
    expect(item).toMatchObject({ origin: 'TX', msg: 'MsgUnjail', event_type: null, entity_key: A1 })
    expect(item?.changes).toEqual({ jailed: false })
    expect(item?.previous).toEqual({ jailed: true })
  })

  test('MsgUnjail inside an executed proposal has no event and still unjails, with its proposal', async () => {
    const proposal = proposalTx(9, [unjailMsg(valoperOf(A1))], [], A1)
    await run([
      block(1),
      block(2, { beginBlock: [slashEvent({ jailed: K1.consensus })] }),
      block(3, { txs: [tx(proposal.messages, proposal.events)] }),
    ])
    expect(await lastRow(A1)).toMatchObject({ jailed: false })
    const item = (await items()).find((i) => i.height === '3')
    expect(item).toMatchObject({ origin: 'PROPOSAL', proposal_id: '9', msg: 'MsgUnjail', signer: A1 })
  })

  test('MsgUnjail executed through authz unjails', async () => {
    await run([
      block(1),
      block(2, { beginBlock: [slashEvent({ jailed: K1.consensus })] }),
      block(3, { txs: [tx([msg(AUTHZ, { grantee: addr(9) }, [unjailMsg(valoperOf(A1))])], [message(0)])] }),
    ])
    expect(await lastRow(A1)).toMatchObject({ jailed: false })
    expect((await items()).find((i) => i.height === '3')).toMatchObject({ origin: 'TX', msg: 'MsgUnjail' })
  })

  test('an unjail of a seat that is not jailed or has none, and one of a failed transaction, change nothing', async () => {
    const failed = { ...tx([unjailMsg(valoperOf(A1))], [message(0)]), code: 5 }
    await run([
      block(1),
      block(2, { beginBlock: [slashEvent({ jailed: K1.consensus })] }),
      block(3, { txs: [failed] }),
      block(4, { txs: [tx([unjailMsg(valoperOf(A2))], [message(0)])] }),
    ])
    expect(await lastRow(A1)).toMatchObject({ jailed: true })
    expect((await items()).filter((i) => i.height === '3' || i.height === '4')).toHaveLength(0)
  })
})

describe('events of the staking module the spec lists (N2)', () => {
  test('create_validator alone changes no seat', async () => {
    await run([
      block(1),
      block(2, { txs: [tx([], [event('create_validator', { validator: valoperOf(A2), amount: '1uvna' }, 0)])] }),
    ])
    expect(await seats()).toHaveLength(1)
  })
})
