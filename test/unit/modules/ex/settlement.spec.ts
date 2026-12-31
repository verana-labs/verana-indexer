import { describe, expect, test } from '@jest/globals'
import type { ChainEvent } from '../../../../src/core/types'
import { dsPoolAccount } from '../../../../src/modules/ds/pool'
import { readSettlement, type SettlementDeps, storedSettlement } from '../../../../src/modules/ex/settlement'

const POOL = dsPoolAccount()
const PAYER = 'verana1payerpolicy'
const SPONSOR = 'verana1sponsorpolicy'
const BENEFICIARY = 'verana1beneficiary'
const OWNERS: Record<string, string> = { [PAYER]: '4', [SPONSOR]: '9', [BENEFICIARY]: '5' }

const deps: SettlementDeps = {
  corporationOf: async (address) => OWNERS[address] ?? null,
  pool: POOL,
}

let seq = 0
const ev = (type: string, module: string | null, attrs: Record<string, string>): ChainEvent => ({
  type,
  attrs,
  msgIndex: 0,
  mode: null,
  module,
  seq: seq++,
})

const transfer = (sender: string, recipient: string, amount: string) =>
  ev('transfer', null, { sender, recipient, amount })
const mint = (corporation: string, vs: string, role: string, amount: string) =>
  ev('mint_trust_units', 'td', {
    corporation_id: corporation,
    vs_id: vs,
    schema_id: '1',
    role,
    amount,
    minted_tu: '0.000501001502002503',
    minted_fiat: '0.05',
    tu_peg_value: '99.8001',
  })
const closing = (attrs: Record<string, string> = {}) =>
  ev('credential_issuance', 'ac', { exchange_id: 'b488e30f-b009-4797-9e43-63b42b8a8e84', schema_id: '1', ...attrs })

describe('X13 the settlement of an exchange', () => {
  test('transfers and mints are copied in emission order, the funder is the first sender', async () => {
    const end = closing()
    const parts = await readSettlement(
      [
        ev('coin_spent', null, { spender: PAYER, amount: '950000uvna' }),
        transfer(PAYER, BENEFICIARY, '950000uvna'),
        transfer(PAYER, POOL, '50000uvna'),
        mint('5', '8', 'ECOSYSTEM', '50000'),
        transfer(PAYER, POOL, '50000uvna'),
        mint('6', '10', 'ISSUER', '50000'),
        end,
      ],
      end,
      deps
    )
    expect(parts.funder).toBe(PAYER)
    expect(parts.funder_corporation_id).toBe('4')
    expect(parts.transfers).toEqual([
      {
        sender: PAYER,
        recipient: BENEFICIARY,
        amount: [{ denom: 'uvna', amount: '950000' }],
        recipient_corporation_id: '5',
        recipient_module: null,
      },
      {
        sender: PAYER,
        recipient: POOL,
        amount: [{ denom: 'uvna', amount: '50000' }],
        recipient_corporation_id: null,
        recipient_module: 'ds',
      },
      {
        sender: PAYER,
        recipient: POOL,
        amount: [{ denom: 'uvna', amount: '50000' }],
        recipient_corporation_id: null,
        recipient_module: 'ds',
      },
    ])
    expect(parts.mints.map((m) => [m.corporation_id, m.vs_id, m.role, m.amount])).toEqual([
      ['5', '8', 'ECOSYSTEM', { denom: 'uvna', amount: '50000' }],
      ['6', '10', 'ISSUER', { denom: 'uvna', amount: '50000' }],
    ])
    expect(parts.mints[0]).toMatchObject({
      schema_id: '1',
      minted_tu: '0.000501001502002503',
      minted_fiat: '0.050000000000000000',
      tu_peg_value: '99.800100000000000000',
    })
    expect(parts.exchange_id).toBe('b488e30f-b009-4797-9e43-63b42b8a8e84')
    expect(parts.sponsor_could_not_pay).toBeNull()
  })

  test('A3 a transfer whose sender is its recipient is kept', async () => {
    const end = closing()
    const parts = await readSettlement([transfer(PAYER, PAYER, '1000uvna'), end], end, deps)
    expect(parts.transfers).toHaveLength(1)
    expect(parts.transfers[0]).toMatchObject({ sender: PAYER, recipient: PAYER, recipient_corporation_id: '4' })
  })

  test('A26 under FIAT pricing the batch holds the deposit-bound transfers: the funder is their sender', async () => {
    const end = closing()
    const parts = await readSettlement(
      [transfer(PAYER, POOL, '50000uvna'), mint('5', '8', 'ECOSYSTEM', '50000'), end],
      end,
      deps
    )
    expect(parts.funder).toBe(PAYER)
    expect(parts.transfers.map((t) => t.recipient_module)).toEqual(['ds'])
  })

  test('a mint event without the td module is not a mint of the batch, as the node always names the module', async () => {
    const end = closing()
    const parts = await readSettlement(
      [ev('mint_trust_units', null, mint('5', '8', 'ECOSYSTEM', '1').attrs), end],
      end,
      deps
    )
    expect(parts.mints).toEqual([])
  })

  test('with no transfer nothing moved: no funder, and an empty settlement', async () => {
    const end = closing()
    const parts = await readSettlement([end], end, deps)
    expect(parts).toMatchObject({ funder: null, funder_corporation_id: null, transfers: [], mints: [] })
  })

  test('a sponsor that pays is the funder, with its own corporation', async () => {
    const end = closing()
    const parts = await readSettlement([transfer(SPONSOR, BENEFICIARY, '100uvna'), end], end, deps)
    expect(parts.funder).toBe(SPONSOR)
    expect(parts.funder_corporation_id).toBe('9')
  })

  test('a sponsor that cannot pay leaves its event in the parts and the payer as the funder', async () => {
    const end = closing()
    const failure = ev('sponsor_could_not_pay', 'de', {
      sponsor_corporation_id: '9',
      sponsored_corporation_id: '4',
      msg_type: 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE',
    })
    const parts = await readSettlement([failure, transfer(PAYER, BENEFICIARY, '100uvna'), end], end, deps)
    expect(parts.sponsor_could_not_pay).toEqual(failure.attrs)
    expect(parts.funder).toBe(PAYER)
  })

  test('X15 a presentation closes the batch as an issuance does; an absent exchange id is null', async () => {
    const end = ev('credential_presentation', 'ac', { schema_id: '1' })
    const parts = await readSettlement([transfer(PAYER, BENEFICIARY, '1uvna'), end], end, deps)
    expect(parts.exchange_id).toBeNull()
    expect((await readSettlement([], null, deps)).exchange_id).toBeNull()
  })

  test('the recipient is matched in any case and other events are ignored', async () => {
    const end = closing()
    const parts = await readSettlement(
      [
        ev('message', null, { action: 'x' }),
        ev('coin_received', null, { receiver: POOL, amount: '1uvna' }),
        transfer(PAYER, POOL.toUpperCase(), '1uvna'),
        ev('transfer', 'ibc', { sender: 'x' }),
        end,
      ],
      end,
      deps
    )
    expect(parts.transfers).toHaveLength(1)
    expect(parts.transfers[0].recipient_module).toBe('ds')
  })

  test('a transfer or a mint with a missing attribute is an error', async () => {
    const end = closing()
    await expect(
      readSettlement([ev('transfer', null, { sender: PAYER, recipient: POOL }), end], end, deps)
    ).rejects.toThrow(/no amount attribute/)
    await expect(
      readSettlement([ev('mint_trust_units', 'td', { corporation_id: '1' }), end], end, deps)
    ).rejects.toThrow(/no vs_id attribute/)
  })

  test('the stored form leaves the sponsor event and the exchange id out', async () => {
    const end = closing()
    const failure = ev('sponsor_could_not_pay', 'de', { sponsor_corporation_id: '9' })
    const parts = await readSettlement([failure, transfer(PAYER, POOL, '5uvna'), end], end, deps)
    expect(Object.keys(storedSettlement(parts)).sort()).toEqual([
      'funder',
      'funder_corporation_id',
      'mints',
      'transfers',
    ])
  })

  test('the corporation of an address is looked up once', async () => {
    let calls = 0
    const end = closing()
    await readSettlement([transfer(PAYER, POOL, '1uvna'), transfer(PAYER, POOL, '2uvna'), end], end, {
      ...deps,
      corporationOf: async (a) => {
        calls++
        return OWNERS[a] ?? null
      },
    })
    expect(calls).toBe(2)
  })
})
