import { describe, expect, test } from '@jest/globals'
import { under } from './_stubs'

const tdParams = { main_fiat_currency: 'USD', network_gas_price: '0.000000000000000001', tu_decay_rate: '0.01' }

const first = () => ({
  td: { params: tdParams, tu_peg_value: '1.000000000000000000', epoch_origin: '2026-12-01T00:00:00Z' },
  ds: { params: { council_share: '0.1' } },
  co: { corporations: [] },
})

const exported = () => ({
  td: {
    params: tdParams,
    tu_peg_value: '1.250000000000000000',
    epoch_origin: '2026-12-01T00:00:00Z',
    last_closed_epoch: '4',
    pending_tu_decay_rate: '0.02',
    network_gas_price_native: '0.500000000000000000',
  },
  ds: { params: { council_share: '0.1' } },
  co: { corporations: [] },
})

// the location of vpr_id in app_state is not fixed by the spec: carry it where a module could place it
const withVpr = (id: string) => ({
  ...first(),
  vpr_id: id,
  gf: { vpr_id: id, params: { vpr_id: id } },
  co: { vpr_id: id, corporations: [] },
  cs: { vpr_id: id, params: { vpr_id: id } },
})

describe('genesis kind (L5479)', () => {
  test('L5479 a td app_state that carries network_gas_price_native is an exported genesis', () => {
    expect(under.genesisKind(exported())).toBe('EXPORTED')
  })

  test('L5479 a td app_state without network_gas_price_native is a first genesis', () => {
    expect(under.genesisKind(first())).toBe('FIRST')
  })

  test('L5479 a first genesis may carry epoch state and is still first', () => {
    const state = first()

    expect(state.td.epoch_origin).toBeDefined()
    expect(under.genesisKind(state)).toBe('FIRST')
  })

  test('L5479 the other export-only td fields do not make a genesis exported', () => {
    const state = first()
    Object.assign(state.td, { last_closed_epoch: '4', pending_tu_decay_rate: '0.02' })

    expect(under.genesisKind(state)).toBe('FIRST')
  })

  test('L5479 an app_state without td is a first genesis', () => {
    expect(under.genesisKind({ co: { corporations: [] } })).toBe('FIRST')
    expect(under.genesisKind({})).toBe('FIRST')
  })

  test('L5479 only the td section counts', () => {
    const state = { ...first(), ds: { network_gas_price_native: '0.5' } }

    expect(under.genesisKind(state)).toBe('FIRST')
  })
})

describe('vpr_id (L5477, D11)', () => {
  test('L5477 the vpr_id of the app_state is used whatever the chain id or the configuration', () => {
    expect(under.resolveVprId(withVpr('verana-main'), undefined, 'vna-1')).toBe('verana-main')
    expect(under.resolveVprId(withVpr('verana-main'), 'configured', 'vna-1')).toBe('verana-main')
  })

  test('L5477 an exported genesis carries the vpr_id unchanged under a new chain id', () => {
    const a = under.resolveVprId(withVpr('verana-main'), undefined, 'vna-1')
    const b = under.resolveVprId({ ...withVpr('verana-main'), td: exported().td }, undefined, 'vna-1')

    expect(b).toBe(a)
  })

  test('D11 (ruling) without vpr_id in the app_state the configured value is used', () => {
    expect(under.resolveVprId(first(), 'my-vpr', 'vna-1')).toBe('my-vpr')
  })

  test('D11 (ruling) without vpr_id and without configuration the chain id of the first segment is used', () => {
    expect(under.resolveVprId(first(), undefined, 'vna-1')).toBe('vna-1')
  })

  test('D11 (ruling) an empty configured value counts as none', () => {
    expect(under.resolveVprId(first(), '', 'vna-1')).toBe('vna-1')
  })

  test('D11 (ruling) a later segment keeps the vpr_id of the first: the first chain id is passed, not its own', () => {
    expect(under.resolveVprId(exported(), undefined, 'vna-1')).toBe('vna-1')
  })
})

describe('history_complete (L5493)', () => {
  test('L5493 an index that starts from an exported genesis without earlier history is not complete', () => {
    expect(under.historyCompleteAtFirstSync('EXPORTED')).toBe(false)
  })

  test('L5493 an index that starts from a first genesis is complete', () => {
    expect(under.historyCompleteAtFirstSync('FIRST')).toBe(true)
  })
})

describe('genesis and restarts the contract names no function for', () => {
  test.todo('L5487 step 1: continue only when initial_height > last block, genesis_time not before it, same vpr_id')
  test.todo('L5489 step 3: equal entity no item, different entity a GENESIS item, absent entity GENESIS_REMOVED')
  test.todo('L5491 step 4: a changed vid closes its row at genesis_time without a transition window')
  test.todo('L5481 entries already due at genesis time are seeded as ended with deleted_height = initial_height')
})
