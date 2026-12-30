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

const withVpr = (id: string) => ({ ...first(), gf: { network_governance: { vpr_id: id } } })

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

describe('vpr_id (L5749)', () => {
  test('L5749 the vpr_id of the app_state is used whatever the chain id', () => {
    expect(under.resolveVprId(withVpr('verana-main'), 'vna-1')).toBe('verana-main')
  })

  test('L5749 an exported genesis carries the vpr_id unchanged under a new chain id', () => {
    const exportedState = { ...withVpr('verana-main'), td: exported().td }

    expect(under.resolveVprId(exportedState, 'vna-2')).toBe('verana-main')
  })

  test('L5749 the vpr_id is read from gf.network_governance only', () => {
    const state = { ...first(), vpr_id: 'x', gf: { vpr_id: 'x', params: { vpr_id: 'x' } } }

    expect(under.resolveVprId(state, 'vna-1')).toBe('vna')
  })

  test.each([
    ['vna-1', 'vna'],
    ['vna-idx5-1', 'vna-idx5'],
    ['vna-12', 'vna'],
    ['vna-01', 'vna-01'],
    ['vna-0', 'vna-0'],
    ['vna', 'vna'],
  ])('a first genesis without vpr_id takes the chain id %s without its -<n> ending, as the node does', (chainId, id) => {
    expect(under.resolveVprId(first(), chainId)).toBe(id)
  })

  test('L5749 an empty vpr_id counts as none', () => {
    expect(under.resolveVprId(withVpr(''), 'vna-1')).toBe('vna')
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
  test.todo('L5759 step 1: continue only when initial_height > last block, genesis_time not before it, same vpr_id')
  test.todo('L5489 step 3: equal entity no item, different entity a GENESIS item, absent entity GENESIS_REMOVED')
  test.todo('L5491 step 4: a changed vid closes its row at genesis_time without a transition window')
  test.todo('L5481 entries already due at genesis time are seeded as ended with deleted_height = initial_height')
})
