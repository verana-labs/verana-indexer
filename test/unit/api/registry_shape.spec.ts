import { describe, expect, test } from '@jest/globals'
import { expectRegistryShape, loadFieldRegistry, parseFieldRegistry, shapeSchema } from '../../helper/registry_shape'

const M1B = { milestone: 'M1b' } as const

describe('registry shape helper', () => {
  test('the vendored registry has the M1b objects', () => {
    const registry = loadFieldRegistry()
    for (const name of [
      'ProblemDetails',
      'BlockHeight',
      'VsParams',
      'TdParams',
      'IndexerStatus',
      'ListIndexerEvents',
    ]) {
      expect(registry.has(name)).toBe(true)
    }
  })

  test('every field owned by M1b or earlier must be present', () => {
    const body = { type: 'about:blank', title: 'Bad Request', status: 400, detail: 'x' }
    expectRegistryShape('ProblemDetails', body, M1B)
    expect(() => expectRegistryShape('ProblemDetails', { ...body, detail: undefined }, M1B)).toThrow(/detail/)
    expect(() => expectRegistryShape('ProblemDetails', { type: 'about:blank' }, M1B)).toThrow(/required/)
  })

  test('a field of a later milestone must be absent', () => {
    const params = {
      trust_deposit_rate: '0.2',
      main_fiat_currency: 'USD',
      tu_peg_value_genesis: '1',
      tu_decay_rate: '0.1',
      epoch_length: '86400s',
      vua_reward_rate: '0',
      vna_total_supply: '1',
      network_gas_price: '1',
      max_gas_per_msg_type: [],
      pending_tu_decay_rate: null,
    }
    expectRegistryShape('TdParams', params, M1B)
    expect(() => expectRegistryShape('GovernanceFrameworkParams', { council_account: 'verana1c' }, M1B)).toThrow(
      /council_account/
    )
    const rows = parseFieldRegistry(
      'object\tfield\tkind\towner_milestone\tstatus\tspec_line\tnote\nO\ta\tstored\tM1b\tpending\t1\t\nO\tb\tstored\tM2\tpending\t1\t\n'
    )
    expectRegistryShape('O', { a: 1 }, { ...M1B, registry: rows })
    expect(() => expectRegistryShape('O', { a: 1, b: 2 }, { ...M1B, registry: rows })).toThrow(/b/)
    expectRegistryShape('O', { a: 1, b: 2 }, { milestone: 'M2', registry: rows })
  })

  test('null counts as present; a missing key does not', () => {
    const rows = parseFieldRegistry(
      'object\tfield\tkind\towner_milestone\tstatus\tspec_line\tnote\nO\ta\tderived\tM1b\tpending\t1\t\n'
    )
    expectRegistryShape('O', { a: null }, { ...M1B, registry: rows })
    expect(() => expectRegistryShape('O', {}, { ...M1B, registry: rows })).toThrow(/a/)
  })

  test('dotted fields are nested objects', () => {
    expectRegistryShape(
      'IndexerVersion',
      {
        app_version: '5.0.0',
        spec_version: '5.0.0-draft.1',
        environment: { network: { chain_id: 'c', app_name: 'veranad', node_version: '1', cosmos_sdk_version: '0.54' } },
      },
      M1B
    )
    expect(() =>
      expectRegistryShape(
        'IndexerVersion',
        { app_version: 'a', spec_version: 's', environment: { network: { chain_id: 'c' } } },
        M1B
      )
    ).toThrow(/app_name/)
  })

  test('types of fields can be checked, and unknown fields refused when closed', () => {
    const body = { type: 'about:blank', title: 'T', status: '400', detail: 'x' }
    expect(() =>
      expectRegistryShape('ProblemDetails', body, { ...M1B, types: { status: { type: 'number' } } })
    ).toThrow(/number/)
    expect(() =>
      expectRegistryShape('ProblemDetails', { ...body, status: 400, extra: 1 }, { ...M1B, closed: true })
    ).toThrow(/additional/)
  })

  test('an unknown object or milestone is an error', () => {
    expect(() => shapeSchema('Nope', M1B)).toThrow(/no object/)
    expect(() => shapeSchema('ProblemDetails', { milestone: 'M9' as never })).toThrow(/milestone/)
  })

  test('a field listed with its dotted members is an object with those members, or null', () => {
    const rows = parseFieldRegistry(
      'object\tfield\tkind\towner_milestone\tstatus\tspec_line\tnote\n' +
        ['d', 'd.x', 'd.y'].map((f) => `O\t${f}\tderived\tM1b\tpending\t1\t\n`).join('')
    )
    const opts = { ...M1B, registry: rows, closed: true }
    expectRegistryShape('O', { d: { x: 1, y: 2 } }, opts)
    expectRegistryShape('O', { d: null }, opts)
    expect(() => expectRegistryShape('O', {}, opts)).toThrow(/d/)
    expect(() => expectRegistryShape('O', { d: { x: 1 } }, opts)).toThrow(/y/)
    expect(() => expectRegistryShape('O', { d: { x: 1, y: 2, z: 3 } }, opts)).toThrow(/additional/)
  })

  test('an optional field is checked when present and not required', () => {
    const rows = parseFieldRegistry(
      'object\tfield\tkind\towner_milestone\tstatus\tspec_line\tnote\nO\ta\tstored\tM1b\tpending\t1\t\nO\tb\tstored\tM1b\tpending\t1\t\n'
    )
    const opts = { ...M1B, registry: rows, closed: true, optional: ['b'], types: { b: { type: 'string' } } }
    expectRegistryShape('O', { a: 1 }, opts)
    expectRegistryShape('O', { a: 1, b: 'x' }, opts)
    expect(() => expectRegistryShape('O', { a: 1, b: 2 }, opts)).toThrow(/b/)
    expect(() => expectRegistryShape('O', { b: 'x' }, opts)).toThrow(/a/)
  })
})
