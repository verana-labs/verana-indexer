import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { describe, expect, jest, test } from '@jest/globals'
import { genesisKind } from '../../../../src/core/genesis/kind'
import { loadGenesis, parseGenesis } from '../../../../src/core/genesis/loader'
import { continuityFailures } from '../../../../src/core/genesis/restart'
import { collectRecords, genesisMsg, sameState, unseededKeys } from '../../../../src/core/genesis/seed'
import { resolveVprId, vprIdFromChainId, vprIdOfAppState } from '../../../../src/core/genesis/vpr_id'
import { NUMERIC_ENTITY } from '../../../fixtures/entities'

describe('genesis kind', () => {
  test('R150 exported when td carries network_gas_price_native', () => {
    expect(genesisKind({ td: { network_gas_price_native: '0.25' } })).toBe('EXPORTED')
    expect(genesisKind({ td: { params: {} } })).toBe('FIRST')
    expect(genesisKind({ td: { network_gas_price_native: null } })).toBe('FIRST')
    expect(genesisKind({})).toBe('FIRST')
    expect(genesisKind(undefined)).toBe('FIRST')
  })
})

describe('vpr_id', () => {
  const gf = (id: unknown) => ({ gf: { network_governance: { vpr_id: id } } })

  test('L5749 the app_state value is used whatever the chain id', () => {
    expect(resolveVprId(gf('verana-main'), 'vna-1')).toBe('verana-main')
  })

  test('L5749 it is read from gf.network_governance only', () => {
    expect(vprIdOfAppState(gf('n'))).toBe('n')
    expect(vprIdOfAppState({ vpr_id: 'a', global_variables: { vpr_id: 'g' } })).toBeNull()
    expect(vprIdOfAppState(gf(''))).toBeNull()
    expect(vprIdOfAppState({ gf: {} })).toBeNull()
  })

  test.each([
    ['vna-testnet-1', 'vna-testnet'],
    ['x-12', 'x'],
    ['x-01', 'x-01'],
    ['x-0', 'x-0'],
    ['x', 'x'],
    ['a-1-2', 'a-1'],
  ])('a first genesis without vpr_id derives it as the node does: %s', (chainId, expected) => {
    expect(vprIdFromChainId(chainId)).toBe(expected)
    expect(resolveVprId(gf(''), chainId)).toBe(expected)
  })
})

describe('loader', () => {
  const doc = { chain_id: 'c-1', genesis_time: '2026-12-15T19:46:45.832987Z', initial_height: '919', app_state: {} }

  test('R149 parses chain id, height and time to nanoseconds', () => {
    const g = parseGenesis(doc)
    expect(g).toMatchObject({ chainId: 'c-1', initialHeight: 919, kind: 'FIRST' })
    expect(g.genesisTimeNs).toBe(
      BigInt(Date.UTC(2026, 11, 15, 19, 46, 45) / 1000) * BigInt(1_000_000_000) + BigInt(832987000)
    )
    expect(g.hash).toMatch(/^[0-9a-f]{64}$/)
  })

  test('an initial height of 0 or none is 1', () => {
    expect(parseGenesis({ ...doc, initial_height: '0' }).initialHeight).toBe(1)
    expect(parseGenesis({ ...doc, initial_height: '' }).initialHeight).toBe(1)
  })

  test('a configured file replaces the node', async () => {
    const dir = mkdtempSync(path.join(tmpdir(), 'gen-'))
    const file = path.join(dir, 'genesis.json')
    writeFileSync(file, JSON.stringify({ genesis: doc }))
    const node = { genesis: async () => ({ ...doc, chain_id: 'node' }) } as never
    expect((await loadGenesis(node, file)).chain_id).toBe('c-1')
    expect((await loadGenesis(node)).chain_id).toBe('node')
  })
})

describe('restart step 1', () => {
  const base = {
    lastHeight: 10,
    lastTimeNs: BigInt(100),
    initialHeight: 11,
    genesisTimeNs: BigInt(100),
    vprId: 'v',
    storedVprId: 'v',
  }

  test('L5487 continues when height is above, time is not before and vpr_id matches', () => {
    expect(continuityFailures(base)).toEqual([])
  })

  test('each failed check is named', () => {
    expect(continuityFailures({ ...base, initialHeight: 10 })).toHaveLength(1)
    expect(continuityFailures({ ...base, genesisTimeNs: BigInt(99) })).toHaveLength(1)
    expect(continuityFailures({ ...base, vprId: 'w' })).toHaveLength(1)
    expect(continuityFailures({ ...base, initialHeight: 5, genesisTimeNs: BigInt(1), vprId: 'w' })).toHaveLength(3)
  })
})

describe('seed helpers', () => {
  test('A8 equality compares the encoded value of the fields the record names', () => {
    const current = { name: 'a', amount: BigInt(5), vs_id: null }
    expect(sameState(NUMERIC_ENTITY, current, { name: 'a', amount: '5' })).toBe(true)
    expect(sameState(NUMERIC_ENTITY, current, { name: 'b' })).toBe(false)
    expect(sameState(NUMERIC_ENTITY, current, { vs_id: null })).toBe(true)
    expect(sameState(NUMERIC_ENTITY, current, { vs_id: 3 })).toBe(false)
  })

  test('a genesis proposal message becomes the decoder shape, nested ones included', () => {
    const m = genesisMsg({
      '@type': '/cosmos.group.v1.MsgSubmitProposal',
      messages: [{ '@type': '/verana.vs.v1.MsgUpdateParams', authority: 'a' }],
    })
    expect(m.typeUrl).toBe('/cosmos.group.v1.MsgSubmitProposal')
    expect(m.inner).toEqual([{ typeUrl: '/verana.vs.v1.MsgUpdateParams', value: { authority: 'a' }, inner: null }])
  })
})

describe('unseeded genesis keys', () => {
  const registry = { seedOrder: [{ name: 'co' }, { name: 'gf' }] } as never
  const appState = { co: {}, gf: {}, vpr_id: 'v', staking: {}, bank: {} }

  test('lists the keys no module seeds, sorted, without the ones the core reads', () => {
    expect(unseededKeys(appState, registry)).toEqual(['bank', 'staking'])
    expect(unseededKeys(undefined, registry)).toEqual([])
    expect(unseededKeys({ co: {} }, registry)).toEqual([])
  })

  test('one warning per seeding with the keys, none when all are seeded', async () => {
    const warn = jest.fn()
    const env = (state: unknown) =>
      ({
        registry: {
          seedOrder: [
            { name: 'co', seed: async () => [] },
            { name: 'gf', seed: async () => [] },
          ],
        },
        ctx: { log: { warn } },
        genesis: {},
        appState: state,
      }) as never
    await collectRecords(env(appState))
    expect(warn).toHaveBeenCalledTimes(1)
    expect(warn.mock.calls[0][0]).toContain('bank, staking')
    expect(warn.mock.calls[0][1]).toEqual({ keys: ['bank', 'staking'] })
    warn.mockClear()
    await collectRecords(env({ vpr_id: 'v' }))
    expect(warn).not.toHaveBeenCalled()
  })
})
