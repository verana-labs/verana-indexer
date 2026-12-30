import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { valoperOf } from '../../../../src/modules/poa/keys'
import { emptyBlocks, exportDoc, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import type { TestDb } from '../../core/harness'
import { addr, keyOf, makeApplier, openPoaDb, pubkey } from './_support'

let t: TestDb
beforeEach(async () => {
  t = await openPoaDb()
})
afterEach(async () => {
  await t.close()
})

const A1 = addr(1)
const A2 = addr(2)
const A3 = addr(3)
const at = (n: number) => T0 + BigInt(n) * SEC
const G1 = T0 - 5n * SEC
const G2 = at(60)

const staking = (...vs: { a: string; n: number; tokens?: string; jailed?: boolean }[]) => ({
  staking: {
    params: { bond_denom: 'uvna' },
    validators: vs.map((v) => ({
      operator_address: valoperOf(v.a),
      consensus_pubkey: pubkey(keyOf(v.n)),
      jailed: v.jailed ?? false,
      status: 'BOND_STATUS_BONDED',
      tokens: v.tokens ?? '1000000',
    })),
  },
  poa: { holds: [] },
})

async function firstSegment() {
  const result = await makeApplier(
    t,
    new MemorySource(genesisDoc('test-1', 1, G1, staking({ a: A1, n: 1 }, { a: A2, n: 2 })), emptyBlocks(1, 9, T0))
  ).run()
  expect(result.error).toBeNull()
}

async function restart(app: object) {
  const result = await makeApplier(
    t,
    new MemorySource(exportDoc('test-2', 10, G2, app), emptyBlocks(10, 2, at(61), 'test-2'))
  ).run()
  expect(result.error).toBeNull()
}

const genesisItems = async () =>
  (await t.db('activity_items').where({ entity_type: 'VALIDATOR', origin: 'GENESIS' }).orderBy('id')) as Record<
    string,
    unknown
  >[]
const rows = async () =>
  (await t
    .db('validator_seat_v as v')
    .join('validator_seat_keys as k', 'k.entry_id', 'v.entry_id')
    .select('v.*', 'k.key as account')
    .orderBy(['v.entry_id', 'v.valid_from'])) as Record<string, unknown>[]

describe('restart from an export (A8 A16)', () => {
  test('a seat the export carries unchanged writes nothing, one it does not carry is kept', async () => {
    await firstSegment()
    expect(await genesisItems()).toHaveLength(2)
    await restart(staking({ a: A1, n: 1 }))
    expect(await genesisItems()).toHaveLength(2)
    expect((await rows()).map((r) => [r.account, r.valid_from, r.valid_to, r.deleted, r.added_height])).toEqual([
      [A1, '1', null, false, '1'],
      [A2, '1', null, false, '1'],
    ])
  })

  test('a changed jail state is a GENESIS item and a new version; the seat keeps its own start', async () => {
    await firstSegment()
    await restart(staking({ a: A1, n: 1, jailed: true }, { a: A2, n: 2 }))
    const added = (await genesisItems()).slice(2)
    expect(added).toHaveLength(1)
    expect(added[0]).toMatchObject({ entity_key: A1, height: '10', previous: {}, network: true })
    expect((added[0].changes as Record<string, unknown>).jailed).toBe(true)
    const a1 = (await rows()).filter((r) => r.account === A1)
    expect(a1.map((r) => [r.valid_from, r.jailed, r.added_height])).toEqual([
      ['1', false, '1'],
      ['10', true, '1'],
    ])
  })

  test('a validator only the export has is seated at its initial height with its key', async () => {
    await firstSegment()
    await restart(staking({ a: A1, n: 1 }, { a: A2, n: 2 }, { a: A3, n: 3, tokens: '7' }))
    const a3 = (await rows()).find((r) => r.account === A3)
    expect(a3).toMatchObject({
      status: 'SEATED',
      added_height: '10',
      tokens: { denom: 'uvna', amount: '7' },
      consensus_address: keyOf(3).consensus,
    })
    expect(a3?.added_at).toBe(G2.toString())
    expect((await genesisItems()).slice(2).map((i) => i.entity_key)).toEqual([A3])
  })
})
