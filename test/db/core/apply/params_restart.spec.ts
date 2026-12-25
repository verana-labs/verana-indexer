import path from 'node:path'
import { afterEach, beforeAll, beforeEach, describe, expect, test } from '@jest/globals'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import type { Registry } from '../../../../src/core/registry'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { loadM1Registry } from '../../../helper/m1_registry'
import type { TestDb } from '../harness'
import { items, makeApplier, openStepDb } from './helpers'

type AppState = { vs: { params: Record<string, string> } } & Record<string, unknown>

const G1 = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const update = {
  typeUrl: '/verana.vs.v1.MsgUpdateParams',
  value: { authority: 'verana1gov', params: { vsRegistrationDeposit: '777' }, keys: ['vs_registration_deposit'] },
  inner: null,
}

let registry: Registry
let base: AppState
let t: TestDb

beforeAll(async () => {
  registry = await loadM1Registry()
  const file = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5', 'seg2.jsonl.gz')
  base = ((await new RecordingSource(file).header()).genesis as { app_state: AppState }).app_state
})
beforeEach(async () => {
  t = await openStepDb([...registry.entities.values()].flat())
})
afterEach(async () => {
  await t.close()
})

const withDeposit = (value: string): AppState => ({
  ...base,
  vs: { ...base.vs, params: { ...base.vs.params, vs_registration_deposit: value } },
})

// Segment 1: block 2 changes vs_registration_deposit from 0 to 777, blocks 3 to 9 follow; then a restart at height 10 under
// another chain id
async function run(exported: AppState): Promise<void> {
  const first = new MemorySource(genesisDoc('test-1', 1, G1, withDeposit('0')), [
    blk(1, T0),
    blk(2, at(1), { txs: [tx([vev('update_module_parameters', { module: 'vs', msg_index: '0' })], {}, [update])] }),
    ...emptyBlocks(3, 7, at(2)),
  ])
  expect((await makeApplier(t, first, { registry }).run()).error).toBeNull()
  const second = new MemorySource(genesisDoc('test-2', 10, at(60), exported), emptyBlocks(10, 2, at(61), 'test-2'))
  expect((await makeApplier(t, second, { registry }).run()).error).toBeNull()
}

const genesisItems = async () => (await items(t.db)).filter((i) => i.origin === 'GENESIS')

describe('MODULE_PARAMS across a restart', () => {
  test('R158 A8 an export that carries the value a later update set gives no GENESIS item', async () => {
    await run(withDeposit('777'))
    const all = await genesisItems()
    const seeded = all.filter((i) => i.height === '1')
    expect(all).toHaveLength(seeded.length)
    const params = seeded.filter((i) => i.entity_type === 'MODULE_PARAMS')
    expect(params.map((i) => [i.entity_type, i.entity_key, i.height]).sort()).toEqual(
      ['ac', 'cs', 'ds', 'gf', 'td', 'vs', 'xr'].map((m) => ['MODULE_PARAMS', m, '1'])
    )
    expect(seeded.filter((i) => i.entity_type !== 'MODULE_PARAMS')).toEqual([])
    const live = await t.db('module_params_vs_v').whereNull('valid_to').first()
    expect(live.vs_registration_deposit).toBe('777')
  })

  test('R158 A5 an export with another value gives one GENESIS item with previous {}', async () => {
    await run(withDeposit('888'))
    const added = (await genesisItems()).filter((i) => i.height === '10')
    expect(added.map((i) => [i.entity_type, i.entity_key, i.previous])).toEqual([['MODULE_PARAMS', 'vs', {}]])
    expect(added[0].changes).toMatchObject({ vs_registration_deposit: '888' })
  })

  test('R158 an export that still carries the old value gives a GENESIS item for the changed param', async () => {
    await run(withDeposit('0'))
    const added = (await genesisItems()).filter((i) => i.height === '10')
    expect(added.map((i) => [i.entity_key, (i.changes as Record<string, unknown>).vs_registration_deposit])).toEqual([
      ['vs', '0'],
    ])
  })
})
