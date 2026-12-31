import { afterEach, beforeEach, expect, test } from '@jest/globals'
import { setPolicy } from '../../../../src/core/store/policy_map'
import type { DecodedMsg } from '../../../../src/core/types'
import { blk, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { items, makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const POLICY = 'verana1policy'
const msg = (value: Record<string, unknown>): DecodedMsg => ({
  typeUrl: '/verana.vs.v1.MsgUpdateVerifiableService',
  value,
  inner: null,
})

test('the applier gives items the corporation of a policy signer from the policy map, at the height of the block', async () => {
  await t.db.transaction((trx) => setPolicy(trx, { policyAddress: POLICY, groupId: 5, corporationId: 4, height: 2 }))
  const blocks = [
    blk(1, T0, { txs: [tx([vev('fx_create', { id: '1', name: 'a' })], {}, [msg({ signer: POLICY })])] }),
    blk(2, T0 + SEC, { txs: [tx([vev('fx_create', { id: '2', name: 'b' })], {}, [msg({ signer: POLICY })])] }),
    blk(3, T0 + 2n * SEC, {
      txs: [
        tx([vev('fx_create', { id: '3', name: 'c' })], {}, [msg({ corporation: POLICY, signer: 'verana1delegate' })]),
      ],
    }),
    blk(4, T0 + 3n * SEC, {
      txs: [tx([vev('fx_create', { id: '4', name: 'd' })], {}, [msg({ signer: 'verana1other' })])],
    }),
  ]
  const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, T0 - 5n * SEC), blocks)).run()
  expect(result.error).toBeNull()
  expect((await items(t.db)).map((i) => [i.height, i.corporation_id])).toEqual([
    ['1', null],
    ['2', '4'],
    ['3', '4'],
    ['4', null],
  ])
})
