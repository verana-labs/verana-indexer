import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ProposalCache } from '../../../../src/core/apply/proposals'
import type { ChainEvent, DecodedMsg } from '../../../../src/core/types'
import { blk, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { loadBlock } from '../../../fixtures/core/batch/build'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { makeApplier, openApplierDb } from './helpers'

let t: TestDb

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const grp = (type: string, attrs: Record<string, string>): ChainEvent => ({
  type: `cosmos.group.v1.${type}`,
  attrs: Object.fromEntries(Object.entries(attrs).map(([k, v]) => [k, JSON.stringify(v)])),
  msgIndex: 0,
  mode: null,
  module: null,
  seq: 0,
})
const update: DecodedMsg = { typeUrl: '/verana.vs.v1.MsgUpdateParams', value: { authority: 'verana1gov' }, inner: null }
const submit: DecodedMsg = {
  typeUrl: '/cosmos.group.v1.MsgSubmitProposal',
  value: { group_policy_address: 'verana1p', proposers: ['verana1a'], exec: 0 },
  inner: [update],
}
const exec: DecodedMsg = {
  typeUrl: '/cosmos.group.v1.MsgExec',
  value: { proposal_id: '1', executor: 'verana1a' },
  inner: null,
}

describe('x/group proposal messages', () => {
  const blocks = [
    blk(1, T0, { txs: [tx([grp('EventSubmitProposal', { proposal_id: '1' })], {}, [submit])] }),
    blk(2, T0 + SEC, {
      txs: [
        tx(
          [
            vev('update_module_parameters', {}, 0),
            grp('EventExec', { proposal_id: '1', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' }),
            grp('EventProposalPruned', { proposal_id: '1' }),
          ],
          {},
          [exec]
        ),
      ],
    }),
  ]

  test('R31 a submitted proposal is stored, and a later execution on a cold cache reads it back', async () => {
    const doc = genesisDoc('test-1', 1, G_TIME)
    await makeApplier(t, new MemorySource(doc, blocks.slice(0, 1))).run()
    const row = await t.db('group_proposal_messages').first()
    expect(row).toMatchObject({ proposal_id: '1', submitted_height: '1', group_policy_address: 'verana1p' })
    expect(row.messages).toEqual([update])

    const result = await makeApplier(t, new MemorySource(doc, blocks), { commitBlocks: 1 }).run()
    expect(result.error).toBeNull()
    expect(control.order).toEqual(['2:PROPOSAL:0:update_module_parameters'])
  })

  test('L1199 nested submits (block 27) are all stored', async () => {
    const recorded = loadBlock('nested_submit_27')
    const doc = genesisDoc('vna-idx5-1', 27, T0 - 100n * SEC)
    const source = new MemorySource(doc, [{ ...recorded, timeNs: T0 }])
    const result = await makeApplier(t, source).run()
    expect(result.error).toBeNull()
    const rows = await t.db('group_proposal_messages').orderBy('proposal_id')
    expect(rows.map((r) => r.proposal_id)).toEqual(['2', '3'])
    expect(rows[1].messages.map((m: DecodedMsg) => m.typeUrl)).toEqual(['/verana.vs.v1.MsgUpdateParams'])
  })

  test('R48 proposals of the genesis keep their messages', async () => {
    const app = {
      group: {
        proposals: [
          {
            id: '9',
            group_policy_address: 'verana1gp',
            messages: [
              {
                '@type': '/cosmos.authz.v1beta1.MsgExec',
                grantee: 'g',
                msgs: [{ '@type': '/verana.vs.v1.MsgUpdateParams', authority: 'a' }],
              },
            ],
          },
        ],
      },
    }
    await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME, app), [blk(1, T0)])).run()
    const row = await t.db('group_proposal_messages').where('proposal_id', '9').first()
    expect(row).toMatchObject({ submitted_height: '1', group_policy_address: 'verana1gp' })
    expect(row.messages).toEqual([
      {
        typeUrl: '/cosmos.authz.v1beta1.MsgExec',
        value: { grantee: 'g', msgs: [{ '@type': '/verana.vs.v1.MsgUpdateParams', authority: 'a' }] },
        inner: [{ typeUrl: '/verana.vs.v1.MsgUpdateParams', value: { authority: 'a' }, inner: null }],
      },
    ])
  })

  test('L960 the policy of a stored proposal is read back by a cold cache', async () => {
    const doc = genesisDoc('test-1', 1, G_TIME, {
      group: { proposals: [{ id: '4', group_policy_address: 'verana1gp' }] },
    })
    await makeApplier(t, new MemorySource(doc, blocks.slice(0, 1))).run()
    const cold = new ProposalCache()
    const execBlock = blk(3, T0, {
      txs: [
        tx(
          [
            grp('EventExec', { proposal_id: '1', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' }),
            grp('EventExec', { proposal_id: '4', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' }),
          ],
          {},
          [exec]
        ),
      ],
    })
    await t.db.transaction((trx) => cold.load(trx, execBlock))

    expect(cold.lookup.proposal('1')).toEqual({ messages: [update], policy: 'verana1p' })
    expect(cold.lookup.proposal('4')).toEqual({ messages: [], policy: 'verana1gp' })
  })

  test('a genesis proposal without a policy field stores null', async () => {
    const doc = genesisDoc('test-1', 1, G_TIME, { group: { proposals: [{ id: '5' }] } })
    await makeApplier(t, new MemorySource(doc, [blk(1, T0)])).run()

    expect((await t.db('group_proposal_messages').where('proposal_id', '5').first()).group_policy_address).toBeNull()
  })
})
