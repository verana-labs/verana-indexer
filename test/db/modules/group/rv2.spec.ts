import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { A, B, handlerBlocks, P1, submit } from './handlers_scenario'
import {
  at,
  blk,
  createCorporationTx,
  member,
  openScenario,
  type Row,
  type Scenario,
  thresholdPolicy,
} from './scenario'

let s: Scenario

beforeAll(async () => {
  s = await openScenario()
  const blocks = handlerBlocks()
  const create = createCorporationTx(
    1,
    1,
    P1,
    [member(A.toUpperCase(), '1', 'a'), member(B, '1', 'b')],
    thresholdPolicy('2', 20)
  )
  await s.run([blocks[0], blk(2, at(2), { txs: [create] }), blk(3, at(3), { txs: [submit(1, A.toUpperCase())] })])
}, 120000)

afterAll(async () => {
  await s?.t.close()
})

describe('account case', () => {
  test('proposers are stored in lower case, so the proposer filter matches them', async () => {
    const row = (await s.t.db('group_proposal_v').where({ entry_id: '1' }).whereNull('valid_to').first()) as Row
    expect(row.proposers).toEqual([A])
  })

  test('the proposal item carries the proposers in lower case', async () => {
    const [item] = (await s.t
      .db('activity_items')
      .where({ entity_type: 'GROUP_PROPOSAL', entity_key: '1' })
      .orderBy('id')) as Row[]
    expect(item.changes.proposers).toEqual([A])
  })

  test('the group item carries the members in lower case', async () => {
    const [item] = (await s.t
      .db('activity_items')
      .where({ entity_type: 'GROUP', entity_key: '1' })
      .orderBy('id')) as Row[]
    expect(item.changes.members.map((m: Row) => m.address)).toEqual([A, B])
  })
})
