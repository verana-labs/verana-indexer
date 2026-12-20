import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { recordEnvelopes } from '../../../src/resolver/stream'
import { openTestDb } from '../core/harness'

// The recorder over the versioned tables: the envelopes a block writes, read back with the corporation bits expanded

let t: Awaited<ReturnType<typeof openTestDb>>

const SEC = 1_000_000_000
const timeOf = (h: number): string => String(1_700_000_000 * SEC + h * 6 * SEC)

beforeEach(async () => {
  t = await openTestDb()
  await t.db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', processed_height = 9, chain_applied_height = 10 WHERE id = 1"
  )
  await t.db('segments').insert({ seq: 1, chain_id: 'c', kind: 'FIRST', initial_height: '1', genesis_time_ns: '1' })
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, 10, 1_000_000)
  for (const h of [9, 10]) {
    await trx('blocks').insert({ height: String(h), time_ns: timeOf(h), hash: `h${h}`, tx_count: 0, segment: 1 })
  }
  await trx.commit()
})
afterEach(async () => {
  await t.close()
})

const corporation = (id: number, vsId: number, over: Record<string, unknown> = {}) => ({
  entry_id: String(id),
  id: String(id),
  policy_address: `verana1p${id}`,
  created: '1',
  language: 'en',
  vs_id: String(vsId),
  active_version: 1,
  sponsor_corporation_id: null,
  accepted_ngf_version: 1,
  modified: '1',
  ...over,
})

const service = (id: number, corporationId: number, vid: string, over: Record<string, unknown> = {}) => ({
  entry_id: String(id),
  id: String(id),
  corporation_id: String(corporationId),
  vid,
  vs_account: '',
  msg_types: [],
  spend_limit: '[]',
  fee_spend_limit: '[]',
  created: '1',
  modified: '1',
  ...over,
})

// A version row valid from `from` until `to` (null: current)
const version = (row: Record<string, unknown>, from: number, to: number | null) => ({
  ...row,
  valid_from: String(from),
  valid_to: to === null ? null : String(to),
})

let itemId = 0
async function event(
  height: number,
  module: string,
  type: string,
  attrs: Record<string, string>,
  routing: { vsIds?: number[]; corporationIds?: number[] } = {}
) {
  itemId++
  await t.db('activity_items').insert({
    id: String(itemId),
    height: String(height),
    time_ns: timeOf(height),
    origin: 'TX',
    tx_hash: itemId.toString(16).toUpperCase().padStart(64, '0'),
    msg_index: 0,
    event_module: module,
    event_type: type,
    attributes: JSON.stringify(attrs),
    entity_type: 'VERIFIABLE_SERVICE',
    entity_key: attrs.vs_id ?? '0',
    vs_ids: `{${(routing.vsIds ?? []).join(',')}}`,
    corporation_ids: `{${(routing.corporationIds ?? []).join(',')}}`,
  })
}

async function world() {
  await t
    .db('corporation_v')
    .insert([
      version(corporation(1, 1), 1, null),
      version(corporation(2, 2), 1, 10),
      version(corporation(2, 2, { sponsor_corporation_id: '1', modified: '10' }), 10, null),
    ])
  await t.db('verifiable_service_v').insert([
    version(service(1, 1, 'did:web:eco.test'), 1, null),
    version(service(2, 2, 'did:web:a.test'), 1, 10),
    version(
      service(2, 2, 'did:web:a.test', {
        vs_account: 'verana1newaccount',
        msg_types: ['MSG_TYPE_DELEGATE_ACCOUNT_AUTHZ'],
        period: '3600',
      }),
      10,
      null
    ),
    version(service(3, 2, 'did:web:b.test'), 1, null),
  ])
  await t.db('vid_history').insert([
    { vs_id: '1', vid: 'did:web:eco.test', acquired_at: '1', acquired_height: '1' },
    { vs_id: '2', vid: 'did:web:a.test', acquired_at: '1', acquired_height: '1' },
    { vs_id: '3', vid: 'did:web:b.test', acquired_at: '1', acquired_height: '1' },
  ])
  await t
    .db('entity_metric_changes')
    .insert({ kind: 'VERIFIABLE_SERVICE', id: '2', metric: 'issued', height: '10', value: '1' })
}

async function record(fetches: string[] = []) {
  const trx = await t.db.transaction()
  try {
    const out = await recordEnvelopes(trx, 10, fetches)
    await trx.commit()
    return out
  } catch (error) {
    await trx.rollback()
    throw error
  }
}

describe('M8 review A: recorder', () => {
  test('a string registered by another entry while it is a former identifier sets identifiers on the former holder', async () => {
    await world()
    // entry 3 rotated away from b.test at block 9, window open until block 50
    await t.db('verifiable_service_v').where({ entry_id: '3' }).update({ valid_to: '9' })
    await t.db('verifiable_service_v').insert(version(service(3, 2, 'did:web:b2.test'), 9, null))
    await t
      .db('vid_history')
      .where({ vs_id: '3' })
      .update({ replaced_at: timeOf(9), replaced_height: '9', transition_until: timeOf(50) })
    await t
      .db('vid_history')
      .insert({ vs_id: '3', vid: 'did:web:b2.test', acquired_at: timeOf(9), acquired_height: '9' })
    // entry 4 registers the same string at block 10
    await t.db('verifiable_service_v').insert(version(service(4, 2, 'did:web:b.test'), 10, null))
    await t
      .db('vid_history')
      .insert({ vs_id: '4', vid: 'did:web:b.test', acquired_at: timeOf(10), acquired_height: '10' })
    await event(10, 'vs', 'register_verifiable_service', { vs_id: '4', vid: 'did:web:b.test' })
    const out = await record()
    const keys = out.pairs.filter((p) => p.bits.identifiers).map((p) => `${p.vsId}|${p.did}`)
    expect(keys).toEqual(['3|did:web:b.test', '4|did:web:b.test'])
  })
})
