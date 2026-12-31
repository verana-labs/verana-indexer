import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { recordEnvelopes } from '../../../src/resolver/stream'
import { openTestDb } from '../core/harness'

// The envelopes of a block are compared with the block before even when that one is not processed yet

let t: Awaited<ReturnType<typeof openTestDb>>

const SEC = 1_000_000_000
const timeOf = (h: number): string => String(1_700_000_000 * SEC + h * 6 * SEC)

beforeEach(async () => {
  t = await openTestDb()
  await t.db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', processed_height = 5, chain_applied_height = 10 WHERE id = 1"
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

describe('stream envelopes of unprocessed blocks', () => {
  test('a block that changes nothing for an entry records no service change although the block before is unprocessed', async () => {
    await t.db('verifiable_service_v').insert({
      entry_id: '1',
      id: '1',
      valid_from: '1',
      corporation_id: '1',
      vid: 'did:web:a.test',
      vs_account: '',
      msg_types: [],
      spend_limit: '[]',
      fee_spend_limit: '[]',
      created: '1',
      modified: '1',
    })
    await t.db('vid_history').insert({ vs_id: '1', vid: 'did:web:a.test', acquired_at: '1', acquired_height: '1' })
    await t.db('activity_items').insert({
      id: '1',
      height: '10',
      time_ns: timeOf(10),
      origin: 'TX',
      tx_hash: '1'.padStart(64, '0'),
      msg_index: 0,
      event_module: 'vs',
      event_type: 'update_verifiable_service',
      attributes: JSON.stringify({ vs_id: '1' }),
      entity_type: 'VERIFIABLE_SERVICE',
      entity_key: '1',
      vs_ids: '{1}',
      corporation_ids: '{}',
    })
    const trx = await t.db.transaction()
    const out = await recordEnvelopes(trx, 10, [])
    await trx.rollback()
    expect(out.pairs.filter((p) => p.bits.service)).toEqual([])
  })
})
