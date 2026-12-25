import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { materialHooks } from '../../../src/resolver/hooks'
import { ResolverRunner } from '../../../src/resolver/runner'
import { ENTITY, WORK_KIND, type WorkKind, type WorkPayload } from '../../../src/resolver/work'
import { party, publishParty } from '../../helper/resolver/party'
import { World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openTestDb>>
let world: World

beforeEach(async () => {
  t = await openTestDb()
  world = await World.start()
  await t.db.raw("UPDATE indexer_state SET vpr_id = 'vna-test' WHERE id = 1")
})
afterEach(async () => {
  await closeServers()
  await t.close()
})

const hooks = () => materialHooks({ fetch: world.fetchFn(), concurrency: 8, perHost: 4 })

async function entry(vsId: number, corporationId: number, vid: string) {
  await t.db('verifiable_service_v').insert({
    entry_id: String(vsId),
    id: String(vsId),
    valid_from: '1',
    corporation_id: String(corporationId),
    vid,
    vs_account: '',
    msg_types: [],
    fee_spend_limit: '[]',
    spend_limit: '[]',
    created: '1',
    modified: '1',
  })
  await t.db('vid_history').insert({ vs_id: String(vsId), vid, acquired_at: '2', acquired_height: '2' })
}

async function block(height: number, timeNs = 1000) {
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, height, 1_000_000)
  await trx('blocks').insert({ height: String(height), time_ns: String(timeNs), hash: 'h', tx_count: 0, segment: 1 })
  await trx.commit()
}

async function work(
  height: number,
  kind: WorkKind,
  key: string,
  entryId: number | null,
  payload: Partial<WorkPayload> = {},
  entityType: string = ENTITY.VERIFIABLE_SERVICE
) {
  await t.db('resolver_work').insert({
    height: String(height),
    kind,
    entity_type: entityType,
    entity_key: key,
    entry_id: entryId === null ? null : String(entryId),
    payload: JSON.stringify({ fetch: true, ...payload }),
  })
}

async function phase2(height: number) {
  const runner = new ResolverRunner(t.db, hooks())
  const prepared = await runner.prepare(height)
  const trx = await t.db.transaction()
  await runner.commit(trx, height, prepared)
  await trx.commit()
  return prepared
}

describe('M8 review A: proving tests', () => {
  test('the start fetch reaches a DID whose earlier fetch failed (no fetched material, IDX-VT-EVAL-11 Fetching)', async () => {
    const down = party(world, 'down.example')
    await entry(1, 1, down.did)
    await block(10)
    await block(30)
    // the first fetch fails: nothing is published at the host yet
    await work(10, WORK_KIND.FETCH_DID, '1', 1, { did: down.did })
    await phase2(10)
    const failed = await t.db('did_evaluation_v').where({ did: down.did })
    expect(failed).toHaveLength(1)
    expect(failed[0].did_document_fetched_height).toBeNull()
    // the host is back; the indexer restarts and the first block at the tip bootstraps
    publishParty(world, down, [])
    await t.db('segments').insert({ seq: 1, chain_id: 'c', kind: 'FIRST', initial_height: '1', genesis_time_ns: '1' })
    await work(30, WORK_KIND.BOOTSTRAP, '*', null, {}, ENTITY.DID)
    const prepared = await phase2(30)
    expect(prepared.fetched.dids).toContain(down.did)
  })
})
