import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { apiConfig } from '../../../../src/api/config'
import { createApiServer } from '../../../../src/api/server'
import { ensureBlockPartitions } from '../../../../src/core/store/partitions'
import type { ChainEvent, Handler } from '../../../../src/core/types'
import { feeRoutes } from '../../../../src/modules/de/fee_routes'
import { grantFeeAllowance, revokeFeeAllowance } from '../../../../src/modules/de/fee_rows'
import { SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { account } from '../../../unit/modules/de/helpers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

jest.setTimeout(120000)

const at = (n: number) => T0 + BigInt(n) * SEC
const GRANTEE = account(2)
const coins = (n: number) => JSON.stringify([{ denom: 'uvna', amount: String(n) }])
const de = (type: string, attrs: Record<string, string>): ChainEvent => chainEvent(type, attrs, { module: 'de' })

let t: TestDb
let close: () => Promise<void>
let base: string

const list = async (query: string, h: number) => {
  const res = await fetch(`${base}/v5/delegation/fee-grants?sort=id&${query}`, {
    headers: { 'At-Block-Height': String(h) },
  })
  // biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
  const json = (await res.json()) as any
  return res.status === 200 ? (json.fee_grants as { id: string; deleted: boolean; vs_ids: string[] }[]) : res.status
}
const shown = async (query: string, h: number) =>
  ((await list(query, h)) as { id: string; deleted: boolean; vs_ids: string[] }[]).map(
    (r) => `${r.id}${r.deleted ? ' ended' : ''} ${r.vs_ids.join(',')}`
  )

beforeAll(async () => {
  t = await openTestDb()
  const exec = async (handler: Handler, height: number, events: ChainEvent[]) =>
    t.db.transaction(async (trx) => {
      await handler(handlerCtx(t, trx, height, at(height), txBatch(null, { events }), events[0]))
      await t.items.flush(trx)
    })
  const grant = (height: number, total: string, vsId: string) =>
    exec(grantFeeAllowance, height, [
      de('grant_fee_allowance', {
        grantor_corporation_id: '7',
        grantee: GRANTEE,
        msg_types: 'MSG_TYPE_UPDATE_CORPORATION',
        spend_limit: total,
        period: '3600',
      }),
      de('set_vs_account_authorization', { vs_id: vsId, vs_account: GRANTEE }),
    ])
  const version = (row: Record<string, unknown>, from: number, to: number | null) => ({
    ...row,
    valid_from: String(from),
    valid_to: to === null ? null : String(to),
  })
  const service = (id: number, fee: string) => ({
    entry_id: String(id),
    id: String(id),
    corporation_id: '7',
    vid: `did:web:e${id}.test`,
    vs_account: GRANTEE,
    msg_types: ['MSG_TYPE_UPDATE_CORPORATION'],
    spend_limit: '[]',
    fee_spend_limit: fee,
    created: '1',
    modified: '1',
  })
  await t.db.raw(
    "UPDATE indexer_state SET vpr_id = 'vna-test', is_running = true, processed_height = 10, chain_applied_height = 10, processed_time_ns = ? WHERE id = 1",
    [at(10).toString()]
  )
  await t.db('segments').insert({ seq: 1, chain_id: 'c', kind: 'FIRST', initial_height: '1', genesis_time_ns: '1' })
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, 10, 1_000_000)
  for (let h = 1; h <= 10; h++)
    await trx('blocks').insert({ height: String(h), time_ns: at(h).toString(), hash: `h${h}`, tx_count: 0, segment: 1 })
  await trx.commit()
  await t.db('corporation_v').insert(
    version(
      {
        entry_id: '7',
        id: '7',
        policy_address: account(9),
        created: '1',
        language: 'en',
        vs_id: '26',
        active_version: 1,
        sponsor_corporation_id: null,
        accepted_ngf_version: 1,
        modified: '1',
      },
      1,
      null
    )
  )
  // entry 26 pays 100 from block 2 to 5, entry 27 pays 50 from block 4 to 7
  await t
    .db('verifiable_service_v')
    .insert([
      version(service(26, coins(100)), 2, 6),
      version(service(26, '[]'), 6, null),
      version(service(27, coins(50)), 4, 8),
      version(service(27, '[]'), 8, null),
    ])
  await grant(2, '100uvna', '26')
  await grant(4, '150uvna', '27')
  await grant(6, '50uvna', '26')
  await exec(revokeFeeAllowance, 8, [
    de('revoke_fee_allowance', { grantor_corporation_id: '7', grantee: GRANTEE }),
    de('revoke_vs_account_authorization', { vs_id: '27', vs_account: GRANTEE }),
  ])
  const api = createApiServer({
    db: t.db,
    routes: feeRoutes,
    config: apiConfig({}, { requestTimeoutMs: 5000, cors: undefined }),
  })
  base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
  close = async () => {
    await api.close()
    await t.close()
  }
}, 120000)
afterAll(async () => close?.())

describe('List Fee Grants, VS_ACCOUNT grants that have ended', () => {
  test('an ended grant lists the entries of its last live block, which add up to its spend_limit', async () => {
    expect(await shown('include_deleted=true', 10)).toEqual(['1 ended 26', '2 ended 26,27', '3 ended 27'])
    expect(await shown('include_deleted=true', 5)).toEqual(['1 ended 26', '2 26,27'])
  })

  test('a grant that was live at the requested block is shown as live there, with the entries of that block', async () => {
    expect(await shown('include_deleted=true', 3)).toEqual(['1 26'])
    expect(await shown('include_deleted=true', 7)).toEqual(['1 ended 26', '2 ended 26,27', '3 27'])
  })

  test('vs_id with include_deleted=true keeps the ended grants the entry contributed to at their last live block', async () => {
    expect(await shown('vs_id=26&include_deleted=true', 10)).toEqual(['1 ended 26', '2 ended 26,27'])
    expect(await shown('vs_id=27&include_deleted=true', 10)).toEqual(['2 ended 26,27', '3 ended 27'])
    expect(await shown('vs_id=26&include_deleted=true', 5)).toEqual(['1 ended 26', '2 26,27'])
    expect(await shown('vs_id=99&include_deleted=true', 10)).toEqual([])
  })

  test('vs_id without include_deleted keeps live grants only', async () => {
    expect(await shown('vs_id=26', 10)).toEqual([])
    expect(await shown('vs_id=26', 5)).toEqual(['2 26,27'])
    expect(await shown('vs_id=27', 7)).toEqual(['3 27'])
  })
})
