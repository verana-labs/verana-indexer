import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M4_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(600000)

let fx: ApiFixture

beforeAll(async () => {
  const files = [path.join(M4_DIR, 'seg1.jsonl.gz')]
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

type Row = {
  id: string
  kind: string
  grantor_corporation_id: string
  grantee: string
  deleted: boolean
  vs_ids: string[]
}

const rowsOf = async (): Promise<Row[]> => {
  const res = await fx.get('/v5/delegation/fee-grants?limit=1024&include_deleted=true&kind=VS_ACCOUNT')
  expect(res.status).toBe(200)
  return res.json.fee_grants
}

describe('FG vs_ids of a VS_ACCOUNT row', () => {
  test('a deleted row lists the grantor entries whose vs_account is the grantee and whose fee_spend_limit is not empty', async () => {
    const [live] = await rowsOf()
    expect(live.deleted).toBe(false)
    expect(live.vs_ids.length).toBeGreaterThan(0)
    await fx.t.db('fee_grant_v').where({ kind: 'VS_ACCOUNT' }).update({ deleted: true, end_reason: 'REPLACED' })
    const [deleted] = await rowsOf()
    expect(deleted.deleted).toBe(true)
    expect(deleted.vs_ids).toEqual(live.vs_ids)
  })

  test('it is [] when no entry of the grantor holds the grantee with a fee limit', async () => {
    await fx.t.db('verifiable_service_v').update({ fee_spend_limit: '[]' })
    const [row] = await rowsOf()
    expect(row.vs_ids).toEqual([])
  })
})
