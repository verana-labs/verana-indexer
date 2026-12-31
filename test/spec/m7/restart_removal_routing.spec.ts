// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON
// L1403, L5227, L5232: the GENESIS_REMOVED item of an accreditation links the entries it removed
import path from 'node:path'
import { M7_DIR } from '../../helper/recordings'
import { type Api, dbName, startApi, syncRecording } from '../m1b/_harness'
import { get } from '../m1b/_http'

jest.setTimeout(600_000)
const DB = dbName('restart_removal')
let api: Api
beforeAll(async () => {
  await syncRecording(DB, path.join(M7_DIR, 'seg1.jsonl.gz'))
  await syncRecording(DB, path.join(M7_DIR, 'seg2.jsonl.gz'))
  api = await startApi(DB)
})
afterAll(async () => api?.close())

describe('restart removal of an accreditation is linked to its entries', () => {
  it('the item of accreditation 21 (vs 28, validator 19 at vs 25) carries both entries and is not a network event', async () => {
    const r = await get(api, '/v5/indexer/events?after_block_height=398&limit=1024')
    const item = r.json.events.find(
      (e: any) => e.entity_type === 'ACCREDITATION' && e.entity_key === '21' && e.origin === 'GENESIS'
    )
    expect(item.changes.end_reason).toBe('GENESIS_REMOVED')
    expect(item.vs_ids).toEqual(['25', '28'])
    const owners = []
    for (const id of ['25', '28']) {
      const vs = await get(api, `/v5/verifiable-service/get/${id}`)
      owners.push(String(vs.json.verifiable_service.corporation_id))
    }
    expect(item.corporation_ids).toEqual(owners.sort((a, b) => Number(a) - Number(b)))
    expect(item.network).toBe(false)
  })

  it('a feed filtered on vs_ids=28 returns the removal', async () => {
    const r = await get(api, '/v5/indexer/events?vs_ids=28&after_block_height=398&limit=1024')
    const keys = r.json.events.filter((e: any) => e.entity_type === 'ACCREDITATION').map((e: any) => e.entity_key)
    expect(keys).toContain('21')
  })

  it('a network-only feed does not return it', async () => {
    const r = await get(api, '/v5/indexer/events?network=true&after_block_height=398&limit=1024')
    const keys = r.json.events.filter((e: any) => e.entity_type === 'ACCREDITATION').map((e: any) => e.entity_key)
    expect(keys).not.toContain('21')
  })
})
