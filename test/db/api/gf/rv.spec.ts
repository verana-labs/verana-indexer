import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { type GfWorld, openGfWorld } from '../../../helper/gf_world'
import { buildScenario } from './scenario'

jest.setTimeout(180000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
}, 180000)
afterAll(async () => w?.close())

const G = '/v5/governance-framework'
const INT64_MAX = '9223372036854775807'

describe('ids and versions beyond the stored range name nothing', () => {
  test.each([
    ['ecosystem_id', `${G}/check-acceptance?ecosystem_id=${INT64_MAX}&corporation_id=2`],
    ['corporation_id', `${G}/check-acceptance?ecosystem_id=1&corporation_id=${INT64_MAX}`],
  ])('GF-QRY-6 with %s at the top of the range is 404', async (_name, url) => {
    expect((await w.get(url)).status).toBe(404)
  })

  test.each([
    ['ECOSYSTEM', 'kind=ECOSYSTEM&ecosystem_id=1'],
    ['NETWORK', 'kind=NETWORK'],
  ])('GF-QRY-4 %s with a version above the int4 range is an empty page', async (_name, query) => {
    const reply = await w.get(`${G}/acceptances?${query}&version=4294967296`)
    expect(reply.status).toBe(200)
    expect(reply.json.acceptances).toEqual([])
  })
})
