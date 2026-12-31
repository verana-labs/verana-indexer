import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M3B_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(600000)

let fx: ApiFixture

beforeAll(async () => {
  const files = [path.join(M3B_DIR, 'seg1.jsonl.gz')]
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const BIG = [
  '9007199254740991',
  '9007199254740992',
  '9223372036854775807',
  '9223372036854775808',
  '18446744073709551615',
]

describe('values above the stored range answer 404 or an empty list, never 500', () => {
  test.each(BIG)('Check Acceptance with ecosystem_id and corporation_id %s is 404', async (id) => {
    for (const q of [`ecosystem_id=${id}&corporation_id=1`, `ecosystem_id=1&corporation_id=${id}`]) {
      const reply = await fx.get(`/v5/governance-framework/check-acceptance?${q}`)
      expect([q, reply.status]).toEqual([q, 404])
    }
  })

  test.each([
    'NETWORK',
    'ECOSYSTEM',
  ])('Acceptances of kind %s with a version above 2^31-1 is an empty list', async (kind) => {
    for (const v of ['2147483648', '4294967296', ...BIG]) {
      const reply = await fx.get(
        `/v5/governance-framework/acceptances?kind=${kind}&version=${v}${kind === 'ECOSYSTEM' ? '&ecosystem_id=1' : ''}`
      )
      expect([kind, v, reply.status]).toEqual([kind, v, 200])
      expect(reply.json.acceptances).toEqual([])
    }
  })
})

describe('every numeric parameter of the gf routes at the edge of its column never answers 500', () => {
  const G = '/v5/governance-framework'
  const EDGE = ['2147483647', '2147483648', '4294967296', '9007199254740993', '9223372036854775807']

  test.each(EDGE)('value %s', async (v) => {
    const urls = [
      `${G}/get/${v}`,
      `${G}/list?ecosystem_id=${v}`,
      `${G}/list?corporation_id=${v}`,
      `${G}/acceptance?ecosystem_id=${v}&corporation_id=1`,
      `${G}/acceptance?ecosystem_id=1&corporation_id=${v}`,
      `${G}/acceptances?kind=ECOSYSTEM&ecosystem_id=${v}`,
      `${G}/acceptances?kind=ECOSYSTEM&corporation_id=${v}`,
      `${G}/acceptances?kind=ECOSYSTEM&ecosystem_id=1&version=${v}`,
      `${G}/acceptances?kind=ECOSYSTEM&ecosystem_id=1&version=${v}&history=true`,
      `${G}/acceptances?kind=NETWORK&corporation_id=${v}`,
      `${G}/acceptances?kind=NETWORK&version=${v}`,
      `${G}/acceptances?kind=NETWORK&version=${v}&history=true`,
      `${G}/check-acceptance?ecosystem_id=${v}&corporation_id=1`,
      `${G}/check-acceptance?ecosystem_id=1&corporation_id=${v}`,
    ]
    for (const url of urls) {
      const reply = await fx.get(url)
      expect([url, reply.status < 500]).toEqual([url, true])
    }
  })
})
