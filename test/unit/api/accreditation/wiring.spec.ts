import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import acRoutes from '../../../../src/modules/ac/routes'
import tdRoutes from '../../../../src/modules/td/routes'

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))

const route = (routes: { path: string }[], path: string) => {
  const found = routes.find((r) => r.path === path)
  if (!found) throw new Error(`no route ${path}`)
  return found as (typeof acRoutes)[number]
}

describe('for_corporation_id on the five routes that carry it', () => {
  const cases: [string, (typeof acRoutes)[number], string[]][] = [
    ['AC-QRY-1', route(acRoutes, '/v5/accreditation/get/{id}'), ['', 'v5', 'accreditation', 'get', '1']],
    ['AC-QRY-2', route(acRoutes, '/v5/accreditation/list'), []],
    ['AC-QRY-5', route(acRoutes, '/v5/accreditation/pending/flat'), []],
    ['TD-QRY-4', route(tdRoutes, '/v5/trust-deposit/participation') as (typeof acRoutes)[number], []],
    ['TD-QRY-5', route(tdRoutes, '/v5/trust-deposit/participations') as (typeof acRoutes)[number], []],
  ]

  test.each(cases)('%s takes a uint64 and refuses anything else', (_, r, path) => {
    const base = r.path.includes('pending/flat')
      ? 'corporation_id=1&'
      : r.path.endsWith('/participation')
        ? 'vs_id=1&schema_id=1&role=ISSUER&'
        : ''
    const ok = parseRequest(r, query(`${base}for_corporation_id=7`), null, path.length > 0 ? path : undefined)
    expect(ok.params.for_corporation_id).toBe(7n)
    for (const bad of ['abc', '-1', '1.5'])
      expect(() =>
        parseRequest(r, query(`${base}for_corporation_id=${bad}`), null, path.length > 0 ? path : undefined)
      ).toThrow(/for_corporation_id/)
  })

  test('the list takes the applicant pair and the trust parameters', () => {
    const list = route(acRoutes, '/v5/accreditation/list')
    expect(parseRequest(list, query('applicant_vs_id=3&applicant_role=ISSUER'), null).params).toMatchObject({
      applicant_vs_id: 3n,
      applicant_role: 'ISSUER',
    })
    expect(parseRequest(list, query('trust_data=summary'), null).params.trust_data).toBe('summary')
  })
})
