import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import { VPR_MODULES } from '../../../../src/core/apply/event_key'
import routes from '../../../../src/modules/co/routes'

const [get, list, history] = routes

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))

describe('corporation routes', () => {
  test('the three paths and the registry objects they answer with', () => {
    expect(routes.map((r) => [r.path, r.response])).toEqual([
      ['/v5/corporation/get/{id}', 'Corporation'],
      ['/v5/corporation/list', 'ListCorporationsResponse'],
      ['/v5/corporation/history/{id}', 'HistoryEnvelope'],
    ])
    expect(VPR_MODULES.has('co')).toBe(true)
  })

  test('Q41 the path id is a positive uint64', () => {
    expect(parseRequest(get, query(''), null, ['', 'v5', 'corporation', 'get', '12']).params.id).toBe(12n)
    expect(() => parseRequest(get, query(''), null, ['', 'v5', 'corporation', 'get', '0'])).toThrow(/id/)
    expect(() => parseRequest(history, query(''), null, ['', 'v5', 'corporation', 'history', 'x'])).toThrow(/id/)
  })

  test('the trust parameters are parsed, trust_sections needs trust_data', () => {
    expect(parseRequest(list, query('trusted=true&q=ab'), null).params).toMatchObject({ trusted: true, q: 'ab' })
    expect(() => parseRequest(list, query('trust_sections=services'), null)).toThrow(/trust_data/)
    expect(parseRequest(list, query('sort=tu'), null).page).toMatchObject({ kind: 'sort' })
    expect(() => parseRequest(list, query('sort=vs_id'), null)).toThrow(/sort/)
    expect(() => parseRequest(list, query('min_accreditations=1'), null)).toThrow(/unknown parameter/)
  })

  test('the governance framework parameters are parsed', () => {
    const one = ['', 'v5', 'corporation', 'get', '1']
    expect(parseRequest(get, query(''), null, one).params.gf_data).toBe('ACTIVE_ONLY')
    expect(parseRequest(list, query(''), null).params.gf_data).toBe('NONE')
    expect(parseRequest(get, query('gf_data=ALL&preferred_language=fr'), null, one).params).toMatchObject({
      gf_data: 'ALL',
      preferred_language: 'fr',
    })
    expect(parseRequest(list, query('ngf_pending=true'), null).params.ngf_pending).toBe(true)
    expect(() => parseRequest(get, query('gf_data=SOME'), null, one)).toThrow(/gf_data/)
    expect(() => parseRequest(list, query('ngf_pending=maybe'), null)).toThrow(/ngf_pending/)
  })

  test('Q18 policy_address needs 1 to 64 entries, each a verana account', () => {
    expect(() => parseRequest(list, query('policy_address='), null)).toThrow(/policy_address/)
    expect(() => parseRequest(list, query('policy_address=cosmos1abc'), null)).toThrow(/policy_address/)
  })

  test('Q6 include_former needs vid', () => {
    expect(() => parseRequest(list, query('include_former=true'), null)).toThrow(/needs vid/)
  })

  test('Q23 entity_types names the five types', () => {
    const ok = parseRequest(history, query('entity_types=GROUP,CORPORATION'), null, [
      '',
      'v5',
      'corporation',
      'history',
      '1',
    ])
    expect(ok.params.entity_types).toEqual(['GROUP', 'CORPORATION'])
    expect(() =>
      parseRequest(history, query('entity_types=VERIFIABLE_SERVICE'), null, ['', 'v5', 'corporation', 'history', '1'])
    ).toThrow(/entity_types/)
  })
})
