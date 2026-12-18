import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import { VPR_MODULES } from '../../../../src/core/apply/event_key'
import routes from '../../../../src/modules/ec/routes'

const [get, list, history] = routes

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))
const path = (method: string, id: string) => ['', 'v5', 'ecosystem', method, id]

describe('ecosystem routes', () => {
  test('the four paths and the registry objects they answer with', () => {
    expect(routes.map((r) => [r.path, r.response])).toEqual([
      ['/v5/ecosystem/get/{id}', 'Ecosystem'],
      ['/v5/ecosystem/list', 'ListEcosystemsResponse'],
      ['/v5/ecosystem/history/{id}', 'HistoryEnvelope'],
      ['/v5/ecosystem/participants', 'EcosystemParticipant'],
    ])
    expect(VPR_MODULES.has('ec')).toBe(true)
  })

  test('the path id is a positive uint64', () => {
    expect(parseRequest(get, query(''), null, path('get', '12')).params.id).toBe(12n)
    expect(() => parseRequest(get, query(''), null, path('get', '0'))).toThrow(/id/)
    expect(() => parseRequest(history, query(''), null, path('history', 'x'))).toThrow(/id/)
  })

  test('A11 a parameter of a later module is named as not available', () => {
    expect(() => parseRequest(list, query('q=a'), null)).toThrow(/q is not available/)
    expect(() => parseRequest(list, query('trusted=true'), null)).toThrow(/trusted is not available/)
  })

  test('C20 the counter bounds and sort=tu are served', () => {
    expect(
      parseRequest(list, query('min_tu=1&max_ecosystem_slash_events=2&min_participations=0'), null).params
    ).toMatchObject({
      min_tu: { scaled: 10n ** 18n },
      max_ecosystem_slash_events: 2n,
      min_participations: 0n,
    })
    expect(parseRequest(list, query('sort=-tu'), null).page).toMatchObject({ kind: 'sort' })
    expect(() => parseRequest(list, query('min_participations_issuer=1'), null)).toThrow(/unknown parameter/)
  })

  test('the governance framework parameters are parsed', () => {
    expect(parseRequest(get, query(''), null, path('get', '1')).params.gf_data).toBe('ACTIVE_ONLY')
    expect(parseRequest(list, query(''), null).params.gf_data).toBe('NONE')
    expect(parseRequest(get, query('gf_data=ALL&preferred_language=fr'), null, path('get', '1')).params).toMatchObject({
      gf_data: 'ALL',
      preferred_language: 'fr',
    })
    expect(() => parseRequest(get, query('gf_data=SOME'), null, path('get', '1'))).toThrow(/gf_data/)
  })

  test('Q9 the schema counters take zero, the filters of the page are parsed', () => {
    const ok = parseRequest(
      list,
      query('min_active_schemas=0&max_active_schemas=4&archived=true&vs_id=3&corporation_id=2'),
      null
    ).params
    expect(ok.min_active_schemas).toBe(0n)
    expect(ok.max_active_schemas).toBe(4n)
    expect(ok.archived).toBe(true)
    expect(ok.vs_id).toBe(3n)
    expect(ok.corporation_id).toBe(2n)
    expect(() => parseRequest(list, query('min_active_schemas=-1'), null)).toThrow(/min_active_schemas/)
    expect(() => parseRequest(list, query('archived=maybe'), null)).toThrow(/archived/)
  })

  test('Q6 include_former needs vid', () => {
    expect(() => parseRequest(list, query('include_former=true'), null)).toThrow(/needs vid/)
    expect(parseRequest(list, query('include_former=true&vid=did:x'), null).params.include_former).toBe(true)
  })

  test('Q12 entity_types names the three types', () => {
    const ok = parseRequest(
      history,
      query('entity_types=ECOSYSTEM,GOVERNANCE_FRAMEWORK_VERSION'),
      null,
      path('history', '1')
    )
    expect(ok.params.entity_types).toEqual(['ECOSYSTEM', 'GOVERNANCE_FRAMEWORK_VERSION'])
    expect(() => parseRequest(history, query('entity_types=GROUP'), null, path('history', '1'))).toThrow(/entity_types/)
  })
})
