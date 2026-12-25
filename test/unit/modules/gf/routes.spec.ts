import { describe, expect, test } from '@jest/globals'
import { parseRequest } from '../../../../src/api/framework/route'
import routes from '../../../../src/modules/gf/routes'

const [get, list, acceptance, acceptances, params, check] = routes

const query = (text: string): Map<string, string> =>
  new Map(text === '' ? [] : text.split('&').map((p) => p.split('=') as [string, string]))

describe('governance framework routes', () => {
  test('the six paths and the registry objects they answer with', () => {
    expect(routes.map((r) => [r.path, r.response])).toEqual([
      ['/v5/governance-framework/get/{id}', 'GovernanceFrameworkVersion'],
      ['/v5/governance-framework/list', 'GovernanceFrameworkVersion'],
      ['/v5/governance-framework/acceptance', 'EcosystemAcceptance'],
      ['/v5/governance-framework/acceptances', 'Acceptance'],
      ['/v5/governance-framework/params', 'GovernanceFrameworkParams'],
      ['/v5/governance-framework/check-acceptance', 'CheckAcceptance'],
    ])
  })

  test('Q2 the path id is a positive uint64', () => {
    const at = (id: string) => ['', 'v5', 'governance-framework', 'get', id]
    expect(parseRequest(get, query('preferred_language=fr'), null, at('7')).params).toMatchObject({
      id: 7n,
      preferred_language: 'fr',
    })
    expect(() => parseRequest(get, query(''), null, at('0'))).toThrow(/id/)
    expect(() => parseRequest(get, query(''), null, at('x'))).toThrow(/id/)
  })

  test('Q3 the list takes the subjects and active_only', () => {
    const ok = parseRequest(list, query('network=true&active_only=true&limit=5&sort=id'), null).params
    expect(ok).toMatchObject({ network: true, active_only: true })
    expect(parseRequest(list, query('ecosystem_id=3'), null).params.ecosystem_id).toBe(3n)
    expect(() => parseRequest(list, query('network=yes'), null)).toThrow(/network/)
    expect(() => parseRequest(list, query('limit=0'), null)).toThrow(/limit/)
    expect(() => parseRequest(list, query('sort=version'), null)).toThrow(/sort/)
  })

  test('AC6 both ids are required of an acceptance', () => {
    expect(() => parseRequest(acceptance, query('ecosystem_id=1'), null)).toThrow(/corporation_id/)
    expect(() => parseRequest(acceptance, query('corporation_id=1'), null)).toThrow(/ecosystem_id/)
    expect(parseRequest(acceptance, query('ecosystem_id=1&corporation_id=2'), null).params).toMatchObject({
      ecosystem_id: 1n,
      corporation_id: 2n,
    })
  })

  test('AC8 kind is required and an unknown kind is 400; pending is a boolean', () => {
    expect(() => parseRequest(acceptances, query(''), null)).toThrow(/kind/)
    expect(() => parseRequest(acceptances, query('kind=OTHER'), null)).toThrow(/kind/)
    expect(parseRequest(acceptances, query('kind=NETWORK&history=true'), null).params).toMatchObject({
      kind: 'NETWORK',
      history: true,
    })
    expect(parseRequest(acceptances, query('kind=CORPORATION&pending=true'), null).params).toMatchObject({
      kind: 'CORPORATION',
      pending: true,
    })
    expect(() => parseRequest(acceptances, query('kind=CORPORATION&pending=maybe'), null)).toThrow(/pending/)
    expect(parseRequest(acceptances, query('kind=ECOSYSTEM&ecosystem_id=1&pending=true'), null).params).toMatchObject({
      pending: true,
    })
    expect(() => parseRequest(acceptances, query('kind=ECOSYSTEM&ecosystem_id=1&pending=maybe'), null)).toThrow(
      /pending/
    )
  })

  test('the method without parameters and the check', () => {
    expect(parseRequest(params, query(''), null).params).toEqual({})
    expect(() => parseRequest(check, query('ecosystem_id=1'), null)).toThrow(/corporation_id/)
    expect(
      parseRequest(check, query('ecosystem_id=1&corporation_id=2&at=2026-01-01T00:00:00Z'), null).params
    ).toMatchObject({
      ecosystem_id: 1n,
      corporation_id: 2n,
    })
  })
})
