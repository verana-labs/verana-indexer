import { describe, expect, test } from '@jest/globals'
import type { ApiError } from '../../../src/api/framework/errors'
import { enumParser, param, parseQuery, parseUint64 } from '../../../src/api/framework/params'
import { buildRouteTable } from '../../../src/api/framework/registry'
import { defineRoute, parseRequest } from '../../../src/api/framework/route'

const base = { response: 'X', handler: () => ({}) }

const detail = (fn: () => unknown): { status: number; detail: string } => {
  try {
    fn()
  } catch (e) {
    return { status: (e as ApiError).status, detail: (e as ApiError).detail }
  }
  return { status: 0, detail: '' }
}

describe('path templates (A1)', () => {
  test('a {name} segment is accepted after a literal one and listed with its index', () => {
    const route = defineRoute({ ...base, path: '/v5/verifiable-service/get/{id}' })
    expect(route.segments).toEqual(['', 'v5', 'verifiable-service', 'get', '{id}'])
    expect(route.pathParams.map((p) => [p.name, p.index])).toEqual([['id', 4]])
  })

  test('the template must be snake_case, closed and not the first segment', () => {
    for (const path of ['/v5/{id}', '/v5/a/{Id}', '/v5/a/{id', '/v5/a/id}', '/v5/a/x{id}', '/v5/a/{}', '/v5/a/{id}/']) {
      expect(() => defineRoute({ ...base, path })).toThrow(/path/)
    }
    expect(defineRoute({ ...base, path: '/v5/a/{corporation_id}/b/{vs_id}' }).pathParams).toHaveLength(2)
  })

  test('a path parameter named twice, undeclared or also a query parameter is refused', () => {
    expect(() => defineRoute({ ...base, path: '/v5/a/{id}/b/{id}' })).toThrow(/twice/)
    expect(() => defineRoute({ ...base, path: '/v5/a/{id}', pathParams: { other: parseUint64 } })).toThrow(
      /not in the path/
    )
    expect(() => defineRoute({ ...base, path: '/v5/a/{id}', params: [param('id', parseUint64)] })).toThrow(
      /in the path/
    )
  })

  test('the segment is parsed as uint64 by default and a bad one is 400', () => {
    const route = defineRoute({ ...base, path: '/v5/a/get/{id}' })
    const parse = (value: string) => parseRequest(route, parseQuery(''), null, ['', 'v5', 'a', 'get', value]).params
    expect(parse('7')).toEqual({ id: BigInt(7) })
    for (const bad of ['0', '-1', '007', 'abc', '1.5', '18446744073709551616']) {
      expect(detail(() => parse(bad))).toMatchObject({ status: 400 })
    }
    expect(detail(() => parse('0')).detail).toMatch(/^parameter id /)
  })

  test('an identifier above 2^53 - 1 names nothing: 404, never a storage overflow', () => {
    const route = defineRoute({ ...base, path: '/v5/a/get/{id}' })
    const parse = (value: string) => parseRequest(route, parseQuery(''), null, ['', 'v5', 'a', 'get', value]).params
    expect(parse('9007199254740991')).toEqual({ id: BigInt('9007199254740991') })
    for (const big of ['9007199254740992', '9223372036854775807', '9223372036854775808', '18446744073709551615']) {
      expect(detail(() => parse(big))).toMatchObject({ status: 404 })
    }
    expect(detail(() => parse('18446744073709551616'))).toMatchObject({ status: 400 })
  })

  test('a declared parser replaces the default', () => {
    const route = defineRoute({ ...base, path: '/v5/a/{kind}', pathParams: { kind: enumParser(['x', 'y']) } })
    expect(parseRequest(route, parseQuery(''), null, ['', 'v5', 'a', 'x']).params).toEqual({ kind: 'x' })
    expect(detail(() => parseRequest(route, parseQuery(''), null, ['', 'v5', 'a', 'z'])).status).toBe(400)
  })

  test('the cursor of one path is not valid for another', () => {
    const route = defineRoute({
      ...base,
      path: '/v5/a/{id}',
      pagination: 'sort',
      page: { sortColumns: [{ name: 'weight', type: 'int8' }] },
    })
    const fingerprint = (id: string) =>
      (parseRequest(route, parseQuery(''), null, ['', 'v5', 'a', id]).page as { fingerprint: string }).fingerprint
    expect(fingerprint('1')).toBe(fingerprint('1'))
    expect(fingerprint('1')).not.toBe(fingerprint('2'))
  })
})

describe('route table', () => {
  const exact = defineRoute({ ...base, path: '/v5/a/get' })
  const byId = defineRoute({ ...base, path: '/v5/a/get/{id}' })
  const history = defineRoute({ ...base, path: '/v5/a/history/{id}' })

  test('get?vid= and get/{id} coexist', () => {
    const table = buildRouteTable([exact, byId, history])
    expect(table.size).toBe(3)
    expect(table.match('/v5/a/get')?.route).toBe(exact)
    expect(table.match('/v5/a/get/12')?.route).toBe(byId)
    expect(table.match('/v5/a/get/12')?.segments).toEqual(['', 'v5', 'a', 'get', '12'])
    expect(table.match('/v5/a/history/3')?.route).toBe(history)
  })

  test('an exact path wins over a template that also fits', () => {
    const special = defineRoute({ ...base, path: '/v5/a/get/latest' })
    const table = buildRouteTable([byId, special])
    expect(table.match('/v5/a/get/latest')?.route).toBe(special)
    expect(table.match('/v5/a/get/5')?.route).toBe(byId)
  })

  test('a template matches one non-empty segment only', () => {
    const table = buildRouteTable([byId])
    for (const path of ['/v5/a/get/', '/v5/a/get/1/2', '/v5/a/get', '/v5/a/other/1', '/v5/b/get/1']) {
      expect(table.match(path)).toBeNull()
    }
  })

  test('two templates that fit one path fail the start, two that cannot do not', () => {
    const a = defineRoute({ ...base, path: '/v5/a/{x}' })
    const b = defineRoute({ ...base, path: '/v5/a/{y}' })
    expect(() => buildRouteTable([a, b])).toThrow(/match the same paths/)
    const c = defineRoute({ ...base, path: '/v5/a/{x}/b' })
    const d = defineRoute({ ...base, path: '/v5/a/{x}/c' })
    expect(buildRouteTable([c, d]).size).toBe(2)
    expect(() => buildRouteTable([a, a])).toThrow(/defined twice/)
  })
})

describe('later parameters (A11)', () => {
  const route = defineRoute({
    ...base,
    path: '/v5/a/list',
    params: [param('q1', parseUint64)],
    later: ['trust_data', 'trust_sections'],
  })

  test('a later parameter is 400 naming it, whatever its value', () => {
    for (const q of ['trust_data=true', 'trust_data=', 'q1=1&trust_sections=x']) {
      const failure = detail(() => parseRequest(route, parseQuery(q), null))
      expect(failure.status).toBe(400)
      expect(failure.detail).toMatch(/^parameter trust_(data|sections) is not available in this version$/)
    }
  })

  test('another unknown parameter keeps its own message', () => {
    expect(detail(() => parseRequest(route, parseQuery('nope=1'), null)).detail).toMatch(/unknown parameter/)
  })

  test('a later name must be snake_case and not declared', () => {
    expect(() => defineRoute({ ...base, path: '/v5/a/list', later: ['Trust'] })).toThrow(/snake_case/)
    expect(() =>
      defineRoute({ ...base, path: '/v5/a/list', params: [param('q1', parseUint64)], later: ['q1'] })
    ).toThrow(/twice/)
  })
})
