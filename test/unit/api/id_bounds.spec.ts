import { describe, expect, test } from '@jest/globals'
import type { ApiError } from '../../../src/api/framework/errors'
import { param, parseQuery, parseUint64, parseUint64OrZero, stringParser } from '../../../src/api/framework/params'
import { defineRoute, parseRequest } from '../../../src/api/framework/route'

const base = { response: 'X', handler: () => ({}) }
const INT64_MAX = BigInt('9223372036854775807')

const fails = (fn: () => unknown): number => {
  try {
    fn()
  } catch (e) {
    return (e as ApiError).status
  }
  return 0
}

describe('identifiers above the stored range', () => {
  const route = defineRoute({
    ...base,
    path: '/v5/a/list/{id}',
    pagination: 'id',
    params: [
      param('vs_id', parseUint64),
      param('min_active_schemas', parseUint64OrZero),
      param('vid', stringParser(64)),
    ],
  })
  const parse = (id: string, query: string) =>
    parseRequest(route, parseQuery(query), null, ['', 'v5', 'a', 'list', id]).params

  test('a path id above 2^53-1 is 404, up to 2^64-1', () => {
    expect(fails(() => parse('9007199254740991', ''))).toBe(0)
    for (const id of ['9007199254740992', '9223372036854775807', '9223372036854775808', '18446744073709551615'])
      expect(fails(() => parse(id, ''))).toBe(404)
    expect(fails(() => parse('18446744073709551616', ''))).toBe(400)
  })

  test('a filter or bound above int64 is the top of the range, so it matches no row', () => {
    for (const big of ['9223372036854775808', '18446744073709551615']) {
      const params = parse('1', `vs_id=${big}&min_active_schemas=${big}&max_id=${big}&min_id=${big}`)
      expect(params.vs_id).toBe(INT64_MAX)
      expect(params.min_active_schemas).toBe(INT64_MAX)
      expect(params.max_id).toBe(INT64_MAX)
      expect(params.min_id).toBe(INT64_MAX)
    }
    expect(parse('1', 'vs_id=9223372036854775807').vs_id).toBe(INT64_MAX)
    expect(parse('1', 'vs_id=5').vs_id).toBe(BigInt(5))
  })

  test('a query value of another parser is not clamped', () => {
    const other = defineRoute({
      ...base,
      path: '/v5/b/list',
      params: [param('amount', (raw: string) => BigInt(raw))],
    })
    const big = '115792089237316195423570985008687907853269984665640564039457584007913129639935'
    expect(parseRequest(other, parseQuery(`amount=${big}`), null).params.amount).toBe(BigInt(big))
  })

  test('above 2^64-1 is still 400', () => {
    expect(fails(() => parse('1', 'vs_id=18446744073709551616'))).toBe(400)
  })
})
