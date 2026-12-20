import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { finalizeBody, serialize } from '../../../src/api/framework/envelope'
import type { ApiError } from '../../../src/api/framework/errors'
import type { View } from '../../../src/api/framework/height'
import { enumParser, listParser, param, parseBoolean, parseQuery, parseUint64 } from '../../../src/api/framework/params'
import { buildRouteTable, discoverRouteFiles, loadRoutes } from '../../../src/api/framework/registry'
import { defineRoute, parseRequest } from '../../../src/api/framework/route'

const handler = () => ({})
const base = { response: 'X', handler }

const status = (fn: () => unknown): number => {
  try {
    fn()
  } catch (e) {
    return (e as ApiError).status
  }
  return 0
}

const query = parseQuery

describe('route definition', () => {
  test('B1 paths are /v5 and kebab-case', () => {
    for (const path of ['/v5/trust-deposit/params', '/v5/indexer/block-height', '/v5/a']) {
      expect(defineRoute({ ...base, path }).path).toBe(path)
    }
    for (const path of [
      '/trust-deposit',
      '/v5',
      '/v5/',
      '/v5/Trust',
      '/v5/trust_deposit',
      '/v5/a//b',
      '/v4/a',
      '/v5/a-',
    ]) {
      expect(() => defineRoute({ ...base, path })).toThrow(/path/)
    }
  })

  test('parameters are snake_case and unique; pagination names are reserved', () => {
    expect(() => defineRoute({ ...base, path: '/v5/a', params: [param('minId', parseUint64)] })).toThrow(/snake_case/)
    expect(() =>
      defineRoute({ ...base, path: '/v5/a', params: [param('x', parseUint64), param('x', parseUint64)] })
    ).toThrow(/twice/)
    expect(() =>
      defineRoute({ ...base, path: '/v5/a', pagination: 'id', params: [param('limit', parseUint64)] })
    ).toThrow(/twice/)
  })

  test('rules name declared parameters', () => {
    expect(() => defineRoute({ ...base, path: '/v5/a', exclusive: [['a', 'b']] })).toThrow(/not a parameter/)
    expect(() =>
      defineRoute({ ...base, path: '/v5/a', requires: { x: ['y'] }, params: [param('x', parseUint64)] })
    ).toThrow(/not a parameter/)
  })

  test('a required parameter has no default; sort pagination needs columns', () => {
    expect(() =>
      defineRoute({ ...base, path: '/v5/a', params: [param('x', parseUint64, { required: true, default: BigInt(1) })] })
    ).toThrow(/default/)
    expect(() => defineRoute({ ...base, path: '/v5/a', pagination: 'sort' })).toThrow(/sortColumns/)
  })

  test('defaults: header taken, block_height echoed, 503 applies', () => {
    expect(defineRoute({ ...base, path: '/v5/a' })).toMatchObject({
      atBlockHeight: true,
      echoBlockHeight: true,
      whenStopped: false,
      pagination: 'none',
    })
  })
})

describe('request parameters', () => {
  const route = defineRoute({
    ...base,
    path: '/v5/a',
    params: [
      param('corporation_id', parseUint64),
      param('corporation_ids', listParser(parseUint64, { max: 64 })),
      param('vs_id', parseUint64),
      param('role', enumParser(['ISSUER', 'HOLDER']), { required: true }),
      param('network', parseBoolean, { default: false }),
      param('expand', parseBoolean),
    ],
    exclusive: [['corporation_id', 'corporation_ids']],
    requires: { expand: ['vs_id'] },
  })

  const parse = (text: string) => parseRequest(route, query(text), null).params

  test('B8 an unknown parameter is 400, with a clear name', () => {
    expect(status(() => parse('role=ISSUER&bogus=1'))).toBe(400)
    expect(status(() => parse('role=ISSUER&limit=5'))).toBe(400)
    expect(status(() => parse('role=ISSUER&sort=id'))).toBe(400)
  })

  test('B9 required missing, malformed value, exclusive together, requires missing', () => {
    expect(status(() => parse(''))).toBe(400)
    expect(status(() => parse('role=ISSUER&vs_id=abc'))).toBe(400)
    expect(status(() => parse('role=1'))).toBe(400)
    expect(status(() => parse('role=ISSUER&corporation_id=1&corporation_ids=2'))).toBe(400)
    expect(status(() => parse('role=ISSUER&expand=true'))).toBe(400)
  })

  test('B18/B42 values parse; a given empty list stays given; defaults fill in', () => {
    expect(parse('role=HOLDER&corporation_ids=')).toEqual({ role: 'HOLDER', corporation_ids: [], network: false })
    expect(parse('role=HOLDER&corporation_ids=1,2&vs_id=3&expand=true')).toEqual({
      role: 'HOLDER',
      corporation_ids: [BigInt(1), BigInt(2)],
      vs_id: BigInt(3),
      expand: true,
      network: false,
    })
  })

  test('the 64 cap is a 400', () => {
    const ids = Array.from({ length: 65 }, (_, i) => i + 1).join(',')
    expect(status(() => parse(`role=HOLDER&corporation_ids=${ids}`))).toBe(400)
  })
})

describe('serialisation', () => {
  const route = defineRoute({ ...base, path: '/v5/a' })
  const view = { height: 961 } as View

  test('B7 block_height is the response block as a decimal string, first', () => {
    const body = finalizeBody(route, { params: { a: 1 } }, view)
    expect(Object.keys(body)).toEqual(['block_height', 'params'])
    expect(body.block_height).toBe('961')
  })

  test('B7 a route can opt out', () => {
    const out = defineRoute({ ...base, path: '/v5/b', echoBlockHeight: false })
    expect(finalizeBody(out, { type: 'x' }, view)).toEqual({ type: 'x' })
  })

  test('a handler that sets block_height or returns a non-object is a bug', () => {
    expect(() => finalizeBody(route, { block_height: '1' }, view)).toThrow(/block_height/)
    expect(() => finalizeBody(route, [], view)).toThrow(/object/)
    expect(() => finalizeBody(route, null, view)).toThrow(/object/)
  })

  test('B22 bigint is a decimal string; lossy numbers and dates are refused', () => {
    expect(serialize({ a: BigInt('9223372036854775807'), b: 5, c: null })).toBe(
      '{"a":"9223372036854775807","b":5,"c":null}'
    )
    expect(() => serialize({ a: Number.NaN })).toThrow(/safe/)
    expect(() => serialize({ a: 2 ** 60 })).toThrow(/safe/)
    expect(() => serialize({ a: new Date(0) })).toThrow(/date/)
    expect(serialize({ a: 1.5 })).toBe('{"a":1.5}')
  })
})

describe('route registry', () => {
  test('a path defined twice fails', () => {
    const a = defineRoute({ ...base, path: '/v5/a' })
    expect(() => buildRouteTable([a, a])).toThrow(/defined twice/)
    expect(buildRouteTable([a, defineRoute({ ...base, path: '/v5/b' })]).size).toBe(2)
  })

  test('routes load by glob from src/api/indexer/*.route and src/modules/*/routes', async () => {
    const root = mkdtempSync(path.join(os.tmpdir(), 'routes-'))
    mkdirSync(path.join(root, 'api', 'indexer'), { recursive: true })
    mkdirSync(path.join(root, 'modules', 'vs'), { recursive: true })
    mkdirSync(path.join(root, 'modules', '_params'), { recursive: true })
    mkdirSync(path.join(root, 'modules', 'co'), { recursive: true })
    for (const f of [
      'api/indexer/status.route.ts',
      'api/indexer/_skip.route.ts',
      'api/indexer/helper.ts',
      'modules/vs/routes.ts',
      'modules/_params/routes.ts',
      'modules/co/index.ts',
    ]) {
      writeFileSync(path.join(root, f), '')
    }
    const files = discoverRouteFiles({ root, ext: '.ts' }).map((f) => path.relative(root, f))
    expect(files).toEqual(['api/indexer/status.route.ts', 'modules/vs/routes.ts'])

    const a = defineRoute({ ...base, path: '/v5/indexer/status' })
    const b = defineRoute({ ...base, path: '/v5/vs/params' })
    const c = defineRoute({ ...base, path: '/v5/vs/other' })
    const loaded = await loadRoutes({ root, ext: '.ts' }, async (file) => ({
      default: file.endsWith('status.route.ts') ? a : [b, c],
    }))
    expect(loaded.map((r) => r.path)).toEqual(['/v5/indexer/status', '/v5/vs/params', '/v5/vs/other'])
    await expect(loadRoutes({ root, ext: '.ts' }, async () => ({ default: a }))).rejects.toThrow(/defined twice/)
    await expect(loadRoutes({ root, ext: '.ts' }, async () => ({}))).rejects.toThrow(/no default export/)
  })

  test('the real tree loads and every response names an object of the registry', async () => {
    const { loadFieldRegistry } = await import('../../helper/registry_shape')
    const registry = loadFieldRegistry()
    const routes = await loadRoutes()
    for (const r of routes) if (r.response !== null) expect(registry.has(r.response)).toBe(true)
  })
})

describe('POST parameters', () => {
  const route = defineRoute({
    ...base,
    path: '/v5/x/y',
    methods: ['GET', 'POST'],
    params: [
      param('ids', listParser(parseUint64)),
      param(
        'names',
        listParser((raw: string) => raw, { max: 2 })
      ),
      param('flag', parseBoolean),
      param('n', parseUint64),
    ],
  })
  const parse = (q: string, body: Record<string, unknown> | null) =>
    parseRequest(route, query(q), null, route.segments, body)

  test('a route is GET only unless it names POST', () => {
    expect(defineRoute({ ...base, path: '/v5/x/z' }).methods).toEqual(['GET'])
    expect(route.methods).toEqual(['GET', 'POST'])
    expect(() => defineRoute({ ...base, path: '/v5/x/w', methods: [] })).toThrow(/no method/)
  })

  test('lists are arrays, scalars their text, and a member holding a comma is one entry', () => {
    const { params } = parse('', { ids: ['1', 2], names: ['a,b', 'c'], flag: true, n: '7' })
    expect(params.ids).toEqual([BigInt(1), BigInt(2)])
    expect(params.names).toEqual(['a,b', 'c'])
    expect(params.flag).toBe(true)
    expect(params.n).toBe(BigInt(7))
    expect(parse('', { ids: [] }).params.ids).toEqual([])
  })

  test('the query and the body together; a name in both, an unknown or a mistyped member is 400', () => {
    expect(parse('flag=true', { n: 3 }).params).toMatchObject({ flag: true, n: BigInt(3) })
    expect(status(() => parse('n=1', { n: 3 }))).toBe(400)
    expect(status(() => parse('', { bogus: 1 }))).toBe(400)
    expect(status(() => parse('', { ids: 'x' }))).toBe(400)
    expect(status(() => parse('', { ids: [{}] }))).toBe(400)
    expect(status(() => parse('', { names: ['a', 'b', 'c'] }))).toBe(400)
    expect(status(() => parse('', { n: null }))).toBe(400)
    expect(status(() => parse('', { flag: [true] }))).toBe(400)
  })
})
