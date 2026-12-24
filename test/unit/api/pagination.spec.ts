import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import knexFactory from 'knex'
import type { ApiError } from '../../../src/api/framework/errors'
import type { View } from '../../../src/api/framework/height'
import {
  type AfterIdPage,
  applyAfterIdPage,
  applyIdPage,
  applySortPage,
  atHeight,
  decodeCursor,
  encodeCursor,
  fingerprintOf,
  finishSortPage,
  type IdPage,
  type SortPage,
  upToHeight,
} from '../../../src/api/framework/pagination'
import { parseQuery } from '../../../src/api/framework/params'
import { defineRoute, parseRequest } from '../../../src/api/framework/route'

const k = knexFactory({ client: 'pg' })
const handler = () => ({})
const query = parseQuery

const status = (fn: () => unknown): number => {
  try {
    fn()
  } catch (e) {
    return (e as ApiError).status
  }
  return 0
}

const idRoute = defineRoute({ path: '/v5/items', response: 'X', handler, pagination: 'id' })
const noSortRoute = defineRoute({
  path: '/v5/changes',
  response: 'X',
  handler,
  pagination: 'id',
  page: { sort: false, order: 'asc' },
})
const ownRange = defineRoute({
  path: '/v5/own',
  response: 'X',
  handler,
  pagination: 'id',
  page: { limit: { min: 1, max: 10, default: 3 } },
})
const sortRoute = defineRoute({
  path: '/v5/ranked',
  response: 'X',
  handler,
  pagination: 'sort',
  page: {
    sortColumns: [
      { name: 'tu', type: 'numeric', column: 'v.tu' },
      { name: 'height', type: 'int8' },
    ],
  },
})
const afterRoute = defineRoute({
  path: '/v5/events',
  response: 'X',
  handler,
  pagination: 'after-id',
  page: { limit: { min: 1, max: 1024, default: 100 } },
})

const idPage = (route = idRoute, text = '') => parseRequest(route, query(text), null).page as IdPage
const sortPage = (text = '', header: string | null = null) =>
  parseRequest(sortRoute, query(text), header).page as SortPage

describe('id pagination', () => {
  test('P1/P2/P6 defaults: newest first, limit 64', () => {
    expect(idPage()).toMatchObject({ kind: 'id', limit: 64, descending: true, minId: null, maxId: null, empty: false })
  })

  test('P2 limit range 1..1024, a method may state its own', () => {
    expect(idPage(idRoute, 'limit=1024').limit).toBe(1024)
    for (const bad of ['limit=0', 'limit=1025', 'limit=x', 'limit='])
      expect(status(() => idPage(idRoute, bad))).toBe(400)
    expect(idPage(ownRange).limit).toBe(3)
    expect(status(() => idPage(ownRange, 'limit=11'))).toBe(400)
  })

  test('P6 sort accepts id, +id (encoded) and -id; anything else is 400', () => {
    expect(idPage(idRoute, 'sort=id').descending).toBe(false)
    expect(idPage(idRoute, 'sort=%2Bid').descending).toBe(false)
    expect(idPage(idRoute, 'sort=-id').descending).toBe(true)
    for (const bad of ['sort=name', 'sort=ID', 'sort=%2B%2Bid', 'sort=id,-id', 'sort=', 'sort=+id']) {
      expect(status(() => idPage(idRoute, bad))).toBe(400)
    }
  })

  test('P3 min_id and max_id are uint64 strings', () => {
    expect(idPage(idRoute, 'min_id=5&max_id=9')).toMatchObject({ minId: BigInt(5), maxId: BigInt(9), empty: false })
    expect(idPage(idRoute, 'min_id=0')).toMatchObject({ minId: BigInt(0), empty: false })
    for (const bad of ['min_id=-1', 'max_id=abc', 'min_id=01', 'max_id=1.5'])
      expect(status(() => idPage(idRoute, bad))).toBe(400)
  })

  test('a max_id not above min_id is an empty page, not an error', () => {
    expect(idPage(idRoute, 'min_id=9&max_id=5').empty).toBe(true)
    expect(idPage(idRoute, 'min_id=9&max_id=9').empty).toBe(true)
  })

  test('P8 List Changes order is fixed: sort is an unknown parameter, ascending', () => {
    expect(idPage(noSortRoute).descending).toBe(false)
    expect(status(() => idPage(noSortRoute, 'sort=id'))).toBe(400)
    expect(status(() => idPage(noSortRoute, 'cursor=x'))).toBe(400)
  })

  test('P7 an id route has no cursor and no column sort', () => {
    expect(status(() => idPage(idRoute, 'cursor=x'))).toBe(400)
    expect(status(() => idPage(idRoute, 'sort=tu'))).toBe(400)
  })
})

describe('id range SQL', () => {
  test('P3 min inclusive, max exclusive, ordered, limited', () => {
    const sql = applyIdPage(k('t'), idPage(idRoute, 'min_id=5&max_id=9&limit=3'), 'id').toSQL()
    expect(sql.sql).toBe('select * from "t" where "id" >= ? and "id" < ? order by "id" desc limit ?')
    expect(sql.bindings).toEqual(['5', '9', 3])
  })

  test('ascending', () => {
    expect(applyIdPage(k('t'), idPage(idRoute, 'sort=id'), 't.id').toSQL().sql).toContain('order by "t"."id" asc')
  })

  test('an empty range selects nothing', () => {
    expect(applyIdPage(k('t'), idPage(idRoute, 'min_id=9&max_id=5'), 'id').toSQL().sql).toContain('where false')
  })
})

describe('sort column pagination', () => {
  test('P7 sort by a declared column in either direction, ties by id in the same direction', () => {
    expect(sortPage('sort=tu')).toMatchObject({ column: { name: 'tu' }, descending: false })
    expect(sortPage('sort=%2Btu')).toMatchObject({ column: { name: 'tu' }, descending: false })
    expect(sortPage('sort=-tu')).toMatchObject({ column: { name: 'tu' }, descending: true })
    expect(sortPage('sort=-id')).toMatchObject({ column: null, descending: true })
    expect(sortPage()).toMatchObject({ column: null, descending: true })
    const sql = applySortPage(k('t'), sortPage('sort=-tu&limit=5'), 'v.entry_id').toSQL()
    expect(sql.sql).toBe('select * from "t" order by "v"."tu" desc, "v"."entry_id" desc limit ?')
    expect(sql.bindings).toEqual([6])
    expect(applySortPage(k('t'), sortPage('sort=tu'), 'id').toSQL().sql).toContain('order by "v"."tu" asc, "id" asc')
  })

  test('P7 min_id and max_id with a column sort are 400; with an id sort they work', () => {
    expect(status(() => sortPage('sort=tu&min_id=1'))).toBe(400)
    expect(status(() => sortPage('sort=-tu&max_id=9'))).toBe(400)
    expect(sortPage('sort=id&min_id=1')).toMatchObject({ minId: BigInt(1) })
  })

  test('P7 an unknown column is 400', () => {
    expect(status(() => sortPage('sort=nope'))).toBe(400)
  })

  test('P7 a cursor round trips, keeps the keyset predicate and the direction', () => {
    const first = sortPage('sort=-tu&limit=2&corporation=x'.replace('&corporation=x', ''))
    const rows = [
      { id: '7', tu: '9.5' },
      { id: '3', tu: '9.5' },
      { id: '2', tu: '8' },
    ]
    const result = finishSortPage(rows, first, { id: (r) => r.id, value: (r) => r.tu })
    expect(result.rows).toHaveLength(2)
    expect(typeof result.next_cursor).toBe('string')
    const next = sortPage(`sort=-tu&limit=2&cursor=${encodeURIComponent(result.next_cursor as string)}`)
    expect(next.cursor).toMatchObject({ c: 'tu', d: 'd', k: '9.5', i: '3' })
    const sql = applySortPage(k('t'), next, 'id').toSQL()
    expect(sql.sql).toContain('where ("v"."tu", "id") < (?::numeric, ?::int8)')
    expect(sql.bindings).toEqual(['9.5', '3', 3])
  })

  test('P7 the last page has next_cursor null; an id-sorted page carries none', () => {
    const page = sortPage('sort=tu&limit=5')
    expect(finishSortPage([{ id: '1', tu: '1' }], page, { id: (r) => r.id, value: (r) => r.tu })).toEqual({
      rows: [{ id: '1', tu: '1' }],
      next_cursor: null,
    })
    const byId = finishSortPage([{ id: '1', tu: '1' }], sortPage(), { id: (r) => r.id, value: (r) => r.tu })
    expect('next_cursor' in byId).toBe(false)
  })

  describe('B9 cursor checks', () => {
    const rows = [
      { id: '7', tu: '9.5' },
      { id: '3', tu: '9.5' },
    ]
    const cursorFor = (text: string, header: string | null = null) => {
      const page = sortPage(text, header)
      return finishSortPage(rows, { ...page, limit: 1 }, { id: (r) => r.id, value: (r) => r.tu }).next_cursor as string
    }
    const withCursor = (text: string, cursor: string, header: string | null = null) =>
      sortPage(`${text}&cursor=${encodeURIComponent(cursor)}`, header)

    test('the same filters, sort and header are accepted, limit may change', () => {
      const c = cursorFor('sort=tu&limit=1')
      expect(withCursor('sort=tu&limit=1', c).cursor).not.toBeNull()
      expect(withCursor('sort=tu&limit=50', c).cursor).not.toBeNull()
    })

    test('other sort, other column, other direction, other header: 400', () => {
      const c = cursorFor('sort=tu')
      expect(status(() => withCursor('sort=-tu', c))).toBe(400)
      expect(status(() => withCursor('sort=height', c))).toBe(400)
      expect(status(() => withCursor('sort=id', c))).toBe(400)
      expect(status(() => withCursor('', c))).toBe(400)
      expect(status(() => withCursor('sort=tu', c, '961'))).toBe(400)
      const h = cursorFor('sort=tu', '961')
      expect(withCursor('sort=tu', h, '961').cursor).not.toBeNull()
      expect(status(() => withCursor('sort=tu', h, '960'))).toBe(400)
      expect(status(() => withCursor('sort=tu', h))).toBe(400)
    })

    test('a cursor of another path is 400', () => {
      const other = defineRoute({
        path: '/v5/other',
        response: 'X',
        handler,
        pagination: 'sort',
        page: { sortColumns: [{ name: 'tu', type: 'numeric' }] },
      })
      const token = finishSortPage(rows, { ...sortPage('sort=tu'), limit: 1 }, { id: (r) => r.id, value: (r) => r.tu })
        .next_cursor as string
      expect(status(() => parseRequest(other, query(`sort=tu&cursor=${token}`), null))).toBe(400)
    })

    test('tampering is 400: flipped character, wrong checksum, garbage, truncation, edited value', () => {
      const c = cursorFor('sort=tu')
      const [body, sum] = c.split('.')
      const flipped = `${body.slice(0, 5)}${body[5] === 'A' ? 'B' : 'A'}${body.slice(6)}.${sum}`
      for (const bad of [
        flipped,
        `${body}.0000000000`,
        'garbage',
        '',
        '.',
        `${body}`,
        c.slice(0, -3),
        `${sum}.${body}`,
      ]) {
        expect(status(() => withCursor('sort=tu', bad))).toBe(400)
      }
      const forged = Buffer.from(JSON.stringify([1, 'tu', 'a', 'x', '3', 'f'])).toString('base64url')
      expect(status(() => withCursor('sort=tu', `${forged}.${sum}`))).toBe(400)
    })

    test('a cursor with an id sort is 400', () => {
      const c = cursorFor('sort=tu')
      expect(status(() => sortPage(`sort=id&cursor=${encodeURIComponent(c)}`))).toBe(400)
      expect(status(() => sortPage(`cursor=${encodeURIComponent(c)}`))).toBe(400)
    })

    test('decode rejects a value of the wrong type for the column', () => {
      const token = encodeCursor({ c: 'tu', d: 'a', k: 'abc', i: '3', f: 'f' })
      expect(() => decodeCursor(token, 'numeric')).toThrow(/cursor/)
      expect(decodeCursor(token, 'text').k).toBe('abc')
      expect(() => decodeCursor(encodeCursor({ c: 'tu', d: 'a', k: '1', i: '0', f: 'f' }), 'numeric')).toThrow(/cursor/)
    })

    test('decode rejects an id or an int8 value outside the int8 range', () => {
      const id = (i: string) => () => decodeCursor(encodeCursor({ c: 'tu', d: 'a', k: '1', i, f: 'f' }), 'int8')
      expect(id('9223372036854775807')().i).toBe('9223372036854775807')
      for (const i of ['9223372036854775808', '99999999999999999999']) expect(id(i)).toThrow(/cursor/)
      const key = (k: string) => () => decodeCursor(encodeCursor({ c: 'n', d: 'a', k, i: '1', f: 'f' }), 'int8')
      expect(key('9223372036854775807')().k).toBe('9223372036854775807')
      expect(key('-9223372036854775808')().k).toBe('-9223372036854775808')
      for (const k of ['9223372036854775808', '-9223372036854775809', '99999999999999999999']) {
        expect(key(k)).toThrow(/cursor/)
      }
      const wide = encodeCursor({ c: 'tu', d: 'a', k: '99999999999999999999', i: '1', f: 'f' })
      expect(decodeCursor(wide, 'numeric').k).toBe('99999999999999999999')
    })
  })

  test('the fingerprint ignores limit and cursor and the order of parameters', () => {
    const a = fingerprintOf(
      '/v5/x',
      new Map([
        ['sort', 'tu'],
        ['limit', '2'],
        ['q', '1'],
      ]),
      null
    )
    const b = fingerprintOf(
      '/v5/x',
      new Map([
        ['q', '1'],
        ['sort', 'tu'],
        ['cursor', 'zz'],
      ]),
      null
    )
    expect(a).toBe(b)
    expect(
      fingerprintOf(
        '/v5/x',
        new Map([
          ['sort', 'tu'],
          ['q', '2'],
        ]),
        null
      )
    ).not.toBe(a)
    expect(
      fingerprintOf(
        '/v5/y',
        new Map([
          ['sort', 'tu'],
          ['q', '1'],
        ]),
        null
      )
    ).not.toBe(a)
  })
})

describe('after-id pagination', () => {
  const page = (text = '') => parseRequest(afterRoute, query(text), null).page as AfterIdPage

  test('P9 limit 1..1024 default 100, after_block_height default 0, no min_id/max_id/sort/cursor', () => {
    expect(page()).toMatchObject({ kind: 'after-id', limit: 100, afterId: null, afterBlockHeight: BigInt(0) })
    expect(page('after_id=7&after_block_height=3&limit=5')).toMatchObject({
      afterId: BigInt(7),
      afterBlockHeight: BigInt(3),
      limit: 5,
    })
    for (const bad of [
      'min_id=1',
      'max_id=2',
      'sort=id',
      'cursor=x',
      'limit=0',
      'limit=1025',
      'after_id=00',
      'after_id=-1',
      'after_id=+1',
      'after_id=1.0',
      'after_id=',
      'after_block_height=-1',
    ]) {
      expect(status(() => page(bad))).toBe(400)
    }
  })

  test('L5185 after_id=0 is a valid id and every event is above it', () => {
    expect(page('after_id=0')).toMatchObject({ afterId: BigInt(0) })
    const sql = applyAfterIdPage(k('t'), page('after_id=0'), { id: 'id', height: 'height' }).toSQL()
    expect(sql.bindings).toEqual(['0', '0', 100])
  })

  test('A17 after_id and after_block_height combine with AND, ascending', () => {
    const sql = applyAfterIdPage(k('t'), page('after_id=7&after_block_height=3&limit=5'), {
      id: 'id',
      height: 'height',
    }).toSQL()
    expect(sql.sql).toBe('select * from "t" where "id" > ? and "height" > ? order by "id" asc limit ?')
    expect(sql.bindings).toEqual(['7', '3', 5])
  })
})

describe('versioned rows', () => {
  const view = (over: Partial<View> = {}): View => ({
    height: 50,
    processedHeight: 50,
    chainAppliedHeight: 50,
    current: true,
    segment: {} as View['segment'],
    ...over,
  })

  test('P16 the range predicate', () => {
    const sql = atHeight(k('t_v as v'), view({ current: false }), { alias: 'v' }).toSQL()
    expect(sql.sql).toBe(
      'select * from "t_v" as "v" where "v"."valid_from" <= ? and ("v"."valid_to" is null or "v"."valid_to" > ?)'
    )
    expect(sql.bindings).toEqual([50, 50])
  })

  test('P16 the current-version shortcut only when the view is current and the caller asks', () => {
    expect(atHeight(k('t_v'), view(), { current: true }).toSQL().sql).toBe(
      'select * from "t_v" where "valid_to" is null'
    )
    expect(atHeight(k('t_v'), view({ current: false }), { current: true }).toSQL().sql).toContain('"valid_from" <=')
    expect(atHeight(k('t_v'), view()).toSQL().sql).toContain('"valid_from" <=')
  })

  test('an append-only table is cut at the response block', () => {
    expect(upToHeight(k('items'), 'height', view({ height: 7 })).toSQL().bindings).toEqual([7])
  })
})
