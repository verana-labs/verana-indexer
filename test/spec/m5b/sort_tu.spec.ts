// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// `sort=tu` with `cursor` / `next_cursor` on IDX-CO-QRY-2 (L1886-1912) and IDX-ES-QRY-2 (L2014-2042), and the rule of the
// declared sort column (L393-397): order, ties by id in the same direction, the end of the list, and the requests that
// answer 400.
import { mkdtempSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  alive,
  around,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  flipOf,
  get,
  openFiles,
  pages,
  probeHeights,
  spread,
  worldsOfFiles,
} from './_fixture'
import { DATASETS } from './_recording'
import { buildTies, SOURCE } from './_scale'

jest.setTimeout(900_000)

// The recordings, and a genesis of equal deposits for the ties (no two corporations of the recordings hold equal tu)
const tiesDir = SOURCE ? mkdtempSync(path.join(os.tmpdir(), 'idx5-ties-')) : ''
const CASES = [
  ...DATASETS.map((d) => ({ name: d.name, files: d.files })),
  ...(SOURCE ? [{ name: 'equal deposits', files: [buildTies(tiesDir)] }] : []),
]
afterAll(() => {
  if (tiesDir) rmSync(tiesDir, { recursive: true, force: true })
})

interface Kind {
  name: string
  path: string
  field: string
  // the sort key of an object at a block, from the model
  key: (fx: Fx, id: string, h: number) => bigint
  // a filter that keeps part of the list, and the one that keeps nothing
  filter: string
  none: string
}

const KINDS: Kind[] = [
  {
    name: 'CO-QRY-2',
    path: '/v5/corporation/list',
    field: 'corporations',
    key: (fx, id, h) => fx.w.tdLedger(id, h)?.tu ?? 0n,
    filter: 'council_member=true',
    none: 'vs_id=999999999',
  },
  {
    name: 'ES-QRY-2',
    path: '/v5/ecosystem/list',
    field: 'ecosystems',
    key: (fx, id, h) => fx.d.tuSum('ECOSYSTEM', id, h),
    filter: 'archived=false',
    none: 'corporation_id=999999999',
  },
]

const cmp = (a: bigint, b: bigint): number => (a < b ? -1 : a > b ? 1 : 0)

describe.each(CASES)('sort=tu $name', (ds) => {
  const wd = worldsOfFiles(`sorttu-${ds.name}`, ds.files)
  const { w } = wd
  let fx: Fx
  const heights = spread(probeHeights(wd, 10), 5)
  const flips = around(w, flipOf(wd).slice(0, 20))
  const hs = [
    ...new Set([...heights, ...(flips.length > 3 ? [flips[0], flips[Math.floor(flips.length / 2)]] : flips)]),
  ].sort((a, b) => a - b)

  beforeAll(async () => {
    fx = await openFiles(ds.name.replace(/\W+/g, '_'), ds.files, 'sorttu', `sorttu-${ds.name}`)
    await alive(fx, KINDS[0].path)
    await alive(fx, KINDS[1].path)
  }, 900_000)
  afterAll(() => close(fx))

  describe.each(KINDS)('$name', (k) => {
    const url = (q: string) => `${k.path}?${q}`
    const list = (q: string, h?: number) => get(fx.api, url(q), h === undefined ? {} : at(h))

    // The ids the model orders by the sort, among the ids of a filtered list
    async function expectedOrder(h: number, dir: 1 | -1, filter = ''): Promise<string[]> {
      const rows = await pages(fx, k.path, k.field, filter, at(h))
      return rows
        .map((r) => ({ id: r.id as string, v: k.key(fx, r.id, h) }))
        .sort((a, b) => dir * (cmp(a.v, b.v) || Number(BigInt(a.id) - BigInt(b.id))))
        .map((x) => x.id)
    }

    // Reads every page by next_cursor; returns the ids and the pages' envelopes
    async function walk(sort: string, limit: number, h: number, filter = ''): Promise<{ ids: string[]; envs: any[] }> {
      const ids: string[] = []
      const envs: any[] = []
      let cursor: string | null = null
      for (let i = 0; i < 4000; i++) {
        const q: string = [
          `sort=${sort}`,
          `limit=${limit}`,
          filter,
          cursor === null ? '' : `cursor=${encodeURIComponent(cursor)}`,
        ]
          .filter(Boolean)
          .join('&')
        const body = expectOk(await list(q, h))
        envs.push({
          keys: Object.keys(body).sort(),
          n: body[k.field].length,
          next: body.next_cursor,
          block: body.block_height,
        })
        ids.push(...body[k.field].map((r: any) => r.id))
        if (body.next_cursor === null) return { ids, envs }
        expect(typeof body.next_cursor).toBe('string')
        expect(body.next_cursor.length).toBeGreaterThan(0)
        cursor = body.next_cursor
      }
      throw new Error('the cursor never reached the end of the list')
    }

    it.each([
      ['tu', 1],
      ['%2Btu', 1],
      ['-tu', -1],
    ] as const)('L393 sort=%s orders by tu, ties by id in the same direction, in one page and across pages', async (sort, dir) => {
      for (const h of hs) {
        const want = await expectedOrder(h, dir)
        const one = expectOk(await list(`sort=${sort}&limit=1024`, h))
        expect({ sort, h, ids: one[k.field].map((r: any) => r.id) }).toEqual({ sort, h, ids: want })
        expect(one.next_cursor).toBeNull()
        expect(one.block_height).toBe(String(h))
        for (const limit of [1, 3, 7]) {
          const got = await walk(sort, limit, h)
          expect({ sort, h, limit, ids: got.ids }).toEqual({ sort, h, limit, ids: want })
          for (const [i, e] of got.envs.entries()) {
            expect(e.keys).toEqual([k.field, 'block_height', 'next_cursor'].sort())
            expect(e.block).toBe(String(h))
            expect(e.n).toBe(i < got.envs.length - 1 ? limit : want.length - limit * i)
          }
        }
      }
    })

    it('L395 the last page carries next_cursor null, also when it is exactly full', async () => {
      const h = heights[heights.length - 1]
      const want = await expectedOrder(h, 1)
      if (want.length < 2) return
      for (const limit of [want.length, want.length - 1]) {
        const first = expectOk(await list(`sort=tu&limit=${limit}`, h))
        expect(first[k.field].length).toBe(limit)
        if (limit === want.length) expect(first.next_cursor).toBeNull()
        else {
          expect(typeof first.next_cursor).toBe('string')
          const last = expectOk(await list(`sort=tu&limit=${limit}&cursor=${encodeURIComponent(first.next_cursor)}`, h))
          expect(last[k.field].map((r: any) => r.id)).toEqual(want.slice(limit))
          expect(last.next_cursor).toBeNull()
        }
      }
    })

    it('L395 a filter is carried by the cursor: the pages of a filtered list hold only the objects of the filter, in order', async () => {
      for (const h of hs) {
        const keep = new Set((await pages(fx, k.path, k.field, k.filter, at(h))).map((r) => r.id))
        for (const [sort, dir] of [
          ['tu', 1],
          ['-tu', -1],
        ] as const) {
          const want = (await expectedOrder(h, dir)).filter((id) => keep.has(id))
          const got = await walk(sort, 2, h, k.filter)
          expect({ h, sort, ids: got.ids }).toEqual({ h, sort, ids: want })
        }
      }
    })

    it('L395 an empty list sorted by tu carries next_cursor null', async () => {
      for (const sort of ['tu', '-tu']) {
        const body = expectOk(await list(`sort=${sort}&${k.none}`))
        expect(body[k.field]).toEqual([])
        expect(body.next_cursor).toBeNull()
      }
    })

    it('L397 a response sorted by id carries no next_cursor', async () => {
      for (const q of ['', 'sort=id', 'sort=%2Bid', 'sort=-id', 'sort=-id&limit=1']) {
        const body = expectOk(await list(q))
        expect({ q, has: Object.hasOwn(body, 'next_cursor') }).toEqual({ q, has: false })
      }
    })

    it('L395 the order at an earlier block is the order of that block', async () => {
      const [a, b] = [hs[0], hs[hs.length - 1]]
      const early = (await walk('-tu', 4, a)).ids
      const late = (await walk('-tu', 4, b)).ids
      expect(early).toEqual(await expectedOrder(a, -1))
      expect(late).toEqual(await expectedOrder(b, -1))
    })

    describe('400', () => {
      let cursor = ''
      let h0 = 0

      beforeAll(async () => {
        h0 = heights[heights.length - 1]
        const first = expectOk(await list('sort=tu&limit=1', h0))
        if (typeof first.next_cursor === 'string') cursor = first.next_cursor
      })

      const withCursor = async (q: string, h?: number) => {
        if (cursor === '') return null
        return list(`${q}&cursor=${encodeURIComponent(cursor)}`, h)
      }

      it('L397 a cursor used with another sort direction', async () => {
        const res = await withCursor('sort=-tu&limit=1', h0)
        if (res) expectProblem(res, 400)
      })

      it('L397 a cursor used with other filters', async () => {
        const res = await withCursor(`sort=tu&limit=1&${k.filter}`, h0)
        if (res) expectProblem(res, 400)
      })

      it('L397 a cursor used at another block', async () => {
        const other = hs.find((x) => x !== h0)
        if (other === undefined) return
        const res = await withCursor('sort=tu&limit=1', other)
        if (res) expectProblem(res, 400)
      })

      it.each([
        '',
        'sort=id',
        'sort=-id',
        'sort=%2Bid',
      ])('L397 a cursor used with the sort "%s", which is not tu', async (sort) => {
        const res = await withCursor(`${sort}${sort ? '&' : ''}limit=1`, h0)
        if (res) expectProblem(res, 400)
      })

      it.each([
        'garbage',
        '%00',
        'AAAA',
        '1',
        'tu',
        '{"tu":"1","id":"1"}',
      ])('L397 the cursor "%s" is not one the method issued', async (c) => {
        await alive(fx, k.path)
        expectProblem(await list(`sort=tu&limit=1&cursor=${c}`, h0), 400)
      })

      it('L397 an empty cursor with the sort', async () => {
        await alive(fx, k.path)
        expectProblem(await list('sort=tu&cursor='), 400)
      })

      it('L397 a cursor without any sort, and with an id sort, even when it names nothing', async () => {
        await alive(fx, k.path)
        expectProblem(await list('cursor=abc'), 400)
        expectProblem(await list('sort=-id&cursor=abc'), 400)
      })

      it.each([
        ['min_id=1'],
        ['max_id=999999'],
        ['min_id=1&max_id=999999'],
      ])('L394 %s combined with sort=tu', async (q) => {
        await alive(fx, k.path)
        for (const sort of ['tu', '%2Btu', '-tu']) expectProblem(await list(`sort=${sort}&${q}`), 400)
      })

      it('L394 min_id and max_id are still accepted with the id sorts', async () => {
        const rows = await pages(fx, k.path, k.field)
        if (rows.length < 2) return
        expectOk(await list(`sort=id&min_id=${rows[rows.length - 1].id}`))
        expectOk(await list(`sort=-id&max_id=${rows[0].id}`))
      })

      it.each([
        'tux',
        'TU',
        '--tu',
        '%2B%2Btu',
        'tu,id',
        'tu%20',
        '-',
        'name',
        'trust_deposit',
      ])('L393 sort=%s is no sort column', async (sort) => {
        await alive(fx, k.path)
        expectProblem(await list(`sort=${sort}`), 400)
      })
    })
  })
})

describe('sort=tu ties', () => {
  const real = DATASETS.find((d) => d.name === 'm5b')
  const wd = real ? worldsOfFiles(`sorttu-${real.name}`, real.files) : null

  it('the corporations without a deposit rank 0 and tie in the order of the id, in both directions', async () => {
    if (!real || !wd) return
    const fx = await openFiles(real.name, real.files, 'sortties', `sorttu-${real.name}`)
    try {
      const h = wd.w.lastHeight
      const rows = await pages(fx, '/v5/corporation/list', 'corporations', '', at(h))
      const zero = rows.map((r) => r.id as string).filter((id) => (wd.w.tdLedger(id, h)?.tu ?? 0n) === 0n)
      for (const [sort, dir] of [
        ['tu', 1],
        ['-tu', -1],
      ] as const) {
        const body = expectOk(await get(fx.api, `/v5/corporation/list?sort=${sort}&limit=1024`, at(h)))
        const got = body.corporations.map((r: any) => r.id).filter((id: string) => zero.includes(id))
        expect(got).toEqual([...zero].sort((a, b) => dir * (Number(a) - Number(b))))
      }
    } finally {
      await close(fx)
    }
  })
})
