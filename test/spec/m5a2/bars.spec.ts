// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-7 Get Ecosystem Bar and IDX-TD-QRY-8 List Ecosystem Bars (spec L3136-3173)
import { barJson, expectLike, joinsAt } from './_expected'
import {
  alive,
  around,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  open,
  probeHeights,
  shape,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { BarRow } from './_model'
import { WITH_BARS, worldOf } from './_worlds'

jest.setTimeout(300_000)

const G = '/v5/trust-deposit/bar'
const L = '/v5/trust-deposit/bars'

describe.each(WITH_BARS())('TD-QRY-7 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const pairs = [...new Map(w.bars.map((b) => [`${b.eco}/${b.corp}`, b])).values()]
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'bar')
    await alive(fx, `${G}?ecosystem_id=${pairs[0].eco}&corporation_id=${pairs[0].corp}`)
  }, 600_000)
  afterAll(() => close(fx))

  const one = (b: Pick<BarRow, 'eco' | 'corp'>, h?: number, extra = '') =>
    getAt(fx, `${G}?ecosystem_id=${b.eco}&corporation_id=${b.corp}${extra ? `&${extra}` : ''}`, h)
  const expected = async (b: BarRow, h: number, expand = false) => {
    const row = w.barOf(b.eco, b.corp, h) as BarRow
    const schemas = (row.parts.at(h) ?? []).map((p) => p.schema)
    return barJson(w, row, h, await joinsAt(fx, h, schemas), expand)
  }
  const exists = (b: BarRow, h: number) => w.barOf(b.eco, b.corp, h) !== undefined

  describe('L3136-3154 the response', () => {
    it('answers { block_height, ecosystem_bar } and the object holds exactly the registry fields', async () => {
      const body = expectOk(await one(pairs[0]))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'ecosystem_bar'])
      expect(body.block_height).toBe(String(last))
      for (const b of pairs) shape('EcosystemBar', expectOk(await one(b)).ecosystem_bar)
    })

    it('participations are { vs_id, schema_id, role } in the order they were added; ids are strings', async () => {
      for (const b of pairs) {
        const bar = expectOk(await one(b)).ecosystem_bar
        expect(bar.id).toMatch(/^[1-9][0-9]*$/)
        for (const p of bar.participations) {
          expect(Object.keys(p).sort()).toEqual(['role', 'schema_id', 'vs_id'])
          expect(p.vs_id).toMatch(/^[1-9][0-9]*$/)
        }
      }
    })

    it.each(
      probeHeights(w, 14).map((h) => [h])
    )('every pair at height %i has the live bar, else the latest cleared one, with the model participations', async (h) => {
      for (const b of pairs) {
        if (!exists(b, h)) continue
        expectLike(expectOk(await one(b, h)).ecosystem_bar, await expected(b, h), `${b.eco}/${b.corp}@${h}`)
      }
    })

    it('At-Block-Height across each added and removed participation and each clearing', async () => {
      for (const b of pairs) {
        const hs = w.items
          .filter((i) => i.entity_type === 'ECOSYSTEM_BAR' && i.entity_key === `${b.eco}/${b.corp}`)
          .map((i) => i.height)
        for (const h of around(w, hs.slice(0, 12))) {
          if (!exists(b, h)) continue
          expectLike(expectOk(await one(b, h)).ecosystem_bar, await expected(b, h), `${b.eco}/${b.corp}@${h}`)
        }
      }
    })

    it('a cleared entry returns its participations as before the removal that cleared it, with the CLEARED marker', async () => {
      for (const b of w.bars.filter((x) => x.end !== null && x.end.reason === 'CLEARED' && x.end.height <= last)) {
        const end = b.end?.height as number
        const before = expectOk(await one(b, end - 1)).ecosystem_bar
        const after = expectOk(await one(b, end)).ecosystem_bar
        if (w.liveBarOf(b.eco, b.corp, end)) continue
        expect(after.participations).toEqual(before.participations)
        expect(after.deleted).toBe(true)
        expect(after.end_reason).toBe('CLEARED')
        expect(after.deleted_height).toBe(String(end))
        expect(after.deleted_at).toBe(w.timeOf(end))
        expect(after.id).toBe(before.id)
      }
    })

    it('a bar created again after it was cleared is a new row: the key returns the live one, the id is higher', async () => {
      const again = pairs.filter((b) => w.bars.filter((x) => x.eco === b.eco && x.corp === b.corp).length > 1)
      for (const b of again) {
        const rows = w.bars
          .filter((x) => x.eco === b.eco && x.corp === b.corp)
          .sort((x, y) => x.createdHeight - y.createdHeight)
        const ids: string[] = []
        for (const r of rows) {
          const got = expectOk(await one(b, r.createdHeight)).ecosystem_bar
          expect(got.deleted).toBe(false)
          ids.push(got.id)
        }
        expect(new Set(ids).size).toBe(ids.length)
        for (let i = 1; i < ids.length; i++) expect(BigInt(ids[i]) > BigInt(ids[i - 1])).toBe(true)
      }
    })

    it('404 at a block before the pair was ever barred, and for a pair never barred', async () => {
      for (const b of pairs) {
        const first = Math.min(
          ...w.bars.filter((x) => x.eco === b.eco && x.corp === b.corp).map((x) => x.createdHeight)
        )
        if (first > w.firstHeight) expectProblem(await one(b, first - 1), 404)
      }
      expectProblem(await getAt(fx, `${G}?ecosystem_id=999999&corporation_id=1`), 404)
    })
  })

  describe('expand=participations', () => {
    it('each item is the ParticipationSummary of its key at the response block, in the same order', async () => {
      for (const h of probeHeights(w, 10)) {
        for (const b of pairs) {
          if (!exists(b, h)) continue
          const got = expectOk(await one(b, h, 'expand=participations')).ecosystem_bar
          const want = await expected(b, h, true)
          expect(got.participations.length).toBe(want.participations.length)
          for (const [i, p] of got.participations.entries()) {
            shape('ParticipationSummary', p)
            expectLike(p, want.participations[i], `${b.eco}/${b.corp}#${i}@${h}`)
          }
          expectLike(got, want, `${b.eco}/${b.corp}@${h}`, ['participations'])
        }
      }
    })

    it('unrepaid_slash and excluded of each item say why the participation is barred', async () => {
      for (const b of pairs) {
        const bar = expectOk(await one(b, undefined, 'expand=participations')).ecosystem_bar
        if (bar.deleted) continue
        for (const p of bar.participations) {
          if (p.deleted) continue
          expect(p.barred).toBe(p.excluded || p.unrepaid_slash !== '0.000000000000000000')
        }
      }
    })

    it('a cleared bar expands each key to the deposit of that key at the response block, live or the latest deleted', async () => {
      for (const b of w.bars.filter((x) => x.end !== null && x.end.height <= last)) {
        const h = b.end?.height as number
        if (w.liveBarOf(b.eco, b.corp, h)) continue
        const got = expectOk(await one(b, h, 'expand=participations')).ecosystem_bar
        expectLike(got, await expected(b, h, true), `${b.eco}/${b.corp}@${h}`, ['participations'])
        for (const [i, p] of got.participations.entries()) {
          const want = (await expected(b, h, true)).participations[i]
          expectLike(p, want, `${b.eco}/${b.corp}#${i}@${h}`)
        }
      }
    })
  })

  describe('errors', () => {
    it.each([
      'ecosystem_id=1',
      'corporation_id=1',
      '',
      'ecosystem_id=abc&corporation_id=1',
      'ecosystem_id=1&corporation_id=abc',
      'ecosystem_id=0&corporation_id=1',
      'ecosystem_id=1&corporation_id=-1',
      'ecosystem_id=1&corporation_id=1&expand=nope',
      'ecosystem_id=1&corporation_id=1&expand=',
      'ecosystem_id=1&corporation_id=1&expand=PARTICIPATIONS',
      'ecosystem_id=1&corporation_id=1&nope=1',
    ])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${G}?${query}`), 400)
    })

    it('400 for At-Block-Height 0', async () => {
      expectProblem(await get(fx.api, `${G}?ecosystem_id=${pairs[0].eco}&corporation_id=${pairs[0].corp}`, at(0)), 400)
    })
  })
})

describe.each(WITH_BARS())('TD-QRY-8 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'bars')
    await alive(fx, `${L}?ecosystem_id=${w.bars[0].eco}`)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (query: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[query, 'limit=1024'].filter(Boolean).join('&')}`, h)).ecosystem_bars
  const rowsAt = (h: number, deleted: boolean) =>
    w
      .barsAt(h)
      .filter((r) => deleted || w.liveAt(r.end, h))
      .sort((a, b) => a.seq - b.seq)

  async function expectBars(api: any[], rows: BarRow[], h: number, expand = false): Promise<void> {
    const got = [...api].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1))
    expect(got.map((b) => `${b.ecosystem_id}/${b.corporation_id}`)).toEqual(rows.map((b) => `${b.eco}/${b.corp}`))
    for (const [i, r] of rows.entries()) {
      const schemas = (r.parts.at(h) ?? []).map((p) => p.schema)
      const want = barJson(w, r, h, await joinsAt(fx, h, schemas), expand)
      expectLike(got[i], want, `${r.eco}/${r.corp}@${h}`, ['participations'])
      expect(got[i].participations.length).toBe(want.participations.length)
      for (const [k, p] of got[i].participations.entries())
        expectLike(p, want.participations[k], `${r.eco}/${r.corp}#${k}`)
    }
  }

  it('answers { block_height, ecosystem_bars } and each bar holds the registry fields', async () => {
    const body = expectOk(await getAt(fx, `${L}?ecosystem_id=${w.bars[0].eco}`))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'ecosystem_bars'])
    expect(body.block_height).toBe(String(last))
    for (const b of body.ecosystem_bars) shape('EcosystemBar', b)
  })

  it.each(
    probeHeights(w, 10).map((h) => [h])
  )('ecosystem_id and corporation_id filters at height %i list the live bars; include_deleted adds the cleared ones', async (h) => {
    for (const eco of new Set(w.bars.map((b) => b.eco))) {
      await expectBars(
        await listAt(`ecosystem_id=${eco}`, h),
        rowsAt(h, false).filter((r) => r.eco === eco),
        h
      )
      await expectBars(
        await listAt(`ecosystem_id=${eco}&include_deleted=true`, h),
        rowsAt(h, true).filter((r) => r.eco === eco),
        h
      )
    }
    for (const corp of new Set(w.bars.map((b) => b.corp)))
      await expectBars(
        await listAt(`corporation_id=${corp}`, h),
        rowsAt(h, false).filter((r) => r.corp === corp),
        h
      )
  })

  it('both filters combine with AND; expand=participations expands every bar', async () => {
    for (const h of probeHeights(w, 6)) {
      for (const b of rowsAt(h, false).slice(0, 3)) {
        await expectBars(
          await listAt(`ecosystem_id=${b.eco}&corporation_id=${b.corp}&expand=participations`, h),
          rowsAt(h, false).filter((r) => r.eco === b.eco && r.corp === b.corp),
          h,
          true
        )
      }
    }
  })

  it('the bars of one pair, cleared and created again, have increasing ids', async () => {
    // L3156-3172: a filter is required, so every ecosystem is read in turn
    const rows: any[] = []
    for (const eco of new Set(w.bars.map((b) => b.eco)))
      rows.push(...(await listAt(`ecosystem_id=${eco}&include_deleted=true&sort=id`)))
    rows.sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1))
    const byPair = new Map<string, any[]>()
    for (const r of rows)
      byPair.set(`${r.ecosystem_id}/${r.corporation_id}`, [
        ...(byPair.get(`${r.ecosystem_id}/${r.corporation_id}`) ?? []),
        r,
      ])
    for (const list of byPair.values()) {
      expect(list.filter((r) => !r.deleted).length).toBeLessThanOrEqual(1)
      for (let i = 1; i < list.length; i++) {
        expect(BigInt(list[i].id) > BigInt(list[i - 1].id)).toBe(true)
        expect(list[i - 1].deleted).toBe(true)
      }
    }
  })

  it('the default excludes cleared bars', async () => {
    for (const h of probeHeights(w, 6)) {
      const rows = await listAt(`ecosystem_id=${w.bars[0].eco}`, h)
      expect(rows.every((r) => r.deleted === false)).toBe(true)
    }
  })

  describe('errors', () => {
    it.each([
      '',
      'include_deleted=true',
      'expand=participations',
      'ecosystem_id=abc',
      'corporation_id=abc',
      'ecosystem_id=0',
      'ecosystem_id=1&expand=nope',
      'ecosystem_id=1&include_deleted=maybe',
      'ecosystem_id=1&nope=1',
    ])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${L}?${query}`), 400)
    })
  })

  describe('pagination and sort', () => {
    paginationSuite(() => fx, L, 'ecosystem_bars', `ecosystem_id=${w.bars[0].eco}&include_deleted=true`)
  })
})
