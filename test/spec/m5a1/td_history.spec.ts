// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-6 Get Participation Trust Deposit History (spec L3102-3135)
import { checkItem } from '../m1b/_expect'
import { loadRecording } from '../m1b/_recording'
import {
  alive,
  at,
  close,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  open,
  ptdKey,
  unknownParameter,
} from './_fixture'
import { expectItemsLike, LEDGER_TYPES } from './_items'
import type { PtdRow } from './_model'
import { WITH_PTD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const H = '/v5/trust-deposit/participation-history'
const q = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>) => `vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`

describe.each(WITH_PTD())('TD-QRY-6 $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const last = w.lastHeight
  let fx: Fx

  const notLedger = (i: any) => !LEDGER_TYPES.includes(i.event?.type)
  const own = (key: string, h = last) =>
    w.items.filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT' && i.entity_key === key && i.height <= h)
  const keys = [...new Map(w.ptd.map((r) => [ptdKey(r), r])).values()]
  const withItems = keys.filter((r) => own(ptdKey(r)).length > 0)

  beforeAll(async () => {
    fx = await open(ds, 'tdhist')
    await alive(fx, `${H}?${q(withItems[0])}`)
  }, 600_000)
  afterAll(() => close(fx))

  const hist = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>, extra = '', h?: number) =>
    getAt(fx, `${H}?${q(r)}${extra ? `&${extra}` : ''}`, h)

  it('answers the history envelope for PARTICIPATION_TRUST_DEPOSIT with the key and the response block', async () => {
    const r = withItems[0]
    const body = expectOk(await hist(r))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('PARTICIPATION_TRUST_DEPOSIT')
    expect(body.entity_key).toBe(ptdKey(r))
    expect(body.block_height).toBe(String(last))
  })

  it('each key holds the items of every row of the key, newest first, in full', async () => {
    for (const r of withItems) {
      const body = expectOk(await hist(r, 'sort=id'))
      expectItemsLike(body.activity.filter(notLedger), own(ptdKey(r)), `ptd ${ptdKey(r)}`)
      for (const i of body.activity) checkItem(i, recs)
      expect(expectOk(await hist(r)).activity.map((i: any) => i.id)).toEqual(
        body.activity.map((i: any) => i.id).reverse()
      )
    }
  })

  it('a creation item holds the key and the ids, a later one the full ids list, an end the marker fields', async () => {
    for (const r of withItems) {
      for (const i of expectOk(await hist(r, 'sort=id')).activity) {
        if (i.origin === 'GENESIS') {
          expect(i.changes.vs_id).toBe(r.vs)
          continue
        }
        if ('vs_id' in i.changes)
          expect([i.changes.vs_id, i.changes.schema_id, i.changes.role]).toEqual([r.vs, r.schema, r.role])
        if ('deleted' in i.changes) {
          expect(i.changes.deleted_height).toBe(i.height)
          expect(['EMPTIED', 'GENESIS_REMOVED']).toContain(i.changes.end_reason)
        }
      }
    }
  })

  it('a mint, a slash, an exclusion or a repayment writes an item of the participation', async () => {
    const seen = new Set<string>()
    for (const r of withItems)
      for (const i of expectOk(await hist(r)).activity)
        if (!notLedger(i)) {
          seen.add(i.event.type)
          expect(i.entity_key).toBe(ptdKey(r))
        }
    for (const t of seen) expect(LEDGER_TYPES).toContain(t)
  })

  it('At-Block-Height cuts the timeline; a key with no deposit at or before the block is 404', async () => {
    for (const r of withItems.slice(0, 20)) {
      const items = own(ptdKey(r))
      const first = Math.min(...w.ptd.filter((x) => ptdKey(x) === ptdKey(r)).map((x) => x.createdHeight))
      if (first > w.firstHeight) expectProblem(await hist(r, '', first - 1), 404)
      for (const h of [...new Set(items.map((i) => i.height))]) {
        const got = expectOk(await hist(r, 'sort=id', h))
        expect(got.activity.filter(notLedger).length).toBe(own(ptdKey(r), h).length)
        expect(got.block_height).toBe(String(h))
      }
    }
  })

  it('limit, min_id, max_id and sort apply to the timeline', async () => {
    const r = withItems.find((k) => own(ptdKey(k)).length >= 3)
    if (!r) return
    const up = expectOk(await hist(r, 'sort=id')).activity.map((i: any) => i.id)
    expect(expectOk(await hist(r, 'sort=id&limit=1')).activity.map((i: any) => i.id)).toEqual([up[0]])
    expect(expectOk(await hist(r, `sort=id&min_id=${up[1]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(1))
    expect(expectOk(await hist(r, `max_id=${up[2]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(0, 2).reverse())
  })

  it('404 for a key that never had a deposit', async () => {
    expectProblem(await getAt(fx, `${H}?vs_id=999999&schema_id=1&role=ISSUER`), 404)
  })

  describe('errors', () => {
    const k = (): PtdRow => withItems[0]
    it.each(['vs_id', 'schema_id', 'role'])('400 when %s is missing', async (missing) => {
      const parts = { vs_id: k().vs, schema_id: k().schema, role: k().role } as Record<string, string>
      delete parts[missing]
      expectProblem(
        await getAt(
          fx,
          `${H}?${Object.entries(parts)
            .map(([a, b]) => `${a}=${b}`)
            .join('&')}`
        ),
        400
      )
    })

    it.each([
      'vs_id=abc&schema_id=1&role=ISSUER',
      'vs_id=0&schema_id=1&role=ISSUER',
      'vs_id=1&schema_id=-1&role=ISSUER',
      'vs_id=1&schema_id=1&role=BOGUS',
      'vs_id=1&schema_id=1&role=issuer',
      'vs_id=1&schema_id=1&role=ISSUER&nope=1',
      'vs_id=1&schema_id=1&role=ISSUER&limit=0',
      'vs_id=1&schema_id=1&role=ISSUER&limit=1025',
      'vs_id=1&schema_id=1&role=ISSUER&sort=name',
      'vs_id=1&schema_id=1&role=ISSUER&min_id=abc',
      'vs_id=1&schema_id=1&role=ISSUER&include_deleted=true',
    ])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${H}?${query}`), 400)
    })

    it.each([
      'for_corporation_id=1',
      'trust_data=summary',
    ])('400 unknown parameter for %s (L3108-3114)', async (extra) => {
      const res = await hist(k(), extra)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(unknownParameter(extra.split('=')[0]))
    })

    it('400 for At-Block-Height 0', async () => {
      expectProblem(await get(fx.api, `${H}?${q(k())}`, at(0)), 400)
    })
  })
})
