// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-4 List Acceptances with kind CORPORATION (spec L2211-2256)
import { makeAccount } from '../m1b/_expect'
import {
  alive,
  blockItems,
  close,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  open,
  pages,
  probeHeights,
  shape,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { DaRow } from './_model'
import { DATASETS, parseNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/governance-framework/acceptances'
const DA = '/v5/delegation/delegate-authorizations'
const mkey = (r: DaRow) => `${r.corporation_id}/${r.delegate}`

describe.each(DATASETS)('GF-QRY-4 CORPORATION $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gfc')
    await alive(fx, `${L}?kind=CORPORATION&corporation_id=1`)
  }, 600_000)
  afterAll(() => close(fx))

  const corps = [...new Set(w.da.map((r) => r.corporation_id))]
  const liveRows = (h: number) => w.daAt(h).filter((r) => w.liveAt(r.del, h))
  const q = (s: string) => `${L}?kind=CORPORATION&${s}`
  const listAt = async (s: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${q(s)}&limit=1024`, h)).acceptances

  // The time of the latest acceptance event of the entry since its last revocation, as a second-resolution instant
  function acceptedSec(r: DaRow, h: number): bigint | null {
    const key = mkey(r)
    if ((r.accepted.at(h) ?? 0) === 0) return null
    const gone = w.items.filter(
      (i) =>
        i.entity_type === 'DELEGATE_AUTHORIZATION' &&
        i.entity_key === key &&
        i.height <= h &&
        i.changes.deleted === true &&
        i.changes.end_reason === 'REVOKED'
    )
    const since = Math.max(0, ...gone.map((i) => i.height))
    const ev = w.items.filter(
      (i) =>
        i.entity_type === 'DELEGATE_AUTHORIZATION' &&
        i.entity_key === key &&
        i.type === 'accept_corporation_governance_framework' &&
        i.height <= h &&
        i.height >= since
    )
    if (ev.length === 0) return null
    return w.timeNs(Math.max(...ev.map((i) => i.height))) / 1_000_000_000n
  }
  const sec = (t: string | null): bigint | null => (t === null ? null : parseNs(t) / 1_000_000_000n)

  // The model row of a live entry at a height, minus the id
  function current(r: DaRow, h: number): any {
    const corp = w.corps.get(r.corporation_id)
    const version = r.accepted.at(h) ?? 0
    const inForce = corp?.active.at(h) as number
    const deadline = corp?.deadline.at(h) ?? null
    const isCurrent = version === inForce
    return {
      kind: 'CORPORATION',
      ecosystem_id: null,
      corporation_id: r.corporation_id,
      delegate: r.delegate,
      version: version === 0 ? null : version,
      version_in_force: inForce,
      current: isCurrent,
      in_grace: !isCurrent && version !== 0 && deadline !== null && w.timeNs(h) < parseNs(deadline),
      height: null,
      tx_hash: null,
      activity_id: null,
    }
  }

  async function ids(h: number): Promise<Map<string, string>> {
    const rows = await pages(fx, DA, 'delegate_authorizations', '', { 'At-Block-Height': String(h) })
    return new Map(rows.map((r) => [`${r.corporation_id}/${r.delegate}`, r.id]))
  }

  function expectRows(api: any[], rows: DaRow[], h: number, idOf: Map<string, string>): void {
    expect(api.map((r) => `${r.corporation_id}/${r.delegate}`).sort()).toEqual(rows.map(mkey).sort())
    for (const r of api) {
      const row = rows.find((x) => mkey(x) === `${r.corporation_id}/${r.delegate}`) as DaRow
      const { id, accepted, ...rest } = r
      expect(id).toBe(idOf.get(mkey(row)))
      expect(rest).toEqual(current(row, h))
      const want = acceptedSec(row, h)
      if (want === null) expect(accepted).toBeNull()
      else expect(sec(accepted)).toBe(want)
    }
  }

  describe('current state', () => {
    it.each(
      probeHeights(w, 8).map((h) => [h])
    )('one row per live entry of the corporation at height %i, with the model fields', async (h) => {
      const idOf = await ids(h)
      for (const c of corps.slice(0, 6)) {
        expectRows(
          await listAt(`corporation_id=${c}`, h),
          liveRows(h).filter((r) => r.corporation_id === c),
          h,
          idOf
        )
      }
    })

    it('the rows hold exactly the registry fields of the object', async () => {
      for (const c of corps.slice(0, 6)) for (const r of await listAt(`corporation_id=${c}`)) shape('Acceptance', r)
    })

    it('the id of a row is the DelegateAuthorization row id, expired entries included', async () => {
      const idOf = await ids(last)
      for (const c of corps) {
        for (const r of await listAt(`corporation_id=${c}`))
          expect(r.id).toBe(idOf.get(`${r.corporation_id}/${r.delegate}`))
      }
    })

    it('delegate alone lists every corporation the account is a delegate of, upper case accepted', async () => {
      const idOf = await ids(last)
      for (const d of [...new Set(w.da.map((r) => r.delegate))].slice(0, 5)) {
        const want = liveRows(last).filter((r) => r.delegate === d)
        expectRows(await listAt(`delegate=${d}`), want, last, idOf)
        expectRows(await listAt(`delegate=${d.toUpperCase()}`), want, last, idOf)
      }
    })

    it('corporation_id and delegate together name one entry', async () => {
      const idOf = await ids(last)
      for (const r of liveRows(last).slice(0, 8)) {
        expectRows(await listAt(`corporation_id=${r.corporation_id}&delegate=${r.delegate}`), [r], last, idOf)
      }
      expect(await listAt(`corporation_id=${corps[0] ?? '1'}&delegate=${makeAccount(920)}`)).toEqual([])
    })

    it('version keeps the rows of that accepted version', async () => {
      const idOf = await ids(last)
      for (const c of corps.slice(0, 4)) {
        for (const v of [1, 2, 3]) {
          expectRows(
            await listAt(`corporation_id=${c}&version=${v}`),
            liveRows(last).filter((r) => r.corporation_id === c && r.accepted.at(last) === v),
            last,
            idOf
          )
        }
      }
    })

    it('in_grace needs an accepted version and the response block time before the corporation deadline', async () => {
      for (const h of probeHeights(w, 8)) {
        for (const c of corps.slice(0, 6)) {
          for (const r of await listAt(`corporation_id=${c}`, h)) {
            if (r.current) expect(r.in_grace).toBe(false)
            if (r.version === null) expect(r.in_grace).toBe(false)
          }
        }
      }
    })

    it('At-Block-Height before an entry exists leaves it out', async () => {
      const row = w.da.find((r) => !r.genesis)
      if (!row) return
      const h = row.granted_height - 1
      expectRows(
        await listAt(`corporation_id=${row.corporation_id}`, h),
        liveRows(h).filter((r) => r.corporation_id === row.corporation_id),
        h,
        await ids(h)
      )
    })
  })

  describe('history=true', () => {
    // the acceptances of the entity feed: events of a delegate accepting, and the genesis rows holding a version
    const feed = () =>
      w.items.filter(
        (i) =>
          i.entity_type === 'DELEGATE_AUTHORIZATION' &&
          ((i.type === 'accept_corporation_governance_framework' && i.origin !== 'GENESIS') ||
            (i.origin === 'GENESIS' && typeof i.changes.accepted_cgf_version === 'number'))
      )
    const sig = (i: { height: number; tx_hash: string | null; entity_key: string; version: number }) =>
      `${i.height}|${i.tx_hash}|${i.entity_key}|${i.version}`

    it('one row per acceptance event and genesis row, with its block, transaction and activity id', async () => {
      const api: any[] = []
      for (const c of corps)
        api.push(...(await pages(fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${c}&history=true`)))
      const want = feed().map((i) =>
        sig({ height: i.height, tx_hash: i.tx_hash, entity_key: i.entity_key, version: i.changes.accepted_cgf_version })
      )
      expect(
        api
          .map((r) =>
            sig({
              height: Number(r.height),
              tx_hash: r.tx_hash,
              entity_key: `${r.corporation_id}/${r.delegate}`,
              version: r.version,
            })
          )
          .sort()
      ).toEqual(want.sort())
      for (const r of api) {
        shape('Acceptance', r)
        expect(r.kind).toBe('CORPORATION')
        expect(r.ecosystem_id).toBeNull()
        expect(r.version_in_force).toBeNull()
        expect(r.current).toBeNull()
        expect(r.in_grace).toBeNull()
        expect(r.id).toBe(r.activity_id)
        if (r.tx_hash === null) expect(r.accepted).toBeNull()
        else expect(sec(r.accepted)).toBe(w.timeNs(Number(r.height)) / 1_000_000_000n)
      }
    })

    it('activity_id is the id of the item of the acceptance in the change feed', async () => {
      const api = await pages(fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${corps[0] ?? '1'}&history=true`)
      for (const r of api.slice(0, 12)) {
        const items = await blockItems(fx, Number(r.height))
        const item = items.find((i) => i.id === r.activity_id)
        expect(item).toBeDefined()
        expect(item.entity_type).toBe('DELEGATE_AUTHORIZATION')
        expect(item.entity_key).toBe(`${r.corporation_id}/${r.delegate}`)
        expect(item.tx_hash).toBe(r.tx_hash)
      }
    })

    it('delegate, version and corporation_id filter the rows; the order is newest first on the activity id', async () => {
      for (const i of feed().slice(0, 8)) {
        const [c, d] = i.entity_key.split('/')
        const rows = await pages(
          fx,
          L,
          'acceptances',
          `kind=CORPORATION&corporation_id=${c}&delegate=${d}&history=true`
        )
        expect(rows.length).toBeGreaterThan(0)
        for (const r of rows) {
          expect(r.corporation_id).toBe(c)
          expect(r.delegate).toBe(d)
        }
        const ids = rows.map((r) => BigInt(r.id))
        for (let k = 1; k < ids.length; k++) expect(ids[k] < ids[k - 1]).toBe(true)
        const v = i.changes.accepted_cgf_version
        const byVersion = await pages(
          fx,
          L,
          'acceptances',
          `kind=CORPORATION&corporation_id=${c}&delegate=${d}&history=true&version=${v}`
        )
        expect(byVersion.map((r) => r.id)).toEqual(rows.filter((r) => r.version === v).map((r) => r.id))
      }
    })

    it('At-Block-Height keeps the acceptances of the blocks at or before the response block', async () => {
      for (const h of probeHeights(w, 6)) {
        const api: any[] = []
        for (const c of corps)
          api.push(
            ...(await pages(fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${c}&history=true`, {
              'At-Block-Height': String(h),
            }))
          )
        expect(api.length).toBe(feed().filter((i) => i.height <= h).length)
        for (const r of api) expect(Number(r.height)).toBeLessThanOrEqual(h)
      }
    })

    it('a delegate who revoked and was granted again shows its acceptances on the one timeline', async () => {
      const key = [...new Set(w.da.map(mkey))].find((k) => w.da.filter((r) => mkey(r) === k).length > 1)
      if (!key) return
      const [c, d] = key.split('/')
      const rows = await pages(fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${c}&delegate=${d}&history=true`)
      expect(rows.length).toBe(feed().filter((i) => i.entity_key === key).length)
    })
  })

  describe('pending=true', () => {
    const pending = (r: DaRow, h: number) =>
      (r.accepted.at(h) ?? 0) !== (w.corps.get(r.corporation_id)?.active.at(h) as number)

    it.each(
      probeHeights(w, 8).map((h) => [h])
    )('the live entries of the corporation whose accepted version is not its active version, at height %i', async (h) => {
      const idOf = await ids(h)
      for (const c of corps.slice(0, 6)) {
        const rows = await listAt(`corporation_id=${c}&pending=true`, h)
        expectRows(
          rows,
          liveRows(h).filter((r) => r.corporation_id === c && pending(r, h)),
          h,
          idOf
        )
        for (const r of rows) {
          expect(r.current).toBe(false)
          shape('Acceptance', r)
        }
      }
    })

    it('a delegate that accepted nothing has version null, and pending=false is the current state', async () => {
      for (const c of corps.slice(0, 4)) {
        expect(await listAt(`corporation_id=${c}&pending=false`)).toEqual(await listAt(`corporation_id=${c}`))
      }
    })

    it('every pending row shows in_grace as the acceptance check passes on the grace period', async () => {
      for (const h of probeHeights(w, 6)) {
        for (const c of corps.slice(0, 6)) {
          for (const r of await listAt(`corporation_id=${c}&pending=true`, h)) {
            const row = liveRows(h).find((x) => mkey(x) === `${r.corporation_id}/${r.delegate}`) as DaRow
            expect(r.in_grace).toBe(current(row, h).in_grace)
          }
        }
      }
    })

    it.each(
      probeHeights(w, 6).map((h) => [h])
    )('NETWORK pending=true lists the corporations that ngf_pending=true lists, not current, at height %i (L2250)', async (h) => {
      const hdr = { 'At-Block-Height': String(h) }
      const got = await pages(fx, L, 'acceptances', 'kind=NETWORK&pending=true', hdr)
      const listed = await pages(fx, '/v5/corporation/list', 'corporations', 'ngf_pending=true', hdr)
      expect(got.map((r) => r.corporation_id).sort()).toEqual(listed.map((c) => c.id).sort())
      for (const r of got) {
        expect(r.kind).toBe('NETWORK')
        expect(r.id).toBe(r.corporation_id)
        expect(r.current).toBe(false)
        shape('Acceptance', r)
      }
      expect(await pages(fx, L, 'acceptances', 'kind=NETWORK&pending=false', hdr)).toEqual(
        await pages(fx, L, 'acceptances', 'kind=NETWORK', hdr)
      )
    })

    it.each([
      'kind=NETWORK&pending=true&history=true',
      'kind=NETWORK&pending=true&version=1',
    ])('400 for NETWORK with %s', async (s) => {
      expectProblem(await getAt(fx, `${L}?${s}`), 400)
    })

    it('ECOSYSTEM pending is served from M5a1 and needs the ecosystem', async () => {
      expectOk(await getAt(fx, `${L}?kind=ECOSYSTEM&ecosystem_id=1&pending=true`))
      expectProblem(await getAt(fx, `${L}?kind=ECOSYSTEM&corporation_id=1&pending=true`), 400)
    })

    it.each([
      'pending=true',
      `pending=true&delegate=${makeAccount(2)}`,
      'corporation_id=1&pending=true&history=true',
      'corporation_id=1&pending=true&version=1',
    ])('400 for CORPORATION with %s', async (s) => {
      expectProblem(await getAt(fx, `${q(s)}`), 400)
    })
  })

  describe('errors and shared rules', () => {
    it.each([
      '',
      'ecosystem_id=1',
      'version=1',
      'history=true',
      'delegate=abc',
      'delegate=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      `delegate=${makeAccount(2, 'cosmos')}`,
      'corporation_id=abc',
      'corporation_id=-1',
      'corporation_id=1&version=abc',
      'corporation_id=1&version=1.5',
      'corporation_id=1&history=maybe',
      'corporation_id=1&pending=maybe',
    ])('400 for CORPORATION with "%s"', async (s) => {
      expectProblem(await getAt(fx, q(s)), 400)
    })

    it('kind=CORPORATION no longer answers the seam 400', async () => {
      expectOk(await getAt(fx, `${L}?kind=CORPORATION&corporation_id=${corps[0] ?? '1'}`))
    })

    it('the trust parameters are 400 on the acceptance list', async () => {
      for (const p of ['trusted=true', 'q=abc', 'trust_data=summary']) {
        expectProblem(await getAt(fx, `${q(`corporation_id=${corps[0] ?? '1'}&${p}`)}`), 400)
      }
    })

    describe('pagination, current state', () => {
      paginationSuite(() => fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${corps[0] ?? '1'}`)
    })

    describe('pagination, history', () => {
      paginationSuite(() => fx, L, 'acceptances', `kind=CORPORATION&corporation_id=${corps[0] ?? '1'}&history=true`)
    })
  })
})
