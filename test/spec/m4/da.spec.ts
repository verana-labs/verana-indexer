// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DE-QRY-1 List Delegate Authorizations and IDX-DE-QRY-2 Get Delegate Authorization (L3484-3584)
import { makeAccount } from '../m1b/_expect'
import { daJson, type Ex, expectLike } from './_expected'
import {
  alive,
  canon,
  close,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  itFake,
  open,
  probeHeights,
  shape,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { DaRow } from './_model'
import { type NodeAnswers } from './_proxy'
import { DATASETS, MSG_TYPES, renderNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/delegation/delegate-authorizations'
const G = '/v5/delegation/delegate-authorization'
const mkey = (r: DaRow) => `${r.corporation_id}/${r.delegate}`
const akey = (r: any) => `${r.corporation_id}/${r.delegate}`

// A node that answers nothing
const silent = { da: () => null } as unknown as NodeAnswers

describe.each(DATASETS)('DE-QRY-1 and DE-QRY-2 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'da')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[q, 'limit=1024'].filter(Boolean).join('&')}`, h)).delegate_authorizations
  const genesisKeys = (h: number) =>
    new Set(
      w
        .daAt(h)
        .filter((r) => r.genesis)
        .map((r) => `${mkey(r)}@${r.granted_height}`)
    )

  // The listed rows against the model rows, in id order, each in full
  function expectList(api: any[], rows: DaRow[], h: number, proxy: NodeAnswers = fx.proxy): void {
    const gen = genesisKeys(h)
    const a = canon(
      api,
      (r) => Number(r.granted_height),
      (r) => gen.has(`${akey(r)}@${r.granted_height}`),
      akey
    )
    const m = canon(
      rows,
      (r) => r.granted_height,
      (r) => r.genesis,
      mkey
    )
    expect(a.map((r) => `${akey(r)}@${r.granted_height}`)).toEqual(m.map((r) => `${mkey(r)}@${r.granted_height}`))
    for (const [i, r] of a.entries()) expectLike(r, daJson(w, proxy, m[i], h), `${mkey(m[i])}@${h}`)
  }
  const liveRows = (h: number) => w.daAt(h).filter((r) => w.liveAt(r.del, h))
  const allRows = (h: number) => w.daAt(h)

  describe('L3492-3512 the list', () => {
    it('answers { delegate_authorizations, block_height } with the response block', async () => {
      const body = expectOk(await getAt(fx, `${L}?limit=1`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'delegate_authorizations'])
      expect(body.block_height).toBe(String(last))
      const past = expectOk(await getAt(fx, `${L}?limit=1`, w.firstHeight))
      expect(past.block_height).toBe(String(w.firstHeight))
    })

    it.each(
      probeHeights(w, 9).map((h) => [h])
    )('L3514-3548 every row at height %i has the model fields (live rows)', async (h) => {
      expectList(await listAt('', h), liveRows(h), h)
    })

    it.each(
      probeHeights(w, 9).map((h) => [h])
    )('L1026-1062 include_deleted=true adds the revoked and replaced rows at height %i', async (h) => {
      expectList(await listAt('include_deleted=true', h), allRows(h), h)
    })

    it('L3514-3548 the rows hold exactly the registry fields of the object', async () => {
      for (const r of await listAt('include_deleted=true')) shape('DelegateAuthorization', r)
    })

    it('E1 E5 E7 times, durations and ids use their encodings', async () => {
      for (const r of await listAt('include_deleted=true')) {
        expect(r.id).toMatch(/^[1-9][0-9]*$/)
        expect(r.corporation_id).toMatch(/^[1-9][0-9]*$/)
        expect(r.granted_height).toMatch(/^[1-9][0-9]*$/)
        expect(r.granted_at).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/)
        if (r.expiration !== null)
          expect(r.expiration).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/)
        if (r.period !== null) expect(r.period).toMatch(/^[0-9]+s$/)
        expect(r.delegate).toBe(r.delegate.toLowerCase())
        for (const c of r.spend_limit) expect(c.amount).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('L3499 a row of a reused key has its own id, higher than the row it replaced', async () => {
      const rows = await listAt('include_deleted=true')
      const byKey = new Map<string, any[]>()
      for (const r of rows) byKey.set(akey(r), [...(byKey.get(akey(r)) ?? []), r])
      for (const list of byKey.values()) {
        const sorted = [...list].sort((a, b) => (BigInt(a.id) < BigInt(b.id) ? -1 : 1))
        for (let i = 1; i < sorted.length; i++) {
          expect(Number(sorted[i].granted_height)).toBeGreaterThanOrEqual(Number(sorted[i - 1].granted_height))
          expect(sorted[i - 1].deleted).toBe(true)
        }
        expect(sorted.filter((r) => !r.deleted).length).toBeLessThanOrEqual(1)
      }
    })

    it('L3540 a grant after a revocation starts at null and a regrant on a live key keeps the accepted version', () => {
      const byKey: Record<string, DaRow[]> = {}
      for (const r of w.da) byKey[mkey(r)] = [...(byKey[mkey(r)] ?? []), r]
      for (const list of Object.values(byKey)) {
        for (let i = 1; i < list.length; i++) {
          const prev = list[i - 1]
          const cur = list[i]
          if (cur.genesis) continue
          const carried = prev.del?.reason === 'REPLACED' ? (prev.accepted.at(cur.granted_height) ?? 0) : 0
          expect({ key: mkey(cur), v: cur.accepted.at(cur.granted_height) ?? 0 }).toEqual({
            key: mkey(cur),
            v: carried,
          })
        }
      }
    })
  })

  describe('L3494-3502 filters', () => {
    const rowsNow = liveRows(last)
    const corps = [...new Set(w.da.map((r) => r.corporation_id))].slice(0, 4)
    const delegates = [...new Set(w.da.map((r) => r.delegate))].slice(0, 4)

    it.each(corps.map((c) => [c]))('corporation_id=%s keeps the entries of that corporation', async (c) => {
      expectList(
        await listAt(`corporation_id=${c}`),
        rowsNow.filter((r) => r.corporation_id === c),
        last
      )
      expectList(
        await listAt(`corporation_id=${c}&include_deleted=true`),
        allRows(last).filter((r) => r.corporation_id === c),
        last
      )
    })

    it.each(
      delegates.map((d) => [d])
    )('delegate=%s keeps the entries of that account, upper case accepted (L3475)', async (d) => {
      expectList(
        await listAt(`delegate=${d}`),
        rowsNow.filter((r) => r.delegate === d),
        last
      )
      expectList(
        await listAt(`delegate=${d.toUpperCase()}`),
        rowsNow.filter((r) => r.delegate === d),
        last
      )
      expectList(
        await listAt(`delegate=${d}&include_deleted=true`),
        allRows(last).filter((r) => r.delegate === d),
        last
      )
    })

    it('a delegate no row holds gives an empty list', async () => {
      expect(await listAt(`delegate=${makeAccount(900)}`)).toEqual([])
    })

    it('msg_type keeps the entries whose msg_types contains it, matched exactly', async () => {
      const present = [...new Set(w.da.flatMap((r) => r.msg_types))]
      const absent = MSG_TYPES.slice(1).filter((t) => !present.includes(t))
      for (const t of [...present.slice(0, 4), ...absent.slice(0, 2)]) {
        expectList(
          await listAt(`msg_type=${t}`),
          rowsNow.filter((r) => r.msg_types.includes(t)),
          last
        )
      }
    })

    it('only_active keeps live entries with expired false', async () => {
      const api = await listAt('only_active=true')
      const exp = rowsNow.filter((r) => daJson(w, fx.proxy, r, last).expired === false)
      expectList(api, exp, last)
      expectList(await listAt('only_active=false'), rowsNow, last)
    })

    it('cgf_accepted filters on the derived field', async () => {
      for (const v of [true, false]) {
        expectList(
          await listAt(`cgf_accepted=${v}`),
          rowsNow.filter((r) => daJson(w, fx.proxy, r, last).cgf_accepted === v),
          last
        )
      }
    })

    it('filters combine with AND, evaluated at the response block', async () => {
      for (const h of probeHeights(w, 5)) {
        const rows = liveRows(h)
        if (rows.length === 0) continue
        const r = rows[0]
        expectList(
          await listAt(`corporation_id=${r.corporation_id}&delegate=${r.delegate}&only_active=true`, h),
          rows.filter((x) => mkey(x) === mkey(r) && daJson(w, fx.proxy, x, h).expired === false),
          h
        )
      }
    })

    it('A6 modified_after keeps the entries with an item of the key strictly after the instant', async () => {
      const times = new Set<bigint>()
      for (const it of w.items
        .filter((i) => i.entity_type === 'DELEGATE_AUTHORIZATION' && i.origin !== 'GENESIS')
        .slice(0, 6)) {
        times.add(w.timeNs(it.height))
      }
      for (const t of [...times].slice(0, 4)) {
        for (const bump of [-1n, 0n]) {
          const instant = renderNs(t + bump)
          const keep = rowsNow.filter((r) => {
            const m = w.lastItemTime('DELEGATE_AUTHORIZATION', mkey(r), last)
            return m !== null && m > t + bump
          })
          expectList(await listAt(`modified_after=${enc(instant)}`), keep, last)
        }
      }
    })

    it.each([
      'delegate=abc',
      'delegate=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      `delegate=${makeAccount(2, 'cosmos')}`,
      'msg_type=MSG_TYPE_NOT_A_TYPE',
      'msg_type=start_onboarding',
      'only_active=maybe',
      'cgf_accepted=2',
      'include_deleted=yes',
      'corporation_id=abc',
      'corporation_id=-1',
      'modified_after=yesterday',
    ])('L3510 400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, L, 'delegate_authorizations', 'include_deleted=true')
  })

  describe('L3514-3584 get by key', () => {
    const keys = [...new Set(w.da.map(mkey))]
    const sample = keys.slice(0, 25)

    it('returns { delegate_authorization, block_height }', async () => {
      const [corp, delegate] = (sample[0] ?? '1/x').split('/')
      if (!sample[0]) return
      const body = expectOk(await getAt(fx, `${G}?corporation_id=${corp}&delegate=${delegate}`))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'delegate_authorization'])
      expect(body.block_height).toBe(String(last))
      shape('DelegateAuthorization', body.delegate_authorization)
    })

    it('the live entry of the key is returned, else the latest deleted one, at every probe height', async () => {
      for (const h of probeHeights(w, 6)) {
        for (const k of sample) {
          const [corp, delegate] = k.split('/')
          const row = w.daOf(corp, delegate, h)
          const res = await getAt(fx, `${G}?corporation_id=${corp}&delegate=${delegate}`, h)
          if (!row) {
            expectProblem(res, 404)
            continue
          }
          expectLike(expectOk(res).delegate_authorization, daJson(w, fx.proxy, row, h), `${k}@${h}`)
        }
      }
    })

    it('the delegate is matched on its decoded bytes: upper case answers the same entry', async () => {
      const k = sample[0]
      if (!k) return
      const [corp, delegate] = k.split('/')
      const a = expectOk(await getAt(fx, `${G}?corporation_id=${corp}&delegate=${delegate}`)).delegate_authorization
      const b = expectOk(
        await getAt(fx, `${G}?corporation_id=${corp}&delegate=${delegate.toUpperCase()}`)
      ).delegate_authorization
      expect(b).toEqual(a)
    })

    it('L3573 404 when no entry has the key at or before the requested block', async () => {
      expectProblem(await getAt(fx, `${G}?corporation_id=999999&delegate=${makeAccount(901)}`), 404)
      const later = w.da.find(
        (r) =>
          r.granted_height > w.firstHeight &&
          !w.da.some((x) => mkey(x) === mkey(r) && x.granted_height < r.granted_height)
      )
      if (later) {
        expectProblem(
          await getAt(
            fx,
            `${G}?corporation_id=${later.corporation_id}&delegate=${later.delegate}`,
            later.granted_height - 1
          ),
          404
        )
        expectOk(
          await getAt(
            fx,
            `${G}?corporation_id=${later.corporation_id}&delegate=${later.delegate}`,
            later.granted_height
          )
        )
      }
    })

    it.each([
      '',
      'corporation_id=1',
      'delegate=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      'corporation_id=abc&delegate=abc',
      'corporation_id=1&delegate=abc',
      `corporation_id=0&delegate=${makeAccount(3)}`,
      `corporation_id=1&delegate=${makeAccount(3, 'cosmos')}`,
      `corporation_id=1&delegate=${makeAccount(3)}&include_deleted=true`,
    ])('L3573 400 for the request "%s"', async (q) => {
      expectProblem(await getAt(fx, `${G}?${q}`), 400)
    })
  })

  describe('L1415-1430 chain-proxied fields', () => {
    const rows = liveRows(last)

    itFake('remaining_spend and a period-bearing expiration come from the node at the response block', async () => {
      fx.node.reset()
      const h = last
      await listAt('', h)
      expect(fx.node.calls.length).toBeGreaterThanOrEqual(0)
      for (const c of fx.node.calls) {
        expect(c.route).toBe('authz')
        expect(c.height).toBe(String(h))
      }
      if (liveRows(h).length > 0) expect(fx.node.calls.length).toBeGreaterThan(0)
    })

    itFake('a get asks the node for the key at the response block', async () => {
      const r = rows[0]
      if (!r) return
      fx.node.reset()
      await getAt(fx, `${G}?corporation_id=${r.corporation_id}&delegate=${r.delegate}`, last)
      expect(fx.node.calls.some((c) => c.route === 'authz' && c.key === mkey(r) && c.height === String(last))).toBe(
        true
      )
      expect(fx.node.calls.every((c) => c.route === 'authz')).toBe(true)
    })

    itFake.each(['error', 'none'] as const)(
      'L1428 a node answering %s leaves the field null with HTTP 200',
      async (mode) => {
        fx.node.reset()
        fx.node.modes.authz = mode
        try {
          const api = await listAt('include_deleted=true')
          expectList(api, allRows(last), last, silent)
          for (const r of api) {
            expect(r.remaining_spend).toBeNull()
            if (r.period !== null) expect(r.expiration).toBeNull()
            if (r.spend_limit.length > 0 && !r.deleted) expect(r.available_spend).toBeNull()
          }
        } finally {
          fx.node.reset()
        }
      }
    )

    itFake('L3534 a node that does not answer in time leaves the field null with HTTP 200', async () => {
      const r = rows[0]
      if (!r) return
      fx.node.reset()
      fx.node.modes.authz = 'hang'
      try {
        const body = expectOk(await getAt(fx, `${G}?corporation_id=${r.corporation_id}&delegate=${r.delegate}`, last))
        expect(body.delegate_authorization.remaining_spend).toBeNull()
      } finally {
        fx.node.reset()
      }
    })

    it('L3548 a deleted row has remaining_spend null, and expiration null when it has a period, whatever the node answers', async () => {
      for (const r of allRows(last).filter((x) => x.del !== null)) {
        const row = expectOk(
          await getAt(
            fx,
            `${L}?corporation_id=${r.corporation_id}&delegate=${r.delegate}&include_deleted=true&limit=1024`
          )
        ).delegate_authorizations.find((x: Ex) => x.granted_height === String(r.granted_height) && x.deleted === true)
        expect(row.remaining_spend).toBeNull()
        if (r.period !== null) expect(row.expiration).toBeNull()
        else expect(row.expiration).toBe(r.expiration)
        expect(row.available_spend).toBeNull()
        expect(row.delegate_status).toBeNull()
      }
    })
  })
})
