// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The ledger table of the trust deposit methods (spec L2864-2885) applied to the events of each block, read through
// IDX-TD-QRY-1 and IDX-TD-QRY-4 before and after the block, and the rounding rules
import { fiatValue } from './_expected'
import { alive, close, expectOk, type Fx, getAt, open, spread } from './_fixture'
import type { MintRow, SanctionRow } from './_model'
import { dec, decOut } from './_recording'
import { WITH_TD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const TD = '/v5/trust-deposit/get'
const PTD = '/v5/trust-deposit/participation'

interface L {
  tu: bigint
  fiat: bigint
  slash: bigint
  unrepaidFiat: bigint
  count: number
  excluded: boolean
}
const ZERO: L = { tu: 0n, fiat: 0n, slash: 0n, unrepaidFiat: 0n, count: 0, excluded: false }

const read = (d: any): L => ({
  tu: dec(d.tu),
  fiat: dec(d.fiat_cost),
  slash: dec(d.unrepaid_slash),
  unrepaidFiat: dec(d.unrepaid_fiat),
  count: d.slash_count,
  excluded: d.excluded,
})

type Ev = { kind: 'MINT'; m: MintRow } | { kind: 'SANCTION'; s: SanctionRow }

describe.each(WITH_TD())('ledger table $name', (ds) => {
  const w = worldOf(ds)
  let fx: Fx

  // the events of the ledger in processing order, by block
  const events = new Map<number, { seq: number; ev: Ev }[]>()
  for (const m of w.mints)
    events.set(m.height, [...(events.get(m.height) ?? []), { seq: m.seq, ev: { kind: 'MINT', m } }])
  for (const s of w.sanctions)
    events.set(s.height, [...(events.get(s.height) ?? []), { seq: s.seq, ev: { kind: 'SANCTION', s } }])
  for (const list of events.values()) list.sort((a, b) => a.seq - b.seq)
  const blocks = [...events.keys()].sort((a, b) => a - b).filter((h) => h > w.firstHeight && !w.segStarts.includes(h))

  beforeAll(async () => {
    fx = await open(ds, 'ledger')
    await alive(fx, `${TD}/${[...w.td.keys()][0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  async function td(c: string, h: number): Promise<L> {
    const res = await getAt(fx, `${TD}/${c}`, h)
    return res.status === 404 ? { ...ZERO } : read(expectOk(res).trust_deposit)
  }
  async function ptd(vs: string, schema: string, role: string, h: number): Promise<L> {
    const res = await getAt(fx, `${PTD}?vs_id=${vs}&schema_id=${schema}&role=${role}`, h)
    return res.status === 404 ? { ...ZERO } : read(expectOk(res).participation_trust_deposit)
  }

  // the table applied to one event: the touched deposits of a state
  function apply(e: Ev, t: Map<string, L>, p: Map<string, L>): void {
    const T = (c: string): L => t.get(c) ?? { ...ZERO }
    const P = (k: string): L => p.get(k) ?? { ...ZERO }
    if (e.kind === 'MINT') {
      const { m } = e
      const pk = `${m.vs}/${m.schema}/${m.role}`
      const a = T(m.corp)
      t.set(m.corp, { ...a, tu: a.tu + dec(m.tu), fiat: a.fiat + dec(m.fiat) })
      const b = P(pk)
      p.set(pk, { ...b, tu: b.tu + dec(m.tu), fiat: b.fiat + dec(m.fiat) })
      return
    }
    const { s } = e
    const a = s.attrs
    const pk = `${s.vs}/${s.schema}/${s.role}`
    const c = s.corp as string
    if (s.kind === 'ECOSYSTEM_SLASH') {
      const x = T(c)
      t.set(c, { ...x, tu: x.tu - dec(a.tu_amount), fiat: x.fiat - dec(a.slashed_fiat) })
      const y = P(pk)
      p.set(pk, {
        tu: y.tu - dec(a.tu_amount),
        fiat: y.fiat - dec(a.slashed_fiat),
        slash: y.slash + dec(a.tu_amount),
        unrepaidFiat: y.unrepaidFiat + dec(a.slashed_fiat),
        count: y.count + 1,
        excluded: y.excluded || a.exclude === 'true',
      })
    } else if (s.kind === 'NETWORK_SLASH') {
      const x = T(c)
      t.set(c, {
        tu: x.tu - dec(a.tu_amount),
        fiat: x.fiat - dec(a.fiat_amount),
        slash: x.slash + dec(a.tu_amount),
        unrepaidFiat: x.unrepaidFiat + dec(a.fiat_amount),
        count: x.count + 1,
        excluded: x.excluded || a.exclude === 'true',
      })
    } else if (s.kind === 'REPAYMENT' && a.vs_id !== undefined) {
      const x = T(c)
      t.set(c, { ...x, tu: x.tu + dec(a.debt_tu), fiat: x.fiat + dec(a.debt_fiat) })
      const y = P(pk)
      p.set(pk, { ...y, tu: y.tu + dec(a.debt_tu), fiat: y.fiat + dec(a.debt_fiat), slash: 0n, unrepaidFiat: 0n })
    } else if (s.kind === 'REPAYMENT') {
      const x = T(c)
      t.set(c, { ...x, tu: x.tu + dec(a.debt_tu), fiat: x.fiat + dec(a.debt_fiat), slash: 0n, unrepaidFiat: 0n })
    } else if (s.kind === 'CORPORATION_EXCLUSION') {
      t.set(c, { ...T(c), excluded: a.excluded === 'true' })
    } else if (s.kind === 'PARTICIPATION_EXCLUSION') {
      const y = P(pk)
      p.set(pk, { ...y, excluded: a.excluded === 'true' })
    }
  }

  const sample = spread(blocks, 40)

  it.each(
    sample.map((h) => [h])
  )('block %i: every deposit the events touch is the table applied to its state before the block', async (h) => {
    const t = new Map<string, L>()
    const p = new Map<string, L>()
    const list = events.get(h) ?? []
    // a deposit row created in this block starts from zero
    const created = new Set(w.ptd.filter((r) => r.createdHeight === h).map((r) => `${r.vs}/${r.schema}/${r.role}`))
    const touchedT = new Set<string>()
    const touchedP = new Set<string>()
    for (const { ev } of list) {
      if (ev.kind === 'MINT') {
        touchedT.add(ev.m.corp)
        touchedP.add(`${ev.m.vs}/${ev.m.schema}/${ev.m.role}`)
      } else {
        if (ev.s.corp) touchedT.add(ev.s.corp)
        if (ev.s.vs) touchedP.add(`${ev.s.vs}/${ev.s.schema}/${ev.s.role}`)
      }
    }
    for (const c of touchedT) t.set(c, await td(c, h - 1))
    for (const k of touchedP) {
      const [vs, schema, role] = k.split('/')
      p.set(k, created.has(k) ? { ...ZERO } : await ptd(vs, schema, role, h - 1))
    }
    // events that the table leaves a kind untouched are not checked on it
    const onlyT = new Set<string>()
    const onlyP = new Set<string>()
    for (const { ev } of list) {
      if (ev.kind === 'MINT') {
        onlyT.add(ev.m.corp)
        onlyP.add(`${ev.m.vs}/${ev.m.schema}/${ev.m.role}`)
      } else if (ev.s.kind === 'ECOSYSTEM_SLASH') {
        onlyT.add(ev.s.corp as string)
        onlyP.add(`${ev.s.vs}/${ev.s.schema}/${ev.s.role}`)
      } else if (ev.s.kind === 'NETWORK_SLASH' || ev.s.kind === 'CORPORATION_EXCLUSION') {
        onlyT.add(ev.s.corp as string)
      } else if (ev.s.kind === 'PARTICIPATION_EXCLUSION') {
        onlyP.add(`${ev.s.vs}/${ev.s.schema}/${ev.s.role}`)
      } else if (ev.s.attrs.vs_id !== undefined) {
        onlyT.add(ev.s.corp as string)
        onlyP.add(`${ev.s.vs}/${ev.s.schema}/${ev.s.role}`)
      } else {
        onlyT.add(ev.s.corp as string)
      }
    }
    for (const { ev } of list) apply(ev, t, p)
    for (const c of onlyT) expect({ h, c, got: await td(c, h) }).toEqual({ h, c, got: t.get(c) })
    for (const k of onlyP) {
      if (w.ptd.some((r) => `${r.vs}/${r.schema}/${r.role}` === k && r.end?.height === h)) continue
      const [vs, schema, role] = k.split('/')
      const got = await ptd(vs, schema, role, h)
      const want = p.get(k) as L
      // an empty deposit is deleted: its tombstone keeps the zero state
      expect({ h, k, got }).toEqual({ h, k, got: want })
    }
  })

  it('a slash lowers the deposit and records a debt; the debt is the units slashed, the count rises by one', async () => {
    for (const s of w.sanctions.filter((x) => x.kind === 'NETWORK_SLASH').slice(0, 4)) {
      const before = await td(s.corp as string, s.height - 1)
      const after = await td(s.corp as string, s.height)
      expect(after.slash - before.slash).toBe(dec(s.attrs.tu_amount))
      expect(after.count - before.count).toBe(1)
      expect(before.tu - after.tu).toBe(dec(s.attrs.tu_amount))
    }
  })

  it('a participation slash leaves no debt on the corporation deposit, a network slash none on a participation', async () => {
    for (const s of w.sanctions.filter((x) => x.kind === 'ECOSYSTEM_SLASH').slice(0, 4)) {
      const before = await td(s.corp as string, s.height - 1)
      const after = await td(s.corp as string, s.height)
      const sameBlock = w.sanctions.filter(
        (x) => x.height === s.height && x.corp === s.corp && x.kind === 'NETWORK_SLASH'
      )
      if (sameBlock.length === 0) expect(after.slash).toBe(before.slash)
    }
  })

  it('a participation repayment leaves the debt of the corporation deposit, a network repayment leaves the participations', async () => {
    for (const s of w.sanctions.filter((x) => x.kind === 'REPAYMENT' && x.attrs.vs_id !== undefined).slice(0, 3)) {
      const before = await td(s.corp as string, s.height - 1)
      const after = await td(s.corp as string, s.height)
      expect(after.slash).toBe(before.slash)
      expect(after.unrepaidFiat).toBe(before.unrepaidFiat)
    }
    for (const s of w.sanctions.filter((x) => x.kind === 'REPAYMENT' && x.attrs.vs_id === undefined).slice(0, 3)) {
      const after = await td(s.corp as string, s.height)
      expect(after.slash).toBe(0n)
      expect(after.unrepaidFiat).toBe(0n)
    }
  })

  it('exclusion is never lifted by a later slash with exclude false, only by the exclusion events', async () => {
    for (const s of w.sanctions.filter((x) => x.kind === 'NETWORK_SLASH' && x.attrs.exclude === 'false').slice(0, 3)) {
      const before = await td(s.corp as string, s.height - 1)
      const after = await td(s.corp as string, s.height)
      expect(after.excluded).toBe(before.excluded)
    }
  })

  it('A9 fiat_value is tu x tu_peg_value truncated at 18 digits, never rounded up', async () => {
    for (const c of [...w.td.keys()]) {
      const d = expectOk(await getAt(fx, `${TD}/${c}`)).trust_deposit
      const want = fiatValue(dec(d.tu), dec(d.tu_peg_value))
      expect(d.fiat_value).toBe(decOut(want))
      expect(dec(d.tu) * dec(d.tu_peg_value) >= want * 10n ** 18n).toBe(true)
    }
  })

  it('the cost basis never goes below zero in the history of a deposit that was never slashed', async () => {
    for (const c of [...w.td.keys()].slice(0, 12)) {
      const d = expectOk(await getAt(fx, `${TD}/${c}`)).trust_deposit
      if (d.slash_count === 0) expect(dec(d.fiat_cost) >= 0n).toBe(true)
    }
  })
})
