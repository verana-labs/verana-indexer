// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-13 List Sanctions (spec L3347-3398)
import { type Ex, expectLike, joinsAt } from './_expected'
import {
  alive,
  at,
  blockItems,
  close,
  ecoOfSchema,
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
import type { SanctionRow } from './_model'
import { dec, decOut, parseNs, renderNs } from './_recording'
import { WITH_SANCTIONS, worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/trust-deposit/sanctions'

const MSG: Record<SanctionRow['kind'], string> = {
  ECOSYSTEM_SLASH: 'MsgSlashParticipationTrustDeposit',
  PARTICIPATION_EXCLUSION: 'MsgSetParticipationExclusion',
  NETWORK_SLASH: 'MsgSlashTrustDeposit',
  CORPORATION_EXCLUSION: 'MsgSetCorporationExclusion',
  REPAYMENT: 'MsgRepaySlash',
}
const KINDS = Object.keys(MSG) as SanctionRow['kind'][]
const dOrNull = (v: string | undefined): string | null => (v === undefined ? null : decOut(dec(v)))

describe.each(WITH_SANCTIONS())('TD-QRY-13 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const all = [...w.sanctions].sort((a, b) => b.seq - a.seq)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'sanc')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const list = async (q = '', h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?limit=1024${q ? `&${q}` : ''}`, h)).sanctions
  const upTo = (h: number) => all.filter((s) => s.height <= h)

  // the item of the same event in the activity feed: the acting corporation, the signer and the message come from it
  // a proposal may carry several slashes: they share the transaction and the message index, so the entity names the event
  const itemOf = async (s: SanctionRow): Promise<any | undefined> => {
    const same = (await blockItems(fx, s.height)).filter(
      (i) =>
        i.tx_hash === s.tx_hash &&
        i.msg_index === s.msg_index &&
        i.event?.type === s.type &&
        (i.event?.module ?? null) === s.module
    )
    const key = s.vs ? `${s.vs}/${s.schema}/${s.role}` : String(s.corp)
    return same.find((i) => i.entity_key === key) ?? same[0]
  }

  async function json(s: SanctionRow): Promise<Ex> {
    const a = s.attrs
    const j = await joinsAt(fx, s.height, s.schema ? [s.schema] : [])
    const item = await itemOf(s)
    const slash = s.kind === 'ECOSYSTEM_SLASH' || s.kind === 'NETWORK_SLASH'
    const repay = s.kind === 'REPAYMENT'
    const exclusion = s.kind === 'PARTICIPATION_EXCLUSION' || s.kind === 'CORPORATION_EXCLUSION'
    const pct = item?.message?.percent
    return {
      id: undefined,
      kind: s.kind,
      origin: s.origin,
      height: String(s.height),
      time: s.time,
      tx_hash: s.tx_hash,
      msg_index: s.msg_index,
      proposal_id: s.proposal_id,
      msg: MSG[s.kind],
      msg_type_url: item ? item.msg_type_url : undefined,
      msg_type: item ? item.msg_type : undefined,
      signer: item ? item.signer : undefined,
      acting_corporation_id: item ? item.corporation_id : undefined,
      corporation_id: s.corp,
      vs_id: s.vs,
      schema_id: s.schema,
      role: s.role,
      vid: s.vs ? j.vid(s.vs) : null,
      ecosystem_id: s.schema ? j.eco(s.schema) : null,
      percent: slash && typeof pct === 'string' && pct.includes('.') ? decOut(dec(pct)) : slash ? undefined : null,
      exclude: slash ? (a.exclude === undefined ? null : a.exclude === 'true') : null,
      excluded: exclusion ? (a.excluded === undefined ? null : a.excluded === 'true') : null,
      tu_amount: slash ? dOrNull(a.tu_amount) : null,
      slashed_fiat: slash ? dOrNull(a.slashed_fiat ?? a.fiat_amount) : null,
      debt_tu: repay ? dOrNull(a.debt_tu) : null,
      debt_fiat: repay ? dOrNull(a.debt_fiat) : null,
      repay_amount: repay ? { denom: 'uvna', amount: a.repay_amount ?? '0' } : null,
      funding_account: repay ? (a.funding_account ?? null) : null,
      bar_change: a.bar_change ?? null,
    }
  }

  describe('L3347-3398 the response', () => {
    it('answers { block_height, sanctions } in the registry shape', async () => {
      const body = expectOk(await getAt(fx, L))
      expect(Object.keys(body)).toEqual(['block_height', 'sanctions'])
      expect(body.block_height).toBe(String(last))
      for (const s of body.sanctions) shape('Sanction', s)
    })

    it('one row per slash, exclusion and repay_slash event, newest first, field by field', async () => {
      const rows = await list()
      expect(rows.length).toBe(all.length)
      for (const [i, r] of rows.entries())
        expectLike(r, await json(all[i]), `${all[i].kind}#${all[i].seq}@${all[i].height}`)
    })

    it('every kind the recording holds is served, each from its event', async () => {
      const held = KINDS.filter((k) => all.some((s) => s.kind === k))
      expect(held.length).toBeGreaterThan(0)
      const rows = await list()
      for (const k of held) {
        const n = all.filter((s) => s.kind === k).length
        expect({ k, n: rows.filter((r) => r.kind === k).length }).toEqual({ k, n })
      }
    })

    it('the event behind each kind: ecosystem slash and exclusion from ac, the others from td, repayments of both forms', async () => {
      for (const s of all) {
        const want = {
          ECOSYSTEM_SLASH: 'ac/slash_participation_trust_deposit',
          PARTICIPATION_EXCLUSION: 'ac/set_participation_exclusion',
          NETWORK_SLASH: 'td/slash_trust_deposit',
          CORPORATION_EXCLUSION: 'td/set_corporation_exclusion',
          REPAYMENT: 'td/repay_slash',
        }[s.kind]
        expect(`${s.module}/${s.type}`).toBe(want)
      }
    })

    it('fields that do not apply to the kind are null, and every field is present', async () => {
      for (const r of await list()) {
        if (r.kind === 'NETWORK_SLASH' || r.kind === 'CORPORATION_EXCLUSION') {
          for (const k of ['vs_id', 'schema_id', 'role', 'vid', 'ecosystem_id']) expect(r[k]).toBeNull()
        }
        if (r.kind !== 'ECOSYSTEM_SLASH' && r.kind !== 'NETWORK_SLASH') {
          for (const k of ['percent', 'exclude', 'tu_amount', 'slashed_fiat']) expect(r[k]).toBeNull()
        }
        if (r.kind !== 'REPAYMENT') {
          for (const k of ['debt_tu', 'debt_fiat', 'repay_amount', 'funding_account']) expect(r[k]).toBeNull()
        }
        if (r.kind !== 'PARTICIPATION_EXCLUSION' && r.kind !== 'CORPORATION_EXCLUSION') expect(r.excluded).toBeNull()
      }
    })

    it('slashes carry percent, tu_amount and slashed_fiat; a repayment carries its debt and a Coin', async () => {
      for (const r of await list()) {
        if (r.kind === 'ECOSYSTEM_SLASH' || r.kind === 'NETWORK_SLASH') {
          expect(r.tu_amount).toMatch(/^[0-9]+\.[0-9]{18}$/)
          expect(r.slashed_fiat).toMatch(/^[0-9]+\.[0-9]{18}$/)
          expect(r.percent).toMatch(/^[0-9]+\.[0-9]{18}$/)
          expect(typeof r.exclude).toBe('boolean')
        }
        if (r.kind === 'REPAYMENT') {
          expect(r.debt_tu).toMatch(/^[0-9]+\.[0-9]{18}$/)
          expect(r.debt_fiat).toMatch(/^[0-9]+\.[0-9]{18}$/)
          expect(r.repay_amount.denom).toBe('uvna')
          expect(r.repay_amount.amount).toMatch(/^[0-9]+$/)
        }
      }
    })

    it('a repayment whose event has no repay_amount answers { uvna, "0" }, funding_account null when absent', async () => {
      const rows = await list()
      for (const s of all.filter((x) => x.kind === 'REPAYMENT')) {
        const r = rows.find(
          (x) => x.height === String(s.height) && x.msg_index === s.msg_index && x.kind === 'REPAYMENT'
        )
        if (s.attrs.repay_amount === undefined) expect(r.repay_amount).toEqual({ denom: 'uvna', amount: '0' })
        if (s.attrs.funding_account === undefined) expect(r.funding_account).toBeNull()
      }
    })

    it('a network-form repayment has no participation, a participation-form one has its key', async () => {
      for (const s of all.filter((x) => x.kind === 'REPAYMENT')) {
        const net = s.attrs.vs_id === undefined
        const r = (await list(`corporation_id=${s.corp}`)).find(
          (x) => x.height === String(s.height) && x.msg_index === s.msg_index
        )
        expect(r.vs_id === null).toBe(net)
        expect(r.ecosystem_id === null).toBe(net)
      }
    })

    it('the acting corporation is null for a council proposal, the proposal id names it; a transaction has none', async () => {
      for (const r of await list()) {
        if (r.origin === 'PROPOSAL') {
          expect(r.proposal_id).toMatch(/^[1-9][0-9]*$/)
        } else {
          expect(r.origin).toBe('TX')
          expect(r.proposal_id).toBeNull()
        }
      }
    })

    it('the activity-item fields are those of the matching item of the feed: message, type, signer, acting corporation', async () => {
      let found = 0
      for (const s of all) {
        const item = await itemOf(s)
        if (!item) continue
        found++
        const r = (await list()).find(
          (x) => x.height === String(s.height) && x.msg_index === s.msg_index && x.kind === s.kind && x.vs_id === s.vs
        )
        expect({
          s: s.seq,
          msg: r.msg,
          url: r.msg_type_url,
          signer: r.signer,
          acting: r.acting_corporation_id,
        }).toEqual({
          s: s.seq,
          msg: item.msg,
          url: item.msg_type_url,
          signer: item.signer,
          acting: item.corporation_id,
        })
        expect(r.msg_type).toBe(item.msg_type)
        expect(r.msg_type_url).toMatch(new RegExp(`\\.${MSG[s.kind]}$`))
      }
      expect(found).toBeGreaterThan(0)
    })

    it.each(probeHeights(w, 14).map((h) => [h]))('at height %i the rows are the events up to it', async (h) => {
      const want = upTo(h)
      const rows = await list('', h)
      expect(rows.length).toBe(want.length)
      for (const [i, r] of rows.entries()) expectLike(r, await json(want[i]), `${want[i].kind}#${want[i].seq}@${h}`)
    })

    it('At-Block-Height across each event: the row appears at its block and not the block before', async () => {
      for (const s of all.slice(0, 20)) {
        expect((await list('', s.height)).length).toBe(upTo(s.height).length)
        if (s.height - 1 >= w.firstHeight) expect((await list('', s.height - 1)).length).toBe(upTo(s.height - 1).length)
      }
    })
  })

  describe('filters', () => {
    it.each(KINDS)('kind=%s keeps the rows of that kind', async (k) => {
      const rows = await list(`kind=${k}`)
      expect(rows.length).toBe(all.filter((s) => s.kind === k).length)
      for (const r of rows) expect(r.kind).toBe(k)
    })

    it('corporation_id keeps the rows of that corporation, the owner of vs_id for an exclusion without bar_change', async () => {
      for (const c of new Set(all.map((s) => s.corp))) {
        const rows = await list(`corporation_id=${c}`)
        expect(rows.length).toBe(all.filter((s) => s.corp === c).length)
        for (const r of rows) expect(r.corporation_id).toBe(c)
      }
    })

    it('ecosystem_id keeps the rows of the participations of its schemas; rows without a participation never match', async () => {
      const eco = new Map<string, string>()
      for (const s of new Set(all.map((x) => x.schema).filter((x): x is string => x !== null)))
        eco.set(s, await ecoOfSchema(fx, s))
      for (const e of new Set(eco.values())) {
        const rows = await list(`ecosystem_id=${e}`)
        expect(rows.length).toBe(all.filter((s) => s.schema !== null && eco.get(s.schema) === e).length)
        for (const r of rows) {
          expect(r.ecosystem_id).toBe(e)
          expect(r.vs_id).not.toBeNull()
        }
      }
      expect(await list('ecosystem_id=999999')).toEqual([])
    })

    it('filters combine with AND', async () => {
      const s = all.find((x) => x.schema !== null) as SanctionRow
      const rows = await list(`kind=${s.kind}&corporation_id=${s.corp}`)
      expect(rows.length).toBe(all.filter((x) => x.kind === s.kind && x.corp === s.corp).length)
      expect(rows.length).toBeGreaterThan(0)
    })

    it('min_time is inclusive and max_time exclusive, on the block time', async () => {
      const times = [...new Set(all.map((s) => s.time))]
      const t = times[Math.floor(times.length / 2)]
      const ns = parseNs(t)
      expect((await list(`min_time=${encodeURIComponent(t)}`)).length).toBe(all.filter((s) => s.ns >= ns).length)
      expect((await list(`max_time=${encodeURIComponent(t)}`)).length).toBe(all.filter((s) => s.ns < ns).length)
      expect(
        (await list(`min_time=${encodeURIComponent(t)}&max_time=${encodeURIComponent(renderNs(ns + 1n))}`)).length
      ).toBe(all.filter((s) => s.ns === ns).length)
    })

    it('min_time later than max_time gives an empty list with 200', async () => {
      const a = encodeURIComponent(all[0].time)
      expect(await list(`min_time=${a}&max_time=${a}`)).toEqual([])
      const b = encodeURIComponent(all[all.length - 1].time)
      if (all[0].ns > all[all.length - 1].ns) expect(await list(`min_time=${a}&max_time=${b}`)).toEqual([])
    })

    it('a corporation with no event gives an empty list with 200', async () => {
      expect(await list('corporation_id=999999')).toEqual([])
    })

    it.each([
      'kind=NOPE',
      'kind=ecosystem_slash',
      'kind=',
      'corporation_id=abc',
      'corporation_id=-1',
      'ecosystem_id=abc',
      'min_time=nope',
      'max_time=2026-12-15',
      'nonsense=1',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })

    it('400 for At-Block-Height 0 and above the last block', async () => {
      expectProblem(await get(fx.api, L, at(0)), 400)
      expectProblem(await get(fx.api, L, at(last + 1)), 400)
    })
  })

  describe('pagination and sort', () => {
    paginationSuite(() => fx, L, 'sanctions')
  })
})
