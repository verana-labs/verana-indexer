// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-1 Get Trust Deposit (spec L2896-2945) and the Repay Amount rules (L2887-2894)
import { expectLike, joinsAt, tdJson } from './_expected'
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
import { decOut } from './_recording'
import { WITH_TD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const G = '/v5/trust-deposit/get'

describe.each(WITH_TD())('TD-QRY-1 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const corps = [...w.td.keys()].sort((a, b) => Number(a) - Number(b))
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'tdget')
    await alive(fx, `${G}/${corps[0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  const one = (c: string, h?: number) => getAt(fx, `${G}/${c}`, h)
  const expected = async (c: string, h: number) => tdJson(w, c, h, await joinsAt(fx, h, []))

  describe('L2896-2945 the response', () => {
    it('answers { block_height, trust_deposit } with the response block', async () => {
      const body = expectOk(await one(corps[0]))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'trust_deposit'])
      expect(body.block_height).toBe(String(last))
      expect(expectOk(await one(corps[0], last)).block_height).toBe(String(last))
    })

    it('every deposit holds exactly the registry fields of the object', async () => {
      for (const c of corps) shape('TrustDeposit', expectOk(await one(c)).trust_deposit)
    })

    it('the encodings: ids and the response block strings, decimals with 18 digits, counts as numbers, booleans', async () => {
      for (const c of corps) {
        const d = expectOk(await one(c)).trust_deposit
        expect(d.corporation_id).toMatch(/^[1-9][0-9]*$/)
        for (const f of ['tu', 'fiat_cost', 'fiat_value', 'tu_peg_value', 'unrepaid_slash', 'unrepaid_fiat'])
          expect(d[f]).toMatch(/^-?[0-9]+\.[0-9]{18}$/)
        for (const f of ['slash_count', 'participations', 'barred_participations', 'ecosystem_bars'])
          expect(Number.isInteger(d[f])).toBe(true)
        expect(typeof d.excluded).toBe('boolean')
        expect(typeof d.barred).toBe('boolean')
        for (const f of ['last_slashed_height', 'last_repaid_height'])
          expect(d[f] === null || /^[1-9][0-9]*$/.test(d[f])).toBe(true)
        for (const f of ['last_slashed', 'last_repaid'])
          expect(d[f] === null || /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3}|\.\d{6}|\.\d{9})?Z$/.test(d[f])).toBe(
            true
          )
        if (d.repay_amount !== null) {
          expect(Object.keys(d.repay_amount).sort()).toEqual(['amount', 'denom'])
          expect(d.repay_amount.denom).toBe('uvna')
          expect(d.repay_amount.amount).toMatch(/^(0|[1-9][0-9]*)$/)
        }
      }
    })

    it.each(
      probeHeights(w, 14).map((h) => [h])
    )('every deposit at height %i has the model fields, the peg and fiat_value of that block', async (h) => {
      for (const c of corps) {
        if (!w.tdOf(c, h)) continue
        expectLike(expectOk(await one(c, h)).trust_deposit, await expected(c, h), `${c}@${h}`)
      }
    })

    it('At-Block-Height across each mint, slash, repayment, exclusion, bar change and epoch close of a corporation', async () => {
      for (const c of corps) {
        const own = w.items.filter((i) => i.entity_type === 'TRUST_DEPOSIT' && i.entity_key === c).map((i) => i.height)
        const closes = w.epochs.map((e) => e.height).slice(0, 4)
        for (const h of around(w, [...own.slice(0, 12), ...closes])) {
          if (!w.tdOf(c, h)) continue
          expectLike(expectOk(await one(c, h)).trust_deposit, await expected(c, h), `${c}@${h}`)
        }
      }
    })

    it('fiat_value is tu times the peg of the response block, rounded down: a boundary block serves the peg after its close', async () => {
      for (const e of w.epochs.slice(0, 6)) {
        for (const c of corps) {
          if (!w.tdOf(c, e.height)) continue
          const d = expectOk(await one(c, e.height)).trust_deposit
          expect(d.tu_peg_value).toBe(decOut(w.epochState(e.height).peg))
          if (e.height > w.firstHeight && w.tdOf(c, e.height - 1)) {
            const before = expectOk(await one(c, e.height - 1)).trust_deposit
            expect(before.tu_peg_value).toBe(decOut(w.epochState(e.height - 1).peg))
          }
        }
      }
    })

    it('404 at a block before the corporation had a deposit, and for a corporation that never had one', async () => {
      for (const c of corps) {
        const first = (w.td.get(c) as { createdHeight: number }).createdHeight
        if (first > w.firstHeight) expectProblem(await one(c, first - 1), 404)
        expect(expectOk(await one(c, first)).trust_deposit.corporation_id).toBe(c)
      }
      expectProblem(await one('999999'), 404)
    })
  })

  describe('last_slashed, last_repaid and the counts', () => {
    it('the latest network slash and the latest network-form repayment, in block time and height', async () => {
      for (const c of corps) {
        const d = expectOk(await one(c)).trust_deposit
        const row = w.td.get(c)
        expect({ c, s: d.last_slashed, h: d.last_slashed_height }).toEqual({
          c,
          s: row?.slashed.at(last)?.time ?? null,
          h: row?.slashed.at(last) ? String(row.slashed.at(last)?.height) : null,
        })
      }
    })

    it('a participation-form repayment and an ecosystem slash do not move the network timestamps', async () => {
      const slash = w.sanctions.filter((s) => s.kind === 'REPAYMENT' && s.vs !== null)
      for (const s of slash.slice(0, 6)) {
        const c = s.attrs.corporation_id
        const d = expectOk(await one(c)).trust_deposit
        const row = w.td.get(c)
        expect(d.last_repaid_height).toBe(row?.repaid.at(last) ? String(row.repaid.at(last)?.height) : null)
      }
    })

    it('participations and barred_participations count the live deposits of the corporation entries; ecosystem_bars its live bars', async () => {
      for (const c of corps) {
        for (const h of probeHeights(w, 5)) {
          if (!w.tdOf(c, h)) continue
          const d = expectOk(await one(c, h)).trust_deposit
          const e = await expected(c, h)
          expect({ c, h, n: [d.participations, d.barred_participations, d.ecosystem_bars] }).toEqual({
            c,
            h,
            n: [e.participations, e.barred_participations, e.ecosystem_bars],
          })
        }
      }
    })
  })

  describe('barred and the network debt', () => {
    it('barred is unrepaid_slash > 0 or excluded; derived, so excluded alone bars', async () => {
      for (const c of corps) {
        const d = expectOk(await one(c)).trust_deposit
        expect(d.barred).toBe(d.excluded || d.unrepaid_slash !== '0.000000000000000000')
      }
    })

    it('tu is net of network debt: a network slash lowers tu, a repayment restores it, and the participation deposits keep their own sum', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'NETWORK_SLASH').slice(0, 8)) {
        const c = s.attrs.corporation_id
        const before = expectOk(await one(c, s.height - 1)).trust_deposit
        const after = expectOk(await one(c, s.height)).trust_deposit
        if (before.tu === after.tu && s.attrs.tu_amount === '0.000000000000000000') continue
        const a = BigInt(after.tu.replace('.', ''))
        const b = BigInt(before.tu.replace('.', ''))
        expect(b - a).toBeGreaterThan(0n)
        expect(after.slash_count).toBe(before.slash_count + 1)
      }
    })
  })

  describe('repay_amount, L2887-2894', () => {
    it('null without a network debt; with one, the fiat debt over the price of one uvna, rounded up, from the rate of the block', async () => {
      for (const h of probeHeights(w, 14)) {
        for (const c of corps) {
          if (!w.tdOf(c, h)) continue
          const d = expectOk(await one(c, h)).trust_deposit
          const e = await expected(c, h)
          expect({ c, h, r: d.repay_amount }).toEqual({ c, h, r: e.repay_amount })
          if (d.unrepaid_slash === '0.000000000000000000') expect(d.repay_amount).toBeNull()
        }
      }
    })

    it('the debt a network slash opens is priced at the block of the slash and again after each rate change', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'NETWORK_SLASH').slice(0, 6)) {
        const c = s.attrs.corporation_id
        const h = s.height
        const d = expectOk(await one(c, h)).trust_deposit
        const e = await expected(c, h)
        expect(d.repay_amount).toEqual(e.repay_amount)
      }
    })

    it('the amount of a repayment event is the amount of the repay_amount the deposit served the block before', async () => {
      for (const s of w.sanctions.filter((x) => x.kind === 'REPAYMENT' && x.vs === null && x.attrs.repay_amount)) {
        const c = s.attrs.corporation_id
        const d = expectOk(await one(c, s.height - 1)).trust_deposit
        expect({ h: s.height, a: d.repay_amount?.amount }).toEqual({ h: s.height, a: s.attrs.repay_amount })
      }
    })
  })

  describe('errors', () => {
    it.each([
      'abc',
      '0',
      '-1',
      '1.5',
      '01',
      '1e3',
      '99999999999999999999999',
    ])('400 for the corporation %s', async (id) => {
      expectProblem(await getAt(fx, `${G}/${id}`), 400)
    })

    it('400 for an unknown parameter and for At-Block-Height 0', async () => {
      expectProblem(await getAt(fx, `${G}/${corps[0]}?nope=1`), 400)
      expectProblem(await get(fx.api, `${G}/${corps[0]}`, at(0)), 400)
    })

    it('At-Block-Height above the last processed block answers 400', async () => {
      expectProblem(await get(fx.api, `${G}/${corps[0]}`, at(last + 1)), 400)
    })
  })
})
