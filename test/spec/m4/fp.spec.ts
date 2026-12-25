// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DE-QRY-7 List Fee Payments (spec L3756-3790)
import { makeAccount } from '../m1b/_expect'
import { expectLike, fpJson } from './_expected'
import { alive, close, enc, expectOk, expectProblem, type Fx, getAt, open, probeHeights, shape } from './_fixture'
import { paginationSuite } from './_listsuite'
import type { FpRow } from './_model'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/delegation/fee-payments'

describe.each(DATASETS)('DE-QRY-7 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'fp')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[q, 'limit=1024'].filter(Boolean).join('&')}&sort=id`, h)).fee_payments
  const upTo = (h: number) => w.fp.filter((r) => r.height <= h)
  const ns = (r: FpRow) => w.timeNs(r.height)

  // The rows in id order are the payments in chain order
  function expectList(api: any[], rows: FpRow[]): void {
    expect(api.map((r) => r.id).every((id, i, ids) => i === 0 || BigInt(id) > BigInt(ids[i - 1]))).toBe(true)
    expect(api.map((r) => r.tx_hash)).toEqual(rows.map((r) => r.tx_hash))
    for (const [i, r] of api.entries()) expectLike(r, fpJson(rows[i]), `${rows[i].tx_hash}`)
  }

  it('answers { fee_payments, block_height } with the response block', async () => {
    const body = expectOk(await getAt(fx, `${L}?limit=1`))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'fee_payments'])
    expect(body.block_height).toBe(String(last))
  })

  it.each(
    probeHeights(w, 10).map((h) => [h])
  )('the payments of the blocks up to height %i, in chain order', async (h) => {
    expectList(await listAt('', h), upTo(h))
  })

  it('the rows hold exactly the registry fields of the object', async () => {
    for (const r of await listAt('')) shape('FeePayment', r)
  })

  it('E1 E5 E7 times, heights, hashes and amounts use their encodings', async () => {
    for (const r of await listAt('')) {
      expect(r.id).toMatch(/^[1-9][0-9]*$/)
      expect(r.height).toMatch(/^[1-9][0-9]*$/)
      expect(r.time).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/)
      expect(r.tx_hash).toMatch(/^[0-9A-F]{64}$/)
      for (const c of r.fee) expect(c.amount).toMatch(/^[1-9][0-9]*$/)
      expect(r.fee_payer).toBe(r.fee_payer.toLowerCase())
      expect(r.fee_granter).toBe(r.fee_granter.toLowerCase())
      expect(r.grantee).toBe(r.grantee.toLowerCase())
      if (r.payer_corporation_id !== null) expect(r.payer_corporation_id).toMatch(/^[1-9][0-9]*$/)
      if (r.granter_corporation_id !== null) expect(r.granter_corporation_id).toMatch(/^[1-9][0-9]*$/)
      if (r.sponsor_corporation_id !== null) expect(r.sponsor_corporation_id).toMatch(/^[1-9][0-9]*$/)
    }
  })

  it('a transaction that names no fee granter has no row, and a rejected one has none either', async () => {
    const hashes = (await listAt('')).map((r) => r.tx_hash)
    expect(new Set(hashes).size).toBe(hashes.length)
    expect(hashes).toEqual(w.fp.map((r) => r.tx_hash))
  })

  it('L3779 a failed transaction keeps its row with failed true, the fee was paid', async () => {
    const api = await listAt('')
    expect(api.filter((r) => r.failed).map((r) => r.tx_hash)).toEqual(
      w.fp.filter((r) => r.failed).map((r) => r.tx_hash)
    )
  })

  it('A3 the grantee is the fee payer the transaction declares: its first signer unless the fee sets a payer', async () => {
    const api = await listAt('')
    for (const [i, r] of api.entries()) expect(r.grantee).toBe(w.fp[i].grantee)
  })

  it('A4 L3783 sponsor_paid is true only when fee_payer is the policy_address of sponsor_corporation_id', async () => {
    for (const r of await listAt('')) {
      if (r.sponsor_corporation_id === null) expect(r.sponsor_paid).toBe(false)
      else expect(r.sponsor_paid).toBe(r.fee_payer === w.policyOf(r.sponsor_corporation_id))
      if (r.sponsor_paid) expect(r.payer_corporation_id).toBe(r.sponsor_corporation_id)
    }
  })

  describe('filters', () => {
    const uniq = (f: (r: FpRow) => string | null) => [...new Set(w.fp.map(f).filter((x): x is string => x !== null))]

    it('fee_payer keeps the rows that account paid, upper case accepted', async () => {
      for (const p of uniq((r) => r.fee_payer).slice(0, 6)) {
        expectList(
          await listAt(`fee_payer=${p}`),
          w.fp.filter((r) => r.fee_payer === p)
        )
        expectList(
          await listAt(`fee_payer=${p.toUpperCase()}`),
          w.fp.filter((r) => r.fee_payer === p)
        )
      }
    })

    it('grantee keeps the rows whose fee was granted to that account', async () => {
      for (const g of uniq((r) => r.grantee).slice(0, 6)) {
        expectList(
          await listAt(`grantee=${g}`),
          w.fp.filter((r) => r.grantee === g)
        )
      }
    })

    it('payer_corporation_id, granter_corporation_id and sponsor_corporation_id keep their rows', async () => {
      for (const c of uniq((r) => r.payer_corporation_id).slice(0, 5)) {
        expectList(
          await listAt(`payer_corporation_id=${c}`),
          w.fp.filter((r) => r.payer_corporation_id === c)
        )
      }
      for (const c of uniq((r) => r.granter_corporation_id).slice(0, 5)) {
        expectList(
          await listAt(`granter_corporation_id=${c}`),
          w.fp.filter((r) => r.granter_corporation_id === c)
        )
      }
      for (const c of uniq((r) => r.sponsor_corporation_id).slice(0, 5)) {
        expectList(
          await listAt(`sponsor_corporation_id=${c}`),
          w.fp.filter((r) => r.sponsor_corporation_id === c)
        )
      }
      expectList(await listAt('payer_corporation_id=999999'), [])
    })

    it('a sponsored fee the sponsor did not pay is found by sponsor_corporation_id, paid or not (L3769)', async () => {
      for (const c of uniq((r) => r.sponsor_corporation_id)) {
        const api = await listAt(`sponsor_corporation_id=${c}`)
        expect(api.map((r) => r.sponsor_paid)).toEqual(
          w.fp.filter((r) => r.sponsor_corporation_id === c).map((r) => r.sponsor_paid)
        )
      }
    })

    it('min_time is inclusive and max_time exclusive, on the block time', async () => {
      const rows = w.fp.filter((_, i) => i % Math.max(1, Math.floor(w.fp.length / 8)) === 0)
      for (const r of rows) {
        const t = enc(r.time)
        expectList(
          await listAt(`min_time=${t}`),
          w.fp.filter((x) => ns(x) >= ns(r))
        )
        expectList(
          await listAt(`max_time=${t}`),
          w.fp.filter((x) => ns(x) < ns(r))
        )
        expectList(await listAt(`min_time=${t}&max_time=${t}`), [])
      }
    })

    it('filters combine with AND', async () => {
      for (const r of w.fp.slice(0, 6)) {
        expectList(
          await listAt(
            `granter_corporation_id=${r.granter_corporation_id ?? '999999'}&grantee=${r.grantee}&min_time=${enc(r.time)}`
          ),
          w.fp.filter(
            (x) => x.granter_corporation_id === r.granter_corporation_id && x.grantee === r.grantee && ns(x) >= ns(r)
          )
        )
      }
    })

    it('L3777 At-Block-Height keeps the rows of the blocks at or before the response block', async () => {
      for (const r of w.fp.slice(0, 12)) {
        expectList(await listAt('', r.height - 1), upTo(r.height - 1))
        expectList(await listAt('', r.height), upTo(r.height))
      }
    })

    it.each([
      'fee_payer=abc',
      'fee_payer=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      `fee_payer=${makeAccount(2, 'cosmos')}`,
      'grantee=abc',
      'grantee=verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      'payer_corporation_id=abc',
      'granter_corporation_id=-1',
      'sponsor_corporation_id=abc',
      'min_time=yesterday',
      'max_time=2026',
      'failed=true',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, L, 'fee_payments')
  })

  describe('the node is not asked', () => {
    it('a list of payments reads no chain-proxied value', async () => {
      fx.node.reset()
      await listAt('')
      expect(fx.node.calls).toEqual([])
    })
  })
})
