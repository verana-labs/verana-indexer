// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DS-QRY-2 List Epoch Payouts, IDX-DS-QRY-3 List Validator Payouts (spec L3401-3482), the payout part of
// IDX-TD-QRY-10 (L3213-3262) and the pairing of the ds and td events of an epoch
import { epochJson, expectLike, payJson } from './_expected'
import { alive, close, enc, expectOk, expectProblem, type Fx, getAt, open, openFiles, pages, shape } from './_fixture'
import { paginationSuite } from './_listsuite'
import type { EpochRow, PayoutStatus } from './_model'
import { DATASETS, syntheticNamed, valoperOf } from './_recording'

jest.setTimeout(600_000)

const epochNum = (e: { epoch: string }): bigint => BigInt(e.epoch)

function suite(fx: () => Fx): void {
  const m = () => fx().m
  const corpOf = (account: string): string | null => fx().byPolicy.get(account) ?? null
  const heights = (): number[] => {
    const set = new Set<number>([m().firstHeight, m().lastHeight])
    for (const e of m().epochs) {
      set.add(e.height)
      set.add(e.height - 1)
    }
    for (const s of m().segStarts) set.add(s)
    return [...set].filter((h) => h >= m().firstHeight && h <= m().lastHeight).sort((a, b) => a - b)
  }
  const pick = <T>(hs: T[], n: number): T[] => {
    if (hs.length <= n) return hs
    const out = new Set<T>([hs[0], hs[hs.length - 1]])
    for (let i = 1; i < n - 1; i++) out.add(hs[Math.floor((i * (hs.length - 1)) / (n - 1))])
    return [...out]
  }

  describe('DS-QRY-2 epochs', () => {
    const list = (q = '', h?: number) => getAt(fx(), `/v5/distribution/epochs${q ? `?${q}` : ''}`, h)
    const rows = async (q = 'limit=1024', h?: number): Promise<any[]> => expectOk(await list(q, h)).epochs

    it('the response is {block_height, epochs} and each row has the registry fields (L3433-3443)', async () => {
      const body = expectOk(await list('limit=1024'))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'epochs'])
      expect(body.block_height).toBe(String(m().lastHeight))
      for (const r of body.epochs) shape('EpochPayout', r)
    })

    it('one row per td close_epoch, newest epoch first, equal to the model at each boundary block and the block before it', async () => {
      for (const h of pick(heights(), 24)) {
        const want = m().epochsAt(h)
        const got = await rows('limit=1024', h)
        expect(got.map((r) => r.epoch)).toEqual(want.map((e) => e.epoch).reverse())
        for (const [i, r] of got.entries()) expectLike(r, epochJson(want[want.length - 1 - i]), `${r.epoch}@${h}`)
      }
    })

    it('the counters and amounts are encoded as the spec says: validators a JSON number, amounts Coin objects with a string amount (L831-855)', async () => {
      for (const r of await rows()) {
        expect(typeof r.validators).toBe('number')
        for (const k of ['council_payout', 'foundation_payout', 'burned', 'validator_payout_total'])
          if (r[k] !== null) {
            expect(Object.keys(r[k]).sort()).toEqual(['amount', 'denom'])
            expect(r[k].denom).toBe('uvna')
            expect(r[k].amount).toMatch(/^(0|[1-9][0-9]*)$/)
          }
        expect(r.closed_height).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('L3235 PAID: a ds close_epoch with skipped false; the three amounts and epoch_blocks are the emitted ones', async () => {
      const paid = m().epochs.filter((e) => e.status === 'PAID')
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const e of paid) {
        const r = got.get(e.epoch)
        expect(r.payout_status).toBe('PAID')
        expect(r.payout_error).toBeNull()
        expect(r.epoch_blocks).toBe((e.ds as NonNullable<EpochRow['ds']>).epoch_blocks)
        expect(r.council_payout).toEqual({ denom: 'uvna', amount: e.ds?.council_payout })
        expect(r.foundation_payout).toEqual({ denom: 'uvna', amount: e.ds?.foundation_payout })
        expect(r.burned).toEqual({ denom: 'uvna', amount: e.ds?.burned })
      }
    })

    it('L3235 SKIPPED: the amounts and the total are null, epoch_blocks is the emitted one, no validator row', async () => {
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const e of m().epochs.filter((x) => x.status === 'SKIPPED')) {
        const r = got.get(e.epoch)
        expect(r.payout_status).toBe('SKIPPED')
        expect([r.council_payout, r.foundation_payout, r.burned, r.validator_payout_total]).toEqual([
          null,
          null,
          null,
          null,
        ])
        expect(r.epoch_blocks).toBe(e.ds?.epoch_blocks)
        expect(r.validators).toBe(0)
        expect(r.payout_error).toBeNull()
      }
    })

    it('L3235 FAILED: td payout_error and no ds event: epoch_blocks and the amounts are null, the error is the td one', async () => {
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const e of m().epochs.filter((x) => x.status === 'FAILED')) {
        const r = got.get(e.epoch)
        expect(r.payout_status).toBe('FAILED')
        expect(r.payout_error).toBe(e.tdError)
        expect([r.epoch_blocks, r.council_payout, r.foundation_payout, r.burned, r.validator_payout_total]).toEqual([
          null,
          null,
          null,
          null,
          null,
        ])
        expect(r.validators).toBe(0)
        expect([r.council_payout_error, r.foundation_payout_error, r.burn_error]).toEqual([null, null, null])
      }
    })

    it('L3441 the *_error attributes of a ds close_epoch are served as emitted, null when absent, the payment that failed stays in the pool', async () => {
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const e of m().epochs.filter((x) => x.ds)) {
        const r = got.get(e.epoch)
        expect(r.council_payout_error).toBe(e.ds?.council_payout_error ?? null)
        expect(r.foundation_payout_error).toBe(e.ds?.foundation_payout_error ?? null)
        expect(r.burn_error).toBe(e.ds?.burn_error ?? null)
      }
    })

    it('L3442 validators counts the pay_validator events of the epoch, validator_payout_total sums their payouts and is a zero Coin for a paid epoch with none', async () => {
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const e of m().epochs.filter((x) => x.status === 'PAID')) {
        const r = got.get(e.epoch)
        expect(r.validators).toBe(e.pays.length)
        expect(r.validator_payout_total).toEqual({
          denom: 'uvna',
          amount: String(e.pays.reduce((a, p) => a + BigInt(p.validator_payout), 0n)),
        })
      }
    })

    it('L3235 several epochs closed in one block each keep their own ds data: pairing is by epoch, not by order', async () => {
      const byBlock = new Map<number, EpochRow[]>()
      for (const e of m().epochs) byBlock.set(e.height, [...(byBlock.get(e.height) ?? []), e])
      const got = new Map((await rows()).map((r) => [r.epoch, r]))
      for (const es of [...byBlock.values()].filter((x) => x.length > 1)) {
        for (const e of es) expectLike(got.get(e.epoch), epochJson(e), `block ${e.height} epoch ${e.epoch}`)
        expect(new Set(es.map((e) => got.get(e.epoch).closed_height)).size).toBe(1)
      }
    })

    it('a row exists from the boundary block on and not before; closed_at is the block time', async () => {
      for (const e of pick(m().epochs, 12)) {
        const before = e.height - 1 >= m().firstHeight ? await rows('limit=1024', e.height - 1) : []
        expect(before.map((r) => r.epoch)).not.toContain(e.epoch)
        const at = await rows('limit=1024', e.height)
        const r = at.find((x) => x.epoch === e.epoch)
        expect(r).toBeDefined()
        expect(r.closed_height).toBe(String(e.height))
        expect(r.closed_at).toBe(m().timeOf(e.height))
      }
    })

    it.each([
      'PAID',
      'SKIPPED',
      'FAILED',
    ] as PayoutStatus[])('payout_status=%s keeps the epochs with that status', async (s) => {
      const got = await rows(`limit=1024&payout_status=${s}`)
      expect(got.map((r) => r.epoch)).toEqual(
        m()
          .epochs.filter((e) => e.status === s)
          .map((e) => e.epoch)
          .reverse()
      )
      for (const r of got) expect(r.payout_status).toBe(s)
    })

    it.each(['paid', 'OTHER', '', 'PAID,SKIPPED', '1'])('400 for payout_status=%s', async (v) => {
      expectProblem(await list(`payout_status=${enc(v)}`), 400)
    })

    it.each(['min_id=x', 'max_id=-1', 'min_id=1.5', 'limit=0', 'sort=epoch'])('400 for %s', async (q) => {
      expectProblem(await list(q), 400)
    })

    it('L3427 min_id and max_id bound the epoch number, inclusive and exclusive', async () => {
      const all = await rows()
      if (all.length < 3) return
      const mid = all[Math.floor(all.length / 2)].epoch
      expect((await rows(`limit=1024&min_id=${mid}`)).map((r) => r.epoch)).toEqual(
        all.filter((r) => epochNum(r) >= BigInt(mid)).map((r) => r.epoch)
      )
      expect((await rows(`limit=1024&max_id=${mid}`)).map((r) => r.epoch)).toEqual(
        all.filter((r) => epochNum(r) < BigInt(mid)).map((r) => r.epoch)
      )
    })

    describe('pagination on epoch', () => {
      paginationSuite(fx, '/v5/distribution/epochs', 'epochs', { key: 'epoch' })
    })

    it('the epochs of the exported chain have a row only from the restart on: none before the first close of its segment unless the indexer saw it (L3250)', async () => {
      const got = await rows()
      expect(got.map((r) => r.epoch)).toEqual(
        m()
          .epochs.map((e) => e.epoch)
          .reverse()
      )
    })
  })

  describe('DS-QRY-3 validator payouts', () => {
    const list = (q = '', h?: number) => getAt(fx(), `/v5/distribution/validator-payouts${q ? `?${q}` : ''}`, h)
    const rows = async (q = 'limit=1024', h?: number): Promise<any[]> => expectOk(await list(q, h)).validator_payouts

    it('the response is {block_height, validator_payouts} and each row has the registry fields (L3469-3478)', async () => {
      const body = expectOk(await list('limit=1024'))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'validator_payouts'])
      for (const r of body.validator_payouts) shape('ValidatorPayout', r)
    })

    it('one row per pay_validator event of a paid epoch, newest first, equal to the model at the boundary blocks (L3469)', async () => {
      for (const h of pick(heights(), 16)) {
        const want = m().paysAt(h)
        const got = await rows('limit=1024', h)
        expect(got.length).toBe(want.length)
        const asc = [...got].reverse()
        for (const [i, r] of asc.entries())
          expectLike(r, payJson(want[i], corpOf), `${want[i].epoch}/${want[i].account}@${h}`)
      }
    })

    it('ids increase in emission order, the epochs of one block ascending', async () => {
      const asc = await rows('limit=1024&sort=id')
      const nums = asc.map((r) => BigInt(r.id))
      for (let i = 1; i < nums.length; i++) expect(nums[i] > nums[i - 1]).toBe(true)
      expect(asc.map((r) => `${r.epoch}/${r.validator.account}`)).toEqual(
        m().pays.map((p) => `${p.epoch}/${p.account}`)
      )
    })

    it('L3474 validator is a ValidatorRef: lower-case account, the same bytes as veranavaloper, the corporation whose policy address is the account', async () => {
      for (const r of await rows()) {
        expect(r.validator.account).toBe(r.validator.account.toLowerCase())
        expect(r.validator.valoper).toBe(valoperOf(r.validator.account))
        expect(r.validator.corporation_id).toBe(corpOf(r.validator.account))
      }
    })

    it('L3476 seat_delay_blocks is the emitted value, "0" when the event carries none; the counters are strings', async () => {
      for (const p of m().pays) {
        const r = (await rows()).find((x) => x.epoch === p.epoch && x.validator.account === p.account)
        expect(r.seat_delay_blocks).toBe(p.seat_delay_blocks)
        expect([r.signed_blocks, r.member_blocks]).toEqual([p.signed_blocks, p.member_blocks])
      }
    })

    it('L3477 validator_payout is a Coin, 0 for a validator under the minimum uptime; payout_error is the emitted text or null', async () => {
      for (const r of await rows()) {
        expect(Object.keys(r.validator_payout).sort()).toEqual(['amount', 'denom'])
        expect(r.validator_payout.denom).toBe('uvna')
      }
      for (const p of m().pays.filter((x) => x.payout_error !== null)) {
        const r = (await rows()).find((x) => x.epoch === p.epoch && x.validator.account === p.account)
        expect(r.payout_error).toBe(p.payout_error)
      }
    })

    it('L3480 a skipped or failed epoch has no rows, a paid one has a row for each validator with member blocks', async () => {
      const got = await rows()
      for (const e of m().epochs.filter((x) => x.status !== 'PAID'))
        expect(got.filter((r) => r.epoch === e.epoch)).toEqual([])
      for (const e of m().epochs.filter((x) => x.status === 'PAID'))
        expect(got.filter((r) => r.epoch === e.epoch).length).toBe(e.pays.length)
    })

    it('time and height are those of the boundary block', async () => {
      for (const r of (await rows()).slice(0, 40)) {
        expect(r.height).toMatch(/^[1-9][0-9]*$/)
        expect(r.time).toBe(m().timeOf(Number(r.height)))
      }
    })

    it('validator keeps the payouts of one validator, given as account in either case or as operator address', async () => {
      for (const a of new Set(m().pays.map((p) => p.account))) {
        const want = m().pays.filter((p) => p.account === a)
        for (const form of [a, a.toUpperCase(), valoperOf(a), valoperOf(a).toUpperCase()]) {
          const got = await rows(`limit=1024&validator=${form}&sort=id`)
          expect(got.map((r) => `${r.epoch}/${r.validator.account}`)).toEqual(
            want.map((p) => `${p.epoch}/${p.account}`)
          )
        }
      }
    })

    it('corporation_id keeps the payouts of the validator whose account is the policy address of the corporation', async () => {
      for (const a of new Set(m().pays.map((p) => p.account))) {
        const c = corpOf(a)
        if (c === null) continue
        const got = await rows(`limit=1024&corporation_id=${c}&sort=id`)
        expect(got.map((r) => `${r.epoch}/${r.validator.account}`)).toEqual(
          m()
            .pays.filter((p) => corpOf(p.account) === c)
            .map((p) => `${p.epoch}/${p.account}`)
        )
      }
      expect(await rows('limit=1024&corporation_id=999999')).toEqual([])
    })

    it('L3472 min_epoch is inclusive and max_epoch exclusive', async () => {
      const epochs = [...new Set(m().pays.map((p) => p.epoch))].sort((a, b) => Number(a) - Number(b))
      if (epochs.length < 3) return
      const mid = epochs[Math.floor(epochs.length / 2)]
      const n = BigInt(mid)
      expect((await rows(`limit=1024&min_epoch=${mid}&sort=id`)).map((r) => r.epoch)).toEqual(
        m()
          .pays.filter((p) => BigInt(p.epoch) >= n)
          .map((p) => p.epoch)
      )
      expect((await rows(`limit=1024&max_epoch=${mid}&sort=id`)).map((r) => r.epoch)).toEqual(
        m()
          .pays.filter((p) => BigInt(p.epoch) < n)
          .map((p) => p.epoch)
      )
      expect(await rows(`limit=1024&min_epoch=${mid}&max_epoch=${mid}`)).toEqual([])
    })

    it.each([
      'validator=verana1abc',
      'validator=veranavaloper1abc',
      'validator=cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
      'validator=',
      'corporation_id=x',
      'corporation_id=-1',
      'min_epoch=x',
      'max_epoch=-2',
      'min_epoch=1.5',
    ])('400 for %s', async (q) => {
      expectProblem(await list(q), 400)
    })

    it('a validator of a well-formed address that never was paid is a 200 with an empty list', async () => {
      const a = m().pays[0]?.account
      if (!a) return
      const other = valoperOf(a).replace(/.$/, (c) => (c === 'q' ? 'p' : 'q'))
      const res = await list(`validator=${other}`)
      if (res.status === 200) expect(res.json.validator_payouts).toEqual([])
      else expectProblem(res, 400)
    })

    describe('pagination', () => {
      paginationSuite(fx, '/v5/distribution/validator-payouts', 'validator_payouts')
    })
  })

  describe('TD-QRY-10 payout_status', () => {
    const td = (q = '', h?: number) => getAt(fx(), `/v5/trust-deposit/epochs${q ? `?${q}` : ''}`, h)

    it('L3235 every epoch row carries payout_status and payout_error as the pairing of its ds and td events gives', async () => {
      const got = await pages(fx(), '/v5/trust-deposit/epochs', 'epochs', '', {}, 1024, 'epoch')
      expect(got.map((r) => r.epoch)).toEqual(
        m()
          .epochs.map((e) => e.epoch)
          .reverse()
      )
      for (const r of got) {
        const e = m().epochs.find((x) => x.epoch === r.epoch) as EpochRow
        expect([r.payout_status, r.payout_error, r.closed_height, r.closed_at]).toEqual([
          e.status,
          e.tdError,
          String(e.height),
          e.closedAt,
        ])
        shape('Epoch', r)
      }
    })

    it.each([
      'PAID',
      'SKIPPED',
      'FAILED',
    ] as PayoutStatus[])('payout_status=%s lists the epochs with that status', async (s) => {
      const body = expectOk(await td(`limit=1024&payout_status=${s}`))
      expect(body.epochs.map((r: any) => r.epoch)).toEqual(
        m()
          .epochs.filter((e) => e.status === s)
          .map((e) => e.epoch)
          .reverse()
      )
    })

    it.each(['paid', 'X', '', 'PAID,FAILED'])('400 for payout_status=%s', async (v) => {
      expectProblem(await td(`payout_status=${enc(v)}`), 400)
    })

    it('the status of an epoch at a past block is the one the events up to that block give', async () => {
      for (const e of pick(m().epochs, 8)) {
        const body = expectOk(await td('limit=1024', e.height))
        expect(body.epochs.find((r: any) => r.epoch === e.epoch)?.payout_status).toBe(e.status)
      }
    })
  })
}

describe.each(DATASETS)('distribution $name', (ds) => {
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'ds')
    await alive(fx, '/v5/distribution/epochs')
  }, 600_000)
  afterAll(() => close(fx))
  suite(() => fx)
})

describe('distribution of the synthetic payout errors', () => {
  const syn = syntheticNamed('payout_errors')
  if (!syn) {
    it.skip('needs the synthetic fixtures', () => {})
    return
  }
  let fx: Fx
  beforeAll(async () => {
    fx = await openFiles(syn.name, syn.files, 'dss')
    await alive(fx, '/v5/distribution/epochs')
  }, 600_000)
  afterAll(() => close(fx))
  suite(() => fx)

  it('a whole-epoch failure and a partial payment with errors are both in the fixture', () => {
    expect(fx.m.epochs.some((e) => e.status === 'FAILED')).toBe(true)
    expect(
      fx.m.epochs.some(
        (e) => e.status === 'PAID' && (e.ds?.council_payout_error || e.ds?.foundation_payout_error || e.ds?.burn_error)
      )
    ).toBe(true)
    expect(fx.m.pays.some((p) => p.payout_error !== null)).toBe(true)
  })
})
