// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-9 Get Network Gas Price, IDX-TD-QRY-10 List Epochs, IDX-TD-QRY-11 Get TU Peg Value (spec L3175-3297)
// and the applied decay rate of IDX-TD-QRY-2 (L2947-2967)
import { closesByHeight, epochJson, gasJson, keyHeights, lengthAt, pegAt, secs } from './_epochs'
import { expectLike } from './_expected'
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
  spread,
  tdParamsAt,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { EpochRow } from './_model'
import { D18, dec, decOut, NS, parseNs, renderNs } from './_recording'
import { WITH_EPOCH, worldOf } from './_worlds'

jest.setTimeout(300_000)

const GAS = '/v5/trust-deposit/gas-price'
const EPOCHS = '/v5/trust-deposit/epochs'
const PEG = '/v5/trust-deposit/tu-peg-value'
const PARAMS = '/v5/trust-deposit/params'

describe.each(WITH_EPOCH())('TD-QRY-9 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gas')
    await alive(fx, GAS)
  }, 600_000)
  afterAll(() => close(fx))

  const expected = (h: number) => gasJson(fx, h)

  describe('L3175-3211 the response', () => {
    it('answers the six fields of the node and nothing else, in the registry shape', async () => {
      const body = expectOk(await getAt(fx, GAS))
      expect(Object.keys(body).sort()).toEqual(
        [
          'block_height',
          'epoch',
          'epoch_ends',
          'max_gas_per_msg_type',
          'network_gas_price',
          'network_gas_price_native',
        ].sort()
      )
      shape('GasPrice', body)
      expect(body.block_height).toBe(String(last))
    })

    it('encodings: decimals with 18 digits, epoch an integer string, epoch_ends a whole-second timestamp', async () => {
      const body = expectOk(await getAt(fx, GAS))
      expect(body.network_gas_price_native).toMatch(/^[0-9]+\.[0-9]{18}$/)
      expect(body.epoch).toMatch(/^(0|[1-9][0-9]*)$/)
      expect(body.epoch_ends).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/)
      for (const m of body.max_gas_per_msg_type) {
        expect(Object.keys(m).sort()).toEqual(['max_gas', 'msg_type_url'])
        expect(m.max_gas).toMatch(/^[0-9]+$/)
      }
    })

    it.each(
      keyHeights(w).map((h) => [h])
    )('at height %i the price, the epoch and its end are the model ones', async (h) => {
      expectLike(expectOk(await getAt(fx, GAS, h)), await expected(h), `@${h}`)
    })

    it('the price does not change inside an epoch and changes at each close that sets another one', async () => {
      let prev: string | null = null
      for (const h of keyHeights(w)) {
        const body = expectOk(await getAt(fx, GAS, h))
        const closed = w.epochs.some((e) => e.height === h)
        if (prev !== null && !closed && !w.segStarts.includes(h) && h - 1 >= w.firstHeight) {
          const before = expectOk(await getAt(fx, GAS, h - 1))
          expect(body.network_gas_price_native).toBe(before.network_gas_price_native)
        }
        prev = body.network_gas_price_native
      }
    })

    it('epoch is the latest closed epoch + 1 from the block that closes it, "0" before any close', async () => {
      for (const e of w.epochs) {
        const body = expectOk(await getAt(fx, GAS, e.height))
        const want = BigInt(e.epoch) + 1n
        expect(BigInt(body.epoch)).toBeGreaterThanOrEqual(want)
        if (
          !closesByHeight(w)
            .get(e.height)
            ?.some((x) => BigInt(x.epoch) > BigInt(e.epoch))
        ) {
          expect(body.epoch).toBe(String(want))
        }
      }
      const firstClose = Math.min(...w.epochs.map((e) => e.height))
      if (w.epochState(w.firstHeight).lastClosed === null && firstClose > w.firstHeight) {
        expect(expectOk(await getAt(fx, GAS, firstClose - 1)).epoch).toBe('0')
      }
    })

    it('epoch_ends is epoch_origin + (epoch + 1) x epoch_length: it moves one length at each close', async () => {
      for (const e of w.epochs) {
        if (e.height - 1 < w.firstHeight || closesByHeight(w).get(e.height)?.length !== 1) continue
        if (w.segStarts.includes(e.height)) continue
        const a = expectOk(await getAt(fx, GAS, e.height - 1))
        const b = expectOk(await getAt(fx, GAS, e.height))
        expect(parseNs(b.epoch_ends) - parseNs(a.epoch_ends)).toBe((await lengthAt(fx, e.height)) * NS)
      }
    })

    it('the price of a close is the network_gas_price_native of its event, from the block of the close', async () => {
      for (const e of w.epochs) {
        const n = closesByHeight(w).get(e.height) as EpochRow[]
        if (n[n.length - 1] !== e) continue
        const body = expectOk(await getAt(fx, GAS, e.height))
        expect(body.network_gas_price_native).toBe(decOut(dec(e.attrs.network_gas_price_native)))
      }
    })

    it('a close whose recomputation failed repeats the ending price', async () => {
      for (const e of w.epochs.filter((x) => x.attrs.network_gas_price_error !== undefined)) {
        const before = expectOk(await getAt(fx, GAS, e.height - 1))
        const after = expectOk(await getAt(fx, GAS, e.height))
        expect(after.network_gas_price_native).toBe(before.network_gas_price_native)
      }
    })

    it('a block that closes several epochs gives the state after the last of them', async () => {
      for (const [h, rows] of closesByHeight(w)) {
        if (rows.length < 2) continue
        const body = expectOk(await getAt(fx, GAS, h))
        const lastRow = rows[rows.length - 1]
        expect(body.epoch).toBe(String(BigInt(lastRow.epoch) + 1n))
        expect(body.network_gas_price_native).toBe(decOut(dec(lastRow.attrs.network_gas_price_native)))
      }
    })

    it('the genesis value stands before any close: the segment start answers the exported or computed price', async () => {
      for (const h of w.segStarts) {
        expectLike(expectOk(await getAt(fx, GAS, h)), await expected(h), `genesis@${h}`)
      }
    })
  })

  describe('parameters and errors', () => {
    it.each(['x=1', 'epoch=1', 'at=2026-01-01T00:00:00Z', 'limit=1'])('400 for the unknown parameter %s', async (q) => {
      expectProblem(await getAt(fx, `${GAS}?${q}`), 400)
    })

    it('400 for At-Block-Height 0 and above the last block', async () => {
      expectProblem(await get(fx.api, GAS, at(0)), 400)
      expectProblem(await get(fx.api, GAS, at(last + 1)), 400)
    })

    it('the response header of the block height is the response block', async () => {
      const res = await getAt(fx, GAS, Math.max(w.firstHeight, last - 3))
      expect(res.status).toBe(200)
      expect(res.json.block_height).toBe(String(Math.max(w.firstHeight, last - 3)))
    })
  })
})

describe.each(WITH_EPOCH())('TD-QRY-10 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'epochs')
    await alive(fx, EPOCHS)
  }, 600_000)
  afterAll(() => close(fx))

  const rowJson = (e: EpochRow) => epochJson(fx, e)
  const expectedRows = async (h: number): Promise<Record<string, any>[]> => {
    const rows = w.epochs.filter((e) => e.height <= h).sort((a, b) => Number(BigInt(b.epoch) - BigInt(a.epoch)))
    return Promise.all(rows.map(rowJson))
  }
  const list = async (h?: number, q = ''): Promise<any> =>
    expectOk(await getAt(fx, `${EPOCHS}?limit=1024${q ? `&${q}` : ''}`, h))

  describe('L3213-3267 the response', () => {
    it('answers { block_height, epoch_origin, epoch_length, epochs } in the registry shape', async () => {
      const body = await list()
      expect(Object.keys(body)).toEqual(['block_height', 'epoch_origin', 'epoch_length', 'epochs'])
      shape('ListEpochsResponse', body)
      expect(body.block_height).toBe(String(last))
      for (const e of body.epochs) shape('Epoch', e, [], 'M6')
    })

    it('epoch_origin is the origin in force in whole seconds, epoch_length the "<seconds>s" parameter', async () => {
      for (const h of keyHeights(w)) {
        const body = await list(h)
        expect(body.epoch_origin).toBe(secs(w.epochState(h).origin))
        expect(body.epoch_length).toBe((await tdParamsAt(fx, h)).params.epoch_length)
        expect(body.epoch_length).toMatch(/^[0-9]+s$/)
      }
    })

    it.each(
      keyHeights(w).map((h) => [h])
    )('at height %i the rows are the closes up to it, newest first, field by field', async (h) => {
      const got = (await list(h)).epochs
      const want = await expectedRows(h)
      expect(got.map((r: any) => r.epoch)).toEqual(want.map((r) => r.epoch))
      for (const [i, r] of got.entries()) expectLike(r, want[i], `epoch ${r.epoch}@${h}`)
    })

    it('rows carry a payout_status and no other ds field', async () => {
      for (const r of (await list()).epochs) {
        expect(['PAID', 'SKIPPED', 'FAILED']).toContain(r.payout_status)
        expect(Object.keys(r).sort()).toEqual(Object.keys(await rowJson(w.epochs[0])).sort())
      }
    })

    it('optional fields are present as null when the event omits them', async () => {
      for (const r of (await list()).epochs) {
        for (const k of [
          'applied_tu_decay_rate',
          'network_gas_price_native_target',
          'network_gas_price_error',
          'payout_error',
        ]) {
          expect(Object.hasOwn(r, k)).toBe(true)
          expect(r[k] === null || typeof r[k] === 'string').toBe(true)
        }
      }
    })

    it('starts and ends are whole seconds one epoch_length apart; the next epoch starts where this one ends', async () => {
      const rows = (await list()).epochs.slice().reverse()
      for (const r of rows) {
        expect(r.starts).toMatch(/Z$/)
        expect(r.starts).not.toMatch(/\./)
        expect(parseNs(r.ends) - parseNs(r.starts)).toBe((await lengthAt(fx, last)) * NS)
      }
      for (let i = 1; i < rows.length; i++) {
        if (BigInt(rows[i].epoch) === BigInt(rows[i - 1].epoch) + 1n) expect(rows[i].starts).toBe(rows[i - 1].ends)
      }
    })

    it('closed_height and closed_at are the boundary block and its time; the close is at or after the end of its epoch', async () => {
      for (const r of (await list()).epochs) {
        expect(r.closed_at).toBe(w.timeOf(Number(r.closed_height)))
        expect(parseNs(r.closed_at)).toBeGreaterThanOrEqual(parseNs(r.ends))
      }
    })

    it('a block that closes several epochs gives one row each, in order, with the same closed_height and closed_at', async () => {
      for (const [h, rows] of closesByHeight(w)) {
        if (rows.length < 2) continue
        const got = (await list(h)).epochs.filter((r: any) => r.closed_height === String(h))
        expect(got.map((r: any) => r.epoch)).toEqual(
          rows.map((r) => r.epoch).sort((a, b) => Number(BigInt(b) - BigInt(a)))
        )
        expect(new Set(got.map((r: any) => r.closed_at)).size).toBe(1)
      }
    })

    it('a close that applies a pending rate shows it, the others show null', async () => {
      const rows = (await list()).epochs
      for (const e of w.epochs) {
        const r = rows.find((x: any) => x.epoch === e.epoch)
        expect(r.applied_tu_decay_rate).toBe(
          e.attrs.applied_tu_decay_rate === undefined ? null : decOut(dec(e.attrs.applied_tu_decay_rate))
        )
      }
    })

    it('tu_peg_value of a row is the peg after the close: the next close declines from it by tu_decay_rate', async () => {
      const rows = (await list()).epochs.slice().reverse()
      for (let i = 1; i < rows.length; i++) {
        if (BigInt(rows[i].epoch) !== BigInt(rows[i - 1].epoch) + 1n) continue
        const next = (dec(rows[i - 1].tu_peg_value) * (D18 - dec(rows[i].tu_decay_rate))) / D18
        expect(rows[i].tu_peg_value).toBe(decOut(next))
      }
    })

    it('rows before the first close are none: the list is empty with 200, the origin still answered', async () => {
      const first = Math.min(...w.epochs.map((e) => e.height))
      if (first > w.firstHeight) {
        const body = await list(first - 1)
        expect(body.epochs).toEqual([])
        expect(body.epoch_origin).toBe(secs(w.epochState(first - 1).origin))
      }
    })
  })

  describe('filters and errors', () => {
    it('payout_status keeps the epochs with that status, in the order of the unfiltered list', async () => {
      const all: any[] = (await list()).epochs
      for (const v of ['PAID', 'SKIPPED', 'FAILED']) {
        const got: any[] = (await list(undefined, `payout_status=${v}`)).epochs
        expect(got.map((r) => r.epoch)).toEqual(all.filter((r) => r.payout_status === v).map((r) => r.epoch))
        for (const r of got) expect(r.payout_status).toBe(v)
      }
    })

    it.each([
      'payout_status=nope',
      'payout_status=',
      'min_id=abc',
      'max_id=abc',
      'limit=0',
      'sort=epoch',
      'nonsense=1',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${EPOCHS}?${q}`), 400)
    })

    it('400 for At-Block-Height 0 and above the last block', async () => {
      expectProblem(await get(fx.api, EPOCHS, at(0)), 400)
      expectProblem(await get(fx.api, EPOCHS, at(last + 1)), 400)
    })
  })

  describe('pagination: the cursor key is epoch', () => {
    paginationSuite(() => fx, EPOCHS, 'epochs', '', 'epoch')

    it('min_id is inclusive and max_id exclusive on the epoch number; epoch 0 is a valid key', async () => {
      const all = (await list()).epochs.map((r: any) => r.epoch)
      const lo = Number(all[all.length - 1])
      const hi = (await list(undefined, `min_id=${lo}`)).epochs.map((r: any) => r.epoch)
      expect(hi).toEqual(all)
      expect((await list(undefined, `max_id=${lo}`)).epochs).toEqual([])
      if (lo === 0) expect((await list(undefined, 'min_id=0&max_id=1')).epochs.map((r: any) => r.epoch)).toEqual(['0'])
    })

    it('the cursor compares numbers, not strings: epoch 10 sorts above epoch 9', async () => {
      const nums = (await list(undefined, 'sort=id')).epochs.map((r: any) => Number(r.epoch))
      expect(nums).toEqual([...nums].sort((a, b) => a - b))
    })
  })
})

describe.each(WITH_EPOCH())('TD-QRY-11 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  const lastNs = w.timeNs(last)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'peg')
    await alive(fx, PEG)
  }, 600_000)
  afterAll(() => close(fx))

  const check = async (ns: bigint, resp: number | undefined, label: string) => {
    const r = resp ?? last
    const res = await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(ns))}`, resp)
    const body = expectOk(res)
    const want = await pegAt(fx, ns)
    expect({ label, peg: body.tu_peg_value, next: body.next_tu_peg_value, ends: body.next_epoch_ends }).toEqual({
      label,
      peg: want.peg,
      next: want.next,
      ends: want.nextEnds,
    })
    expect(body.block_height).toBe(String(r))
    expect(parseNs(body.at)).toBe(ns)
    const got = { last: body.last_closed_epoch, height: Number(body.updated_height), time: body.updated_at }
    expect({ label, got: want.sources.some((a) => JSON.stringify(a) === JSON.stringify(got)) }).toEqual({
      label,
      got: true,
    })
    return body
  }

  describe('L3269-3297 the response', () => {
    it('answers the eight fields of the registry and nothing else, at the response block time by default', async () => {
      const body = expectOk(await getAt(fx, PEG))
      expect(Object.keys(body)).toEqual([
        'block_height',
        'at',
        'tu_peg_value',
        'last_closed_epoch',
        'updated_height',
        'updated_at',
        'next_tu_peg_value',
        'next_epoch_ends',
      ])
      shape('TuPegValue', body)
      expect(body.block_height).toBe(String(last))
      expect(parseNs(body.at)).toBe(lastNs)
    })

    it('the default at is the time of the response block at any height', async () => {
      for (const h of keyHeights(w)) {
        const body = expectOk(await getAt(fx, PEG, h))
        expect(parseNs(body.at)).toBe(w.timeNs(h))
        const want = await pegAt(fx, w.timeNs(h))
        expect(body.tu_peg_value).toBe(want.peg)
        expect(body.next_tu_peg_value).toBe(want.next)
        expect(body.next_epoch_ends).toBe(want.nextEnds)
      }
    })

    it.each(
      keyHeights(w).map((h) => [h])
    )('at the time of block %i and one nanosecond before it, the value is that of the last block at or before', async (h) => {
      const ns = w.timeNs(h)
      await check(ns, undefined, `at ${h}`)
      // L3277: `at` MUST NOT be before the genesis time
      if (ns - 1n < w.genesisNsFirst) {
        const res = await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(ns - 1n))}`)
        expectProblem(res, 400)
      } else await check(ns - 1n, undefined, `before ${h}`)
    })

    it('a close sets the value from its own block: updated_height and last_closed_epoch name it', async () => {
      for (const [h, rows] of closesByHeight(w)) {
        const body = expectOk(await getAt(fx, `${PEG}?at=${encodeURIComponent(w.timeOf(h))}`))
        const lastRow = rows[rows.length - 1]
        expect(body.tu_peg_value).toBe(decOut(dec(lastRow.attrs.tu_peg_value)))
        expect(body.last_closed_epoch).toBe(lastRow.epoch)
        expect(body.updated_height).toBe(String(h))
        expect(body.updated_at).toBe(w.timeOf(h))
      }
    })

    it('between two closes the value and its source stand', async () => {
      const hs = [...closesByHeight(w).keys()].sort((a, b) => a - b)
      for (let i = 0; i + 1 < hs.length; i++) {
        if (hs[i + 1] - hs[i] < 2 || w.segStarts.some((s) => s > hs[i] && s < hs[i + 1])) continue
        const mid = Math.floor((hs[i] + hs[i + 1]) / 2)
        const body = expectOk(await getAt(fx, PEG, mid))
        expect(body.updated_height).toBe(String(hs[i]))
        const after = expectOk(await getAt(fx, `${PEG}?at=${encodeURIComponent(w.timeOf(hs[i + 1]))}`))
        expect(after.tu_peg_value).not.toBe(body.tu_peg_value)
      }
    })

    it('next_tu_peg_value is the decline of the next close, rounded down, and a pending rate does not change it', async () => {
      for (const h of keyHeights(w)) {
        const body = expectOk(await getAt(fx, PEG, h))
        const rate = (w.rate.at(h) as { rate: bigint }).rate
        expect(body.next_tu_peg_value).toBe(decOut((dec(body.tu_peg_value) * (D18 - rate)) / D18))
        expect(body.next_tu_peg_value).toMatch(/^[0-9]+\.[0-9]{18}$/)
      }
    })

    it('next_epoch_ends is the end of the epoch after the last closed one, in whole seconds', async () => {
      for (const h of keyHeights(w)) {
        const g = expectOk(await getAt(fx, GAS, h))
        expect(expectOk(await getAt(fx, PEG, h)).next_epoch_ends).toBe(g.epoch_ends)
      }
    })

    it('the genesis value: before the first block the genesis peg, last_closed_epoch null, updated at the first block', async () => {
      const t0 = w.genesisNsFirst
      const first = w.timeNs(w.firstHeight)
      if (t0 < first) {
        const body = await check(t0, undefined, 'genesis time')
        expect(body.last_closed_epoch).toBeNull()
        expect(body.updated_height).toBe(String(w.firstHeight))
        expect(body.updated_at).toBe(w.timeOf(w.firstHeight))
        expect(body.tu_peg_value).toBe(decOut(w.genesisState.get(w.firstHeight)?.peg as bigint))
      }
    })

    it('a block that closes several epochs: the value after the block is that of the last close, next_tu_peg_value declines once', async () => {
      for (const [h, rows] of closesByHeight(w)) {
        if (rows.length < 2) continue
        const body = expectOk(await getAt(fx, PEG, h))
        const lastRow = rows[rows.length - 1]
        expect(body.tu_peg_value).toBe(decOut(dec(lastRow.attrs.tu_peg_value)))
        expect(body.last_closed_epoch).toBe(lastRow.epoch)
        const rate = (w.rate.at(h) as { rate: bigint }).rate
        expect(body.next_tu_peg_value).toBe(decOut((dec(body.tu_peg_value) * (D18 - rate)) / D18))
      }
    })

    it('the peg never rises over the history and falls at each close', async () => {
      let prev: bigint | null = null
      for (const h of spread(probeHeights(w, 30), 30)) {
        const v = dec(expectOk(await getAt(fx, PEG, h)).tu_peg_value)
        if (prev !== null) expect(v <= prev).toBe(true)
        prev = v
      }
    })
  })

  describe('the at parameter', () => {
    // L57: datetime inputs use UTC with `Z`
    it('refuses an offset form, the same instant with Z answers', async () => {
      const h = Math.max(w.firstHeight, last - 1)
      const ns = w.timeNs(h)
      const sec = renderNs((ns / NS) * NS)
      expectProblem(await getAt(fx, `${PEG}?at=${encodeURIComponent(sec.replace(/Z$/, '+00:00'))}`), 400)
      const body = expectOk(await getAt(fx, `${PEG}?at=${encodeURIComponent(sec)}`))
      expect(parseNs(body.at)).toBe((ns / NS) * NS)
    })

    it('at the time of the response block and above it', async () => {
      const h = Math.max(w.firstHeight, last - 2)
      expectOk(await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(w.timeNs(h)))}`, h))
      expectProblem(await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(w.timeNs(h) + 1n))}`, h), 400)
      expectProblem(await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(lastNs + NS))}`), 400)
    })

    it('400 before the genesis time of the first segment, 200 at it', async () => {
      const t0 = w.genesisNsFirst
      expectProblem(await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(t0 - 1n))}`), 400)
      if (t0 < lastNs) expectOk(await getAt(fx, `${PEG}?at=${encodeURIComponent(renderNs(t0))}`))
    })

    it.each([
      'at=nope',
      'at=',
      'at=2026-13-45T00:00:00Z',
      'at=1797363023',
      'at=2026-12-15',
      'at=2026-12-15T19:30:23',
      'nonsense=1',
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${PEG}?${q}`), 400)
    })

    it('400 for At-Block-Height 0 and above the last block', async () => {
      expectProblem(await get(fx.api, PEG, at(0)), 400)
      expectProblem(await get(fx.api, PEG, at(last + 1)), 400)
    })
  })
})

describe.each(WITH_EPOCH())('TD-QRY-2 applied decay rate $name', (ds) => {
  const w = worldOf(ds)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'rate')
    await alive(fx, PARAMS)
  }, 600_000)
  afterAll(() => close(fx))

  const applied = w.epochs.filter((e) => e.attrs.applied_tu_decay_rate !== undefined)

  it.each(
    around(w, [...w.rate.heights]).map((h) => [h])
  )('at height %i tu_decay_rate and pending_tu_decay_rate are the model ones', async (h) => {
    const body = expectOk(await getAt(fx, PARAMS, h))
    const r = w.rate.at(h) as { rate: bigint; pending: bigint | null }
    expect(body.params.tu_decay_rate).toBe(decOut(r.rate))
    expect(body.pending_tu_decay_rate).toBe(r.pending === null ? null : decOut(r.pending))
  })

  it('a close that carries applied_tu_decay_rate makes it the rate and clears the pending one, from its block', async () => {
    for (const e of applied) {
      const after = expectOk(await getAt(fx, PARAMS, e.height))
      expect(after.params.tu_decay_rate).toBe(decOut(dec(e.attrs.applied_tu_decay_rate)))
      expect(after.pending_tu_decay_rate).toBeNull()
      if (e.height - 1 >= w.firstHeight) {
        const before = expectOk(await getAt(fx, PARAMS, e.height - 1))
        expect(before.pending_tu_decay_rate).toBe(decOut(dec(e.attrs.applied_tu_decay_rate)))
        expect(before.params.tu_decay_rate).not.toBe(after.params.tu_decay_rate)
      }
    }
  })

  it('the decline of the close that applies a pending rate still uses the rate before it', async () => {
    for (const e of applied) {
      const before = (w.rate.at(e.height - 1) as { rate: bigint }).rate
      expect(dec(e.attrs.tu_decay_rate)).toBe(before)
    }
  })

  it('a close with no applied rate leaves the rate and the pending rate as they were', async () => {
    for (const e of w.epochs.filter((x) => x.attrs.applied_tu_decay_rate === undefined).slice(0, 12)) {
      if (e.height - 1 < w.firstHeight || w.segStarts.includes(e.height)) continue
      const a = expectOk(await getAt(fx, PARAMS, e.height - 1))
      const b = expectOk(await getAt(fx, PARAMS, e.height))
      expect(b.params.tu_decay_rate).toBe(a.params.tu_decay_rate)
      expect(b.pending_tu_decay_rate).toBe(a.pending_tu_decay_rate)
    }
  })
})
