// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-12 List Mints (spec L3299-3345)
import { expectLike, joinsAt, mintJson } from './_expected'
import {
  alive,
  at,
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
import type { MintRow } from './_model'
import { parseNs, renderNs } from './_recording'
import { WITH_MINTS, worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/trust-deposit/mints'

describe.each(WITH_MINTS())('TD-QRY-12 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  // newest first, as the default sort -id
  const all = [...w.mints].sort((a, b) => b.seq - a.seq)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'mints')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const list = async (q = '', h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?limit=1024${q ? `&${q}` : ''}`, h)).mints
  const json = async (m: MintRow) => mintJson(m, await joinsAt(fx, m.height, [m.schema]))
  const upTo = (h: number) => all.filter((m) => m.height <= h)
  const ids = (rows: any[]) => rows.map((r) => r.id)

  describe('L3299-3345 the response', () => {
    it('answers { block_height, mints } in the registry shape', async () => {
      const body = expectOk(await getAt(fx, L))
      expect(Object.keys(body)).toEqual(['block_height', 'mints'])
      expect(body.block_height).toBe(String(last))
      for (const m of body.mints) shape('Mint', m)
    })

    it('every mint of the recording is a row, newest first, field by field', async () => {
      const rows = await list()
      expect(rows.length).toBe(all.length)
      for (const [i, r] of rows.entries()) {
        expectLike(r, await json(all[i]), `mint #${all[i].seq}@${all[i].height}`)
        expect(r.id).toMatch(/^[1-9][0-9]*$/)
      }
    })

    it('ids increase in processing order', async () => {
      const rows = await list('sort=id')
      for (let i = 1; i < rows.length; i++) expect(BigInt(rows[i].id) > BigInt(rows[i - 1].id)).toBe(true)
      expect(rows.map((r: any) => `${r.height}/${r.msg_index}/${r.vs_id}/${r.role}/${r.minted_tu}`)).toEqual(
        [...all].reverse().map((m) => `${m.height}/${m.msg_index}/${m.vs}/${m.role}/${expectMint(m).minted_tu}`)
      )
    })

    it('encodings: heights strings, msg_index a number, amount a Coin of bare uvna, decimals with 18 digits', async () => {
      for (const r of await list()) {
        expect(r.height).toMatch(/^[1-9][0-9]*$/)
        expect(typeof r.msg_index).toBe('number')
        expect(Object.keys(r.amount).sort()).toEqual(['amount', 'denom'])
        expect(r.amount.denom).toBe('uvna')
        expect(r.amount.amount).toMatch(/^[0-9]+$/)
        for (const k of ['minted_tu', 'minted_fiat', 'tu_peg_value']) expect(r[k]).toMatch(/^[0-9]+\.[0-9]{18}$/)
        expect(r.tx_hash).toMatch(/^[0-9A-F]{64}$/)
      }
    })

    it('msg names the message that caused the mint, accreditation_id is the validated entry of a validation only', async () => {
      for (const r of await list()) {
        expect(['MsgValidateOnboarding', 'MsgRecordCredentialIssuance', 'MsgRecordCredentialPresentation']).toContain(
          r.msg
        )
        if (r.msg === 'MsgValidateOnboarding') expect(r.accreditation_id).toMatch(/^[1-9][0-9]*$/)
        else expect(r.accreditation_id).toBeNull()
      }
    })

    it('exchange_id is served: null for an onboarding mint, the id of the exchange for an exchange mint', async () => {
      for (const r of await list()) {
        expect(Object.hasOwn(r, 'exchange_id')).toBe(true)
        if (r.msg === 'MsgValidateOnboarding') expect(r.exchange_id).toBeNull()
        else expect(typeof r.exchange_id).toBe('string')
      }
    })

    it('vid is the identifier of vs_id at the block of the mint, ecosystem_id the ecosystem of the schema', async () => {
      for (const r of (await list()).slice(0, 40)) {
        const j = await joinsAt(fx, Number(r.height), [r.schema_id])
        expect(r.vid).toBe(j.vid(r.vs_id))
        expect(r.ecosystem_id).toBe(await ecoOfSchema(fx, r.schema_id))
      }
    })

    it('tu_peg_value is the peg of the mint: the value before the close of its own block', async () => {
      for (const r of await list()) {
        const h = Number(r.height)
        if (h - 1 < w.firstHeight) continue
        const before = w.epochState(h - 1).peg
        expect(BigInt(r.tu_peg_value.replace('.', ''))).toBe(before)
      }
    })

    it('a mint at a boundary block uses the peg before the close of that block', async () => {
      const closes = new Set(w.epochs.map((e) => e.height))
      for (const r of (await list()).filter((x: any) => closes.has(Number(x.height)))) {
        expect(BigInt(r.tu_peg_value.replace('.', ''))).toBe(w.epochState(Number(r.height) - 1).peg)
      }
    })

    // the three are event attributes (L3299-3345); the units are the fiat over the peg, rounded down to 18 digits
    it('minted_tu is minted_fiat over tu_peg_value rounded down', async () => {
      for (const r of await list()) {
        const tu = BigInt(r.minted_tu.replace('.', ''))
        const peg = BigInt(r.tu_peg_value.replace('.', ''))
        const v = BigInt(r.minted_fiat.replace('.', ''))
        expect(tu * peg <= v * 10n ** 18n && v * 10n ** 18n < (tu + 1n) * peg).toBe(true)
      }
    })

    it('a validation mints to up to two participations; a message that mints several rows keeps its msg_index', async () => {
      const rows = await list()
      const byBatch = new Map<string, any[]>()
      for (const r of rows)
        byBatch.set(`${r.tx_hash}/${r.msg_index}`, [...(byBatch.get(`${r.tx_hash}/${r.msg_index}`) ?? []), r])
      for (const group of byBatch.values()) {
        expect(new Set(group.map((r) => r.msg)).size).toBe(1)
        if (group[0].msg === 'MsgValidateOnboarding') expect(group.length).toBeLessThanOrEqual(2)
      }
    })

    it.each(probeHeights(w, 14).map((h) => [h]))('at height %i the rows are the mints up to it', async (h) => {
      const want = upTo(h)
      const rows = await list('', h)
      expect(ids(rows).length).toBe(want.length)
      for (const [i, r] of rows.entries()) expectLike(r, await json(want[i]), `mint #${want[i].seq}@${h}`)
    })

    it('At-Block-Height across each mint: the row appears at its block and not the block before', async () => {
      for (const m of all.slice(0, 20)) {
        const at0 = (await list('', m.height)).length
        expect(at0).toBe(upTo(m.height).length)
        if (m.height - 1 >= w.firstHeight) expect((await list('', m.height - 1)).length).toBe(upTo(m.height - 1).length)
      }
    })

    it('before the first mint the list is empty', async () => {
      const first = Math.min(...all.map((m) => m.height))
      if (first > w.firstHeight) expect(await list('', first - 1)).toEqual([])
    })
  })

  describe('filters', () => {
    const sets = (f: (m: MintRow) => string) => [...new Set(all.map(f))]

    it.each([
      'corporation',
      'vs',
      'schema',
      'role',
    ] as const)('the %s filter keeps the mints of its value', async (k) => {
      const field = { corporation: 'corp', vs: 'vs', schema: 'schema', role: 'role' }[k] as keyof MintRow
      const name = { corporation: 'corporation_id', vs: 'vs_id', schema: 'schema_id', role: 'role' }[k]
      for (const v of sets((m) => String(m[field]))) {
        const rows = await list(`${name}=${v}`)
        expect(ids(rows)).toEqual(ids((await list()).filter((r: any) => r[name] === v)))
        expect(rows.length).toBe(all.filter((m) => String(m[field]) === v).length)
      }
    })

    it('ecosystem_id keeps the mints of the schemas of the ecosystem', async () => {
      const bySchema = new Map<string, string>()
      for (const s of sets((m) => m.schema)) bySchema.set(s, await ecoOfSchema(fx, s))
      for (const eco of new Set(bySchema.values())) {
        const rows = await list(`ecosystem_id=${eco}`)
        expect(rows.length).toBe(all.filter((m) => bySchema.get(m.schema) === eco).length)
        for (const r of rows) expect(r.ecosystem_id).toBe(eco)
      }
    })

    it('tx_hash keeps the mints of the transaction', async () => {
      for (const t of sets((m) => m.tx_hash as string).filter(Boolean)) {
        const rows = await list(`tx_hash=${t}`)
        expect(rows.length).toBe(all.filter((m) => m.tx_hash === t).length)
        for (const r of rows) expect(r.tx_hash).toBe(t)
      }
    })

    it('filters combine with AND', async () => {
      const m = all[0]
      const rows = await list(`corporation_id=${m.corp}&vs_id=${m.vs}&schema_id=${m.schema}&role=${m.role}`)
      expect(rows.length).toBe(
        all.filter((x) => x.corp === m.corp && x.vs === m.vs && x.schema === m.schema && x.role === m.role).length
      )
      expect(rows.length).toBeGreaterThan(0)
      const other = ['ISSUER', 'VERIFIER', 'HOLDER'].find((r) => r !== m.role) as string
      expect(await list(`corporation_id=${m.corp}&role=${other}`)).toEqual(
        (await list()).filter((r: any) => r.corporation_id === m.corp && r.role === other)
      )
    })

    it('a value that matches nothing gives an empty list with 200', async () => {
      expect(await list('corporation_id=999999')).toEqual([])
      expect(await list('vs_id=999999')).toEqual([])
      expect(await list('schema_id=999999')).toEqual([])
      expect(await list('ecosystem_id=999999')).toEqual([])
      expect(await list(`tx_hash=${'0'.repeat(64)}`)).toEqual([])
    })

    it('min_time is inclusive and max_time exclusive, on the block time', async () => {
      const times = [...new Set(all.map((m) => m.time))]
      const t = times[Math.floor(times.length / 2)]
      const ns = parseNs(t)
      const lo = await list(`min_time=${encodeURIComponent(t)}`)
      expect(lo.length).toBe(all.filter((m) => m.ns >= ns).length)
      const hi = await list(`max_time=${encodeURIComponent(t)}`)
      expect(hi.length).toBe(all.filter((m) => m.ns < ns).length)
      const both = await list(`min_time=${encodeURIComponent(t)}&max_time=${encodeURIComponent(renderNs(ns + 1n))}`)
      expect(both.length).toBe(all.filter((m) => m.ns === ns).length)
    })

    it('min_time later than max_time gives an empty list with 200', async () => {
      const a = encodeURIComponent(all[0].time)
      const b = encodeURIComponent(all[all.length - 1].time)
      if (all[0].ns > all[all.length - 1].ns) expect(await list(`min_time=${a}&max_time=${b}`)).toEqual([])
      expect(await list(`min_time=${a}&max_time=${a}`)).toEqual([])
    })

    it('the filters read the rows of the response block: a filter at an earlier height narrows to that history', async () => {
      const m = all[all.length - 1]
      expect((await list(`corporation_id=${m.corp}`, m.height)).length).toBe(
        upTo(m.height).filter((x) => x.corp === m.corp).length
      )
    })

    it('exchange_id filters: an id no exchange has keeps nothing', async () => {
      const res = await getAt(fx, `${L}?exchange_id=5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb`)
      expect(res.status).toBe(200)
      expect(res.json.mints).toEqual([])
    })

    it.each([
      'corporation_id=abc',
      'corporation_id=-1',
      'corporation_id=1.5',
      'vs_id=abc',
      'schema_id=abc',
      'ecosystem_id=abc',
      'role=NOPE',
      'role=issuer',
      'min_time=nope',
      'max_time=nope',
      'min_time=2026-12-15',
      'tx_hash=',
      'tx_hash=ABC',
      `tx_hash=${'G'.repeat(64)}`,
      `tx_hash=${'A'.repeat(65)}`,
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
    paginationSuite(() => fx, L, 'mints')
  })
})

const expectMint = (m: MintRow) => ({ minted_tu: mintJson(m, { vid: () => '', eco: () => '', rate: null }).minted_tu })
