// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DE-QRY-6 List Sponsor Failures (spec L3725-3754)
import { makeAccount } from '../m1b/_expect'
import { expectLike, sfJson } from './_expected'
import { alive, close, enc, expectOk, expectProblem, type Fx, getAt, open, probeHeights, shape } from './_fixture'
import { paginationSuite } from './_listsuite'
import type { SfRow } from './_model'
import { DATASETS, MSG_TYPES } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const L = '/v5/delegation/sponsor-failures'

describe.each(DATASETS)('DE-QRY-6 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'sf')
    await alive(fx, L)
  }, 600_000)
  afterAll(() => close(fx))

  const listAt = async (q: string, h?: number): Promise<any[]> =>
    expectOk(await getAt(fx, `${L}?${[q, 'limit=1024'].filter(Boolean).join('&')}&sort=id`, h)).sponsor_failures
  const upTo = (h: number) => w.sf.filter((r) => r.height <= h)

  // The rows in id order are the failures in chain order
  function expectList(api: any[], rows: SfRow[]): void {
    expect(api.map((r) => r.id).every((id, i, ids) => i === 0 || BigInt(id) > BigInt(ids[i - 1]))).toBe(true)
    expect(api).toHaveLength(rows.length)
    for (const [i, r] of api.entries()) expectLike(r, sfJson(rows[i]), `${rows[i].tx_hash}/${rows[i].msg_index}`)
  }

  it('answers { sponsor_failures, block_height } with the response block', async () => {
    const body = expectOk(await getAt(fx, `${L}?limit=1`))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'sponsor_failures'])
    expect(body.block_height).toBe(String(last))
  })

  it.each(
    probeHeights(w, 9).map((h) => [h])
  )('the failures of the blocks up to height %i, in chain order', async (h) => {
    expectList(await listAt('', h), upTo(h))
  })

  it('the rows hold exactly the registry fields of the object', async () => {
    for (const r of await listAt('')) shape('SponsorFailure', r)
  })

  it('E1 E5 E7 ids, heights and amounts use their encodings; a proposal row carries its proposal id, a tx row none', async () => {
    for (const r of await listAt('')) {
      expect(r.id).toMatch(/^[1-9][0-9]*$/)
      expect(r.sponsor_corporation_id).toMatch(/^[1-9][0-9]*$/)
      expect(r.sponsored_corporation_id).toMatch(/^[1-9][0-9]*$/)
      expect(r.height).toMatch(/^[1-9][0-9]*$/)
      expect(r.time).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/)
      expect(r.tx_hash).toMatch(/^[0-9A-F]{64}$/)
      expect(['TX', 'PROPOSAL']).toContain(r.origin)
      if (r.origin === 'PROPOSAL') expect(r.proposal_id).toMatch(/^[1-9][0-9]*$/)
      else expect(r.proposal_id).toBeNull()
      expect(MSG_TYPES).toContain(r.msg_type)
      expect(r.msg_type_url).toMatch(/^\/verana\.[a-z]+\.v1\.Msg[A-Za-z]+$/)
      for (const c of r.totals) expect(c.amount).toMatch(/^[1-9][0-9]*$/)
    }
  })

  describe('filters', () => {
    const sponsors = [...new Set(w.sf.map((r) => r.sponsor))]
    const sponsoreds = [...new Set(w.sf.map((r) => r.sponsored))]
    const types = [...new Set(w.sf.map((r) => r.msg_type))]

    it('sponsor_corporation_id, sponsored_corporation_id and msg_type keep the matching rows', async () => {
      for (const s of [...sponsors, '999999'])
        expectList(
          await listAt(`sponsor_corporation_id=${s}`),
          w.sf.filter((r) => r.sponsor === s)
        )
      for (const s of [...sponsoreds, '999999'])
        expectList(
          await listAt(`sponsored_corporation_id=${s}`),
          w.sf.filter((r) => r.sponsored === s)
        )
      for (const t of [...types, MSG_TYPES[1]])
        expectList(
          await listAt(`msg_type=${t}`),
          w.sf.filter((r) => r.msg_type === t)
        )
    })

    it('filters combine with AND', async () => {
      for (const r of w.sf) {
        expectList(
          await listAt(
            `sponsor_corporation_id=${r.sponsor}&sponsored_corporation_id=${r.sponsored}&msg_type=${r.msg_type}`
          ),
          w.sf.filter((x) => x.sponsor === r.sponsor && x.sponsored === r.sponsored && x.msg_type === r.msg_type)
        )
      }
    })

    it('min_time is inclusive and max_time exclusive, on the block time', async () => {
      for (const r of w.sf) {
        const t = enc(r.time)
        const ns = (x: SfRow) => w.timeNs(x.height)
        expectList(
          await listAt(`min_time=${t}`),
          w.sf.filter((x) => ns(x) >= ns(r))
        )
        expectList(
          await listAt(`max_time=${t}`),
          w.sf.filter((x) => ns(x) < ns(r))
        )
        expectList(await listAt(`min_time=${t}&max_time=${t}`), [])
      }
    })

    it('At-Block-Height keeps the rows of the blocks at or before the response block', async () => {
      for (const r of w.sf) {
        expectList(await listAt('', r.height - 1), upTo(r.height - 1))
        expectList(await listAt('', r.height), upTo(r.height))
      }
    })

    it.each([
      'msg_type=MSG_TYPE_NOT_A_TYPE',
      'msg_type=register_verifiable_service',
      'sponsor_corporation_id=abc',
      'sponsor_corporation_id=-1',
      'sponsored_corporation_id=abc',
      'min_time=yesterday',
      'max_time=2026',
      `sponsor=${makeAccount(2)}`,
    ])('400 for %s', async (q) => {
      expectProblem(await getAt(fx, `${L}?${q}`), 400)
    })
  })

  describe('pagination', () => {
    paginationSuite(() => fx, L, 'sponsor_failures')
  })

  describe('the node is not asked', () => {
    it('a list of failures reads no chain-proxied value', async () => {
      fx.node.reset()
      await listAt('')
      expect(fx.node.calls).toEqual([])
    })
  })
})
