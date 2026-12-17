// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-TD-QRY-4 Get Participation Trust Deposit (spec L2998-3070)
import { expectLike, joinsAt, ptdJson } from './_expected'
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
  notAvailable,
  open,
  probeHeights,
  ptdKey,
  shape,
  unknownParameter,
} from './_fixture'
import type { PtdRow } from './_model'
import { WITH_PTD, worldOf } from './_worlds'

jest.setTimeout(300_000)

const G = '/v5/trust-deposit/participation'
const q = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>) => `vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`

describe.each(WITH_PTD())('TD-QRY-4 $name', (ds) => {
  const w = worldOf(ds)
  const last = w.lastHeight
  let fx: Fx
  const keys = [...new Map(w.ptd.map((r) => [ptdKey(r), r])).values()]

  beforeAll(async () => {
    fx = await open(ds, 'tdget')
    await alive(fx, `${G}?${q(keys[0])}`)
  }, 600_000)
  afterAll(() => close(fx))

  const one = (r: Pick<PtdRow, 'vs' | 'schema' | 'role'>, h?: number, extra = '') =>
    getAt(fx, `${G}?${q(r)}${extra ? `&${extra}` : ''}`, h)
  const expected = async (r: PtdRow, h: number) => {
    const row = w.ptdOf(r.vs, r.schema, r.role, h) as PtdRow
    return ptdJson(w, row, h, await joinsAt(fx, h, [r.schema]))
  }

  describe('L2998-3030 the response', () => {
    it('answers { participation_trust_deposit, tu_peg_value, block_height }', async () => {
      const body = expectOk(await one(keys[0]))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'participation_trust_deposit', 'tu_peg_value'])
      expect(body.block_height).toBe(String(last))
      shape('GetParticipationTrustDepositResponse', body)
    })

    it('every deposit holds exactly the registry fields of the object', async () => {
      for (const r of keys) shape('ParticipationTrustDeposit', expectOk(await one(r)).participation_trust_deposit)
    })

    it.each(
      probeHeights(w, 12).map((h) => [h])
    )('every key at height %i has the live deposit else the latest deleted one', async (h) => {
      for (const r of keys) {
        if (w.ptdAt(h).every((x) => ptdKey(x) !== ptdKey(r))) continue
        expectLike(expectOk(await one(r, h)).participation_trust_deposit, await expected(r, h), `${ptdKey(r)}@${h}`)
      }
    })

    it('At-Block-Height across the creation, each id added or removed, the empty end and the sweep of each deposit', async () => {
      for (const r of keys) {
        const own = w.items
          .filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT' && i.entity_key === ptdKey(r))
          .map((i) => i.height)
        const ends = w.ptd.filter((x) => ptdKey(x) === ptdKey(r) && x.end).map((x) => x.end?.height as number)
        for (const h of around(w, [...own, ...ends])) {
          if (w.ptdAt(h).every((x) => ptdKey(x) !== ptdKey(r))) continue
          expectLike(expectOk(await one(r, h)).participation_trust_deposit, await expected(r, h), `${ptdKey(r)}@${h}`)
        }
      }
    })

    it('404 at a block before the key had a deposit, and for a key that never had one', async () => {
      for (const r of keys) {
        const first = Math.min(...w.ptd.filter((x) => ptdKey(x) === ptdKey(r)).map((x) => x.createdHeight))
        if (first > w.firstHeight) expectProblem(await one(r, first - 1), 404)
      }
      expectProblem(await getAt(fx, `${G}?vs_id=999999&schema_id=1&role=ISSUER`), 404)
    })

    it('a key used again after the empty end has a new row id; the old row keeps its marker in its own block range', async () => {
      const again = keys.filter((r) => w.ptd.filter((x) => ptdKey(x) === ptdKey(r)).length > 1)
      for (const r of again) {
        const rows = w.ptd.filter((x) => ptdKey(x) === ptdKey(r))
        const ids: string[] = []
        for (const x of rows) {
          const h = x.createdHeight
          const got = expectOk(await one(r, h)).participation_trust_deposit
          ids.push(got.id)
          expect(got.deleted).toBe(false)
        }
        expect(new Set(ids).size).toBe(ids.length)
        for (let i = 1; i < ids.length; i++) expect(BigInt(ids[i]) > BigInt(ids[i - 1])).toBe(true)
      }
    })

    it('a deleted deposit answers 200 with its last state and the six marker fields, an EMPTIED one with its reason', async () => {
      for (const r of keys) {
        const row = w.ptdOf(r.vs, r.schema, r.role, last) as PtdRow
        const d = expectOk(await one(r)).participation_trust_deposit
        expect(d.deleted).toBe(!w.liveAt(row.end, last))
        expect(d.end_reason).toBe(row.end && row.end.height <= last ? row.end.reason : null)
      }
    })
  })

  describe('P1 encodings and fields of later milestones', () => {
    it('ids are strings, accreditation_ids a list of id strings, role a name', async () => {
      for (const r of keys) {
        const d = expectOk(await one(r)).participation_trust_deposit
        for (const f of ['id', 'vs_id', 'schema_id', 'corporation_id', 'ecosystem_id'])
          expect(d[f]).toMatch(/^[1-9][0-9]*$/)
        for (const a of d.accreditation_ids) expect(a).toMatch(/^[1-9][0-9]*$/)
        expect(['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'ECOSYSTEM', 'HOLDER']).toContain(d.role)
        expect(typeof d.vid).toBe('string')
      }
    })

    it.each([
      'tu',
      'fiat_cost',
      'fiat_value',
      'unrepaid_slash',
      'unrepaid_fiat',
      'slash_count',
      'excluded',
      'barred',
      'corporation_barred',
      'ecosystem_barred',
      'last_slashed',
      'last_repaid',
      'repay_amount',
    ])('%s is served from M5a2 on', async (f) => {
      expect(Object.hasOwn(expectOk(await one(keys[0])).participation_trust_deposit, f)).toBe(true)
    })

    it('trust_data is absent, not null', async () => {
      expect(Object.hasOwn(expectOk(await one(keys[0])).participation_trust_deposit, 'trust_data')).toBe(false)
    })
  })

  describe('errors', () => {
    const k = keys[0]
    it.each(['vs_id', 'schema_id', 'role'])('400 when %s is missing', async (missing) => {
      const parts = { vs_id: k.vs, schema_id: k.schema, role: k.role } as Record<string, string>
      delete parts[missing]
      const query = Object.entries(parts)
        .map(([a, b]) => `${a}=${b}`)
        .join('&')
      expectProblem(await getAt(fx, `${G}?${query}`), 400)
    })

    it.each([
      'vs_id=abc&schema_id=1&role=ISSUER',
      'vs_id=0&schema_id=1&role=ISSUER',
      'vs_id=1&schema_id=abc&role=ISSUER',
      'vs_id=1&schema_id=0&role=ISSUER',
      'vs_id=-1&schema_id=1&role=ISSUER',
      'vs_id=1&schema_id=1&role=BOGUS',
      'vs_id=1&schema_id=1&role=issuer',
      'vs_id=1&schema_id=1&role=1',
      'vs_id=1&schema_id=1&role=',
      'vs_id=1&schema_id=1&role=ISSUER&nope=1',
    ])('400 for %s', async (query) => {
      expectProblem(await getAt(fx, `${G}?${query}`), 400)
    })

    it('400 for At-Block-Height 0', async () => {
      expectProblem(await get(fx.api, `${G}?${q(k)}`, at(0)), 400)
    })

    it('400 "not available" for for_corporation_id, the one action parameter TD-QRY-4 lists (L3004)', async () => {
      const res = await one(k, undefined, 'for_corporation_id=1')
      expectProblem(res, 400)
      expect(res.json.detail).toBe(notAvailable('for_corporation_id'))
    })

    it.each([
      'trust_data=summary',
      'trust_sections=services',
      'trust_service_types=LinkedDomains',
    ])('400 unknown parameter for %s, which TD-QRY-4 does not list', async (extra) => {
      const res = await one(k, undefined, extra)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(unknownParameter(extra.split('=')[0]))
    })
  })
})
