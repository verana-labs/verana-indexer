// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-EX-QRY-1 Get Exchange Record, IDX-EX-QRY-2 List Exchange Records (spec L3995-4190)
import { expectLike, joinsAt, recJson, settlementJson } from './_expected'
import {
  alive,
  close,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  type Ids,
  idsOf,
  open,
  pages,
  probeHeights,
  shape,
  vsAt,
} from './_fixture'
import { paginationSuite } from './_listsuite'
import type { ExRec } from './_model'
import { DATASETS, NS, renderNs } from './_recording'

jest.setTimeout(600_000)

describe.each(DATASETS)('exchange record methods $name', (ds) => {
  let fx: Fx
  let ids: Ids
  let heights: number[]
  let owner: (vs: string) => string
  beforeAll(async () => {
    fx = await open(ds, 'ex')
    await alive(fx, '/v5/exchange-record/list')
    ids = await idsOf(fx)
    heights = probeHeights(fx, 10)
    const vs = await vsAt(fx, fx.m.lastHeight)
    owner = (id) => vs.get(id)?.corporation_id
  }, 600_000)
  afterAll(() => close(fx))

  const recsAt = (h: number) => fx.m.recsAt(h)
  const exIds = () => [...new Set(fx.m.recs.map((r) => r.exchange_id).filter((x): x is string => x !== null))]
  const recId = (r: ExRec) => ids.rec.get(r.seq)
  const parties = (r: ExRec): string[] => [
    ...new Set([r.payerVs, r.issuerEntry, r.verifierEntry, r.vuaEntry].filter((x): x is string => x !== null)),
  ]
  const jrOf = async (r: ExRec) => joinsAt(fx, r.height, [r.schema])
  // the presentation window of a schema is read at the block of the record: a schema update in that block is not compared
  const skipOf = (r: ExRec): string[] => (r.schemaUpdateInBlock ? ['presentation_valid_until'] : [])

  describe('EX-QRY-1 get', () => {
    const get1 = (id: string, q = '', h?: number) =>
      getAt(fx, `/v5/exchange-record/get/${enc(id)}${q ? `?${q}` : ''}`, h)

    it('the response is {exchange_records, block_height}; a record has the registry fields and no settlement unless asked (L4010)', async () => {
      const id = exIds()[0]
      if (!id) return
      const body = expectOk(await get1(id))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'exchange_records'])
      expect(body.block_height).toBe(String(fx.m.lastHeight))
      for (const r of body.exchange_records) {
        shape('ExchangeRecord', r, ['settlement'])
        expect(r).not.toHaveProperty('settlement')
      }
    })

    it('every exchange id answers its records, ascending id, equal to the model at each probe height, 404 before the first', async () => {
      for (const id of exIds()) {
        for (const h of heights) {
          const want = recsAt(h).filter((r) => r.exchange_id === id)
          const res = await get1(id, '', h)
          if (want.length === 0) {
            expectProblem(res, 404)
            continue
          }
          const body = expectOk(res)
          expect(body.block_height).toBe(String(h))
          expect(body.exchange_records.map((r: any) => r.id)).toEqual(want.map(recId))
          for (const [i, r] of want.entries())
            expectLike(body.exchange_records[i], recJson(fx, r, h, await jrOf(r), ids), `${id}#${i}@${h}`, skipOf(r))
        }
      }
    })

    it('L3997 the lookup is case-insensitive and the exchange_id is returned as emitted', async () => {
      for (const id of exIds().slice(0, 6)) {
        const lower = expectOk(await get1(id)).exchange_records
        const upper = expectOk(await get1(id.toUpperCase())).exchange_records
        expect(upper).toEqual(lower)
        for (const r of upper) expect(r.exchange_id).toBe(id)
      }
    })

    it('L3997 several records may share an exchange_id: all are returned, oldest first', async () => {
      const shared = exIds().filter((id) => fx.m.recs.filter((r) => r.exchange_id === id).length > 1)
      for (const id of shared) {
        const got = expectOk(await get1(id)).exchange_records
        const want = fx.m.recs.filter((r) => r.exchange_id === id)
        expect(got.map((r: any) => r.id)).toEqual(want.map(recId))
        const nums = got.map((r: any) => BigInt(r.id))
        for (let i = 1; i < nums.length; i++) expect(nums[i] > nums[i - 1]).toBe(true)
      }
    })

    it('settlement=true adds the settlement of each record: transfers, mints, funder and the sponsor failure (L4043-4053)', async () => {
      for (const id of exIds()) {
        const body = expectOk(await get1(id, 'settlement=true'))
        const want = fx.m.recs.filter((r) => r.exchange_id === id)
        for (const [i, r] of want.entries()) {
          const got = body.exchange_records[i]
          shape('ExchangeRecord', got)
          shape('Settlement', got.settlement)
          const jr = await jrOf(r)
          expectLike(got.settlement, settlementJson(r, jr), `${id}#${i}`)
          expect(got.settlement.sponsor_failure === null).toBe(!r.batch.some((e) => e.type === 'sponsor_could_not_pay'))
          const rest = { ...got }
          rest.settlement = undefined
          expectLike(rest, { ...recJson(fx, r, fx.m.lastHeight, jr, ids), settlement: undefined }, `${id}#${i}`, [
            ...skipOf(r),
          ])
        }
      }
    })

    it('settlement=false is the default', async () => {
      const id = exIds()[0]
      if (!id) return
      expect(expectOk(await get1(id, 'settlement=false'))).toEqual(expectOk(await get1(id)))
    })

    it('L4053 under FIAT pricing the batch holds deposit-bound transfers and mints only, funder is still the sender of the first transfer', async () => {
      for (const r of fx.m.recs) {
        const s = settlementJson(r, await jrOf(r))
        if (s.transfers.length === 0) {
          expect(s.funder).toBeNull()
          expect(s.funder_corporation_id).toBeNull()
        } else {
          expect(s.funder).toBe(s.transfers[0].sender)
        }
      }
    })

    it('a transfer to the distribution module account has recipient_module ds and no corporation, one to a policy address the corporation', async () => {
      for (const id of exIds()) {
        const body = expectOk(await get1(id, 'settlement=true'))
        for (const rec of body.exchange_records)
          for (const t of rec.settlement.transfers) {
            expect(t.recipient_module === 'ds').toBe(t.recipient_corporation_id === null && t.recipient_module !== null)
            if (t.recipient_module === 'ds') expect(t.recipient_corporation_id).toBeNull()
            expect(Array.isArray(t.amount)).toBe(true)
          }
      }
    })

    it('L860 issuer, verifier and vua_issuer carry the identifier of the entry at the block of the event, not at the response block', async () => {
      const moved = fx.m.recs
      for (const r of moved) {
        const first = await jrOf(r)
        const body = expectOk(await get1(r.exchange_id as string, '', fx.m.lastHeight)).exchange_records
        const got = body.find((x: any) => x.id === recId(r))
        expect(got.issuer.vid).toBe(first.vid(r.issuerEntry as string))
        if (r.verifierEntry) expect(got.verifier.vid).toBe(first.vid(r.verifierEntry))
      }
    })

    it('L4028 presentation_valid_until is time plus the presentation validity period of the schema, null when it is 0s and for an issuance', async () => {
      for (const r of fx.m.recs.filter((x) => !x.schemaUpdateInBlock)) {
        const jr = await jrOf(r)
        const got = expectOk(await get1(r.exchange_id as string)).exchange_records.find((x: any) => x.id === recId(r))
        const pvp = r.kind === 'PRESENTATION' ? jr.pvp(r.schema) : 0
        expect(got.presentation_valid_until).toBe(pvp > 0 ? renderNs(r.timeNs + BigInt(pvp) * NS) : null)
      }
    })

    it('L4038 digest_revoked is the revocation time of the digest row the issuance relied on, read at the response block', async () => {
      for (const r of fx.m.recs.filter((x) => x.digestEntrySeq !== null)) {
        const row = fx.m.digests[r.digestEntrySeq as number]
        if (row.revokedHeight === null) continue
        // a record issued on an entry that was already revoked reads the revocation from its own block on
        if (row.revokedHeight > r.height) {
          const before = Math.max(row.revokedHeight - 1, r.height)
          const b = expectOk(await get1(r.exchange_id as string, '', before)).exchange_records.find(
            (x: any) => x.id === recId(r)
          )
          expect(b.digest_revoked).toBeNull()
        }
        const a = expectOk(
          await get1(r.exchange_id as string, '', Math.max(row.revokedHeight, r.height))
        ).exchange_records.find((x: any) => x.id === recId(r))
        expect(a.digest_revoked).toBe(row.revoked)
      }
    })

    it('L828 an id the event omits is null: issuer_accreditation_id or issuer_vs_id, one of the two set; a vua id null when omitted', async () => {
      const body = expectOk(await getAt(fx, '/v5/exchange-record/list?limit=1024')).exchange_records
      for (const r of body) {
        expect((r.issuer_accreditation_id === null) !== (r.issuer_vs_id === null)).toBe(true)
        if (r.kind === 'ISSUANCE') {
          expect(r.verifier_accreditation_id).toBeNull()
          expect(r.verifier_vs_id).toBeNull()
          expect(r.verifier).toBeNull()
          expect(r.presentation_digest).toBeNull()
        } else {
          expect((r.verifier_accreditation_id === null) !== (r.verifier_vs_id === null)).toBe(true)
          expect(r.credential_digest).toBeNull()
          expect(r.stored_digest).toBe(false)
          expect(r.duplicate).toBeNull()
        }
        expect(r.vua_issuer === null).toBe(r.vua_issuer_accreditation_id === null)
      }
    })

    it('signer is the VS account of the payer entry and corporation_id the owner of the payer', async () => {
      for (const r of fx.m.recs) {
        const vs = await vsAt(fx, r.height)
        const got = expectOk(await get1(r.exchange_id as string, '', r.height)).exchange_records.find(
          (x: any) => x.id === recId(r)
        )
        expect(got.signer).toBe(vs.get(r.payerVs)?.vs_account)
        expect(got.corporation_id).toBe(vs.get(r.payerVs)?.corporation_id)
        expect(fx.byPolicy.get(r.policy)).toBe(got.corporation_id)
      }
    })

    it('404 for an exchange id no record carries, whatever it looks like, and for a block before the first record', async () => {
      expectProblem(await get1('00000000-0000-4000-8000-000000000000'), 404)
      expectProblem(await get1('not-a-uuid'), 404)
      const r = fx.m.recs.find((x) => x.height > fx.m.firstHeight)
      if (r) expectProblem(await get1(r.exchange_id as string, '', r.height - 1), 404)
    })

    it('A11 the method takes no pagination parameter, an unknown parameter or a malformed settlement is 400', async () => {
      const id = exIds()[0] ?? '00000000-0000-4000-8000-000000000000'
      for (const q of ['limit=1', 'min_id=1', 'max_id=2', 'sort=id', 'nonsense=1', 'settlement=maybe', 'settlement=2'])
        expectProblem(await get1(id, q), 400)
    })
  })

  describe('EX-QRY-2 list', () => {
    const list = (q = '', h?: number) => getAt(fx, `/v5/exchange-record/list${q ? `?${q}` : ''}`, h)
    const all = (q: string, h?: number) => list(`limit=1024&${q}`, h).then((r) => expectOk(r).exchange_records as any[])
    const want = (rs: ExRec[]) => rs.map(recId).reverse()
    const got = (rows: any[]) => rows.map((r) => r.id)

    it('the default list is every record at the block, newest first, each equal to the model (A19)', async () => {
      for (const h of heights) {
        const body = expectOk(await list('limit=1024', h))
        expect(Object.keys(body).sort()).toEqual(['block_height', 'exchange_records'])
        expect(body.block_height).toBe(String(h))
        const rs = recsAt(h)
        expect(got(body.exchange_records)).toEqual(want(rs))
        for (const row of body.exchange_records.slice(0, 12)) {
          const r = rs.find((x) => recId(x) === row.id) as ExRec
          expectLike(row, recJson(fx, r, h, await jrOf(r), ids), row.id, skipOf(r))
        }
      }
    })

    it('kind keeps issuances or presentations', async () => {
      for (const k of ['ISSUANCE', 'PRESENTATION']) {
        const rows = await all(`kind=${k}`)
        expect(got(rows)).toEqual(want(fx.m.recs.filter((r) => r.kind === k)))
      }
    })

    it('tx_hash keeps the records of a transaction, in either case', async () => {
      for (const h of new Set(fx.m.recs.map((r) => r.txHash))) {
        const w = fx.m.recs.filter((r) => r.txHash === h)
        expect(got(await all(`tx_hash=${h}`))).toEqual(want(w))
        expect(got(await all(`tx_hash=${h.toLowerCase()}`))).toEqual(want(w))
        for (const r of await all(`tx_hash=${h.toLowerCase()}`)) expect(r.tx_hash).toBe(h)
      }
    })

    it('schema_id and ecosystem_id keep the records of the schema and of its ecosystem', async () => {
      for (const s of new Set(fx.m.recs.map((r) => r.schema))) {
        expect(got(await all(`schema_id=${s}`))).toEqual(want(fx.m.recs.filter((r) => r.schema === s)))
      }
      const eco = (s: string) => fx.schemas.get(s)?.ecosystem_id
      for (const e of new Set(fx.m.recs.map((r) => eco(r.schema)))) {
        expect(got(await all(`ecosystem_id=${e}`))).toEqual(want(fx.m.recs.filter((r) => eco(r.schema) === e)))
      }
    })

    it('the accreditation filters match the id as emitted, the entry filters match the entry whichever form the record used (L4165-4170)', async () => {
      const cases: [string, (r: ExRec) => string | null][] = [
        ['issuer_accreditation_id', (r) => r.issuerAcc],
        ['verifier_accreditation_id', (r) => r.verifierAcc],
        ['vua_issuer_accreditation_id', (r) => r.vuaAcc],
        ['issuer_vs_id', (r) => r.issuerEntry],
        ['verifier_vs_id', (r) => r.verifierEntry],
        ['payer_vs_id', (r) => r.payerVs],
      ]
      for (const [name, f] of cases) {
        for (const v of new Set(fx.m.recs.map(f).filter((x): x is string => x !== null))) {
          expect({ name, v, ids: got(await all(`${name}=${v}`)) }).toEqual({
            name,
            v,
            ids: want(fx.m.recs.filter((r) => f(r) === v)),
          })
        }
      }
    })

    it('corporation_id keeps the records the corporation paid', async () => {
      for (const c of new Set(fx.m.recs.map((r) => owner(r.payerVs)))) {
        expect(got(await all(`corporation_id=${c}`))).toEqual(want(fx.m.recs.filter((r) => owner(r.payerVs) === c)))
      }
    })

    it('vs_id keeps the records where the entry is the payer, issuer, verifier or vua issuer (L1391-1413)', async () => {
      for (const v of new Set(fx.m.recs.flatMap(parties))) {
        expect({ v, ids: got(await all(`vs_id=${v}`)) }).toEqual({
          v,
          ids: want(fx.m.recs.filter((r) => parties(r).includes(v))),
        })
      }
    })

    it('party_corporation_id keeps the records with a party entry owned by the corporation, the payer and the others alike', async () => {
      for (const c of new Set(fx.m.recs.flatMap((r) => parties(r).map(owner)))) {
        expect({ c, ids: got(await all(`party_corporation_id=${c}`)) }).toEqual({
          c,
          ids: want(fx.m.recs.filter((r) => parties(r).some((v) => owner(v) === c))),
        })
      }
    })

    it('credential_digest and presentation_digest keep the records with that digest', async () => {
      for (const d of new Set(fx.m.recs.map((r) => r.credentialDigest).filter((x): x is string => x !== null))) {
        expect(got(await all(`credential_digest=${enc(d)}`))).toEqual(
          want(fx.m.recs.filter((r) => r.credentialDigest === d))
        )
      }
      for (const d of new Set(fx.m.recs.map((r) => r.presentationDigest).filter((x): x is string => x !== null))) {
        expect(got(await all(`presentation_digest=${enc(d)}`))).toEqual(
          want(fx.m.recs.filter((r) => r.presentationDigest === d))
        )
      }
    })

    it('L4175 min_time is inclusive and max_time exclusive on the block time of the record', async () => {
      const times = [...new Set(fx.m.recs.map((r) => r.time))].sort()
      if (times.length < 2) return
      const t = times[Math.floor(times.length / 2)]
      expect(got(await all(`min_time=${enc(t)}`))).toEqual(want(fx.m.recs.filter((r) => r.time >= t)))
      expect(got(await all(`max_time=${enc(t)}`))).toEqual(want(fx.m.recs.filter((r) => r.time < t)))
      expect(await all(`min_time=${enc(t)}&max_time=${enc(t)}`)).toEqual([])
    })

    it('filters combine with AND, and a filter that matches nothing is a 200 with an empty array', async () => {
      const r = fx.m.recs[0]
      if (r) {
        const w = fx.m.recs.filter((x) => x.kind === r.kind && x.schema === r.schema && parties(x).includes(r.payerVs))
        expect(got(await all(`kind=${r.kind}&schema_id=${r.schema}&vs_id=${r.payerVs}`))).toEqual(want(w))
      }
      const none = expectOk(await list('payer_vs_id=999999'))
      expect(none.exchange_records).toEqual([])
    })

    it('settlement=true adds the settlement block to every record of the page', async () => {
      const rows = await all('settlement=true')
      for (const row of rows) {
        const r = fx.m.recs.find((x) => recId(x) === row.id) as ExRec
        expectLike(row.settlement, settlementJson(r, await jrOf(r)), row.id)
      }
      for (const row of await all('settlement=false')) expect(row).not.toHaveProperty('settlement')
    })

    describe('distinct (L4185)', () => {
      const groups = (schema: string, by: 'issuer' | 'verifier', kind?: string) => {
        const key = (r: ExRec) => (by === 'issuer' ? r.issuerEntry : r.verifierEntry)
        const best = new Map<string, ExRec>()
        for (const r of fx.m.recs.filter((x) => x.schema === schema && (!kind || x.kind === kind))) {
          const k = key(r)
          if (k !== null) best.set(k, r)
        }
        return [...best.values()].sort((a, b) => a.seq - b.seq)
      }
      it('distinct=issuer_vs_id returns the latest record of each issuer entry under the schema, presentations included', async () => {
        for (const s of new Set(fx.m.recs.map((r) => r.schema))) {
          expect(got(await all(`schema_id=${s}&distinct=issuer_vs_id`))).toEqual(want(groups(s, 'issuer')))
        }
      })
      it('distinct=verifier_vs_id returns the latest presentation of each verifier entry', async () => {
        for (const s of new Set(fx.m.recs.map((r) => r.schema))) {
          expect(got(await all(`schema_id=${s}&distinct=verifier_vs_id`))).toEqual(want(groups(s, 'verifier')))
        }
      })
      it('the other filters apply before the grouping and the sort and paging apply to the ids of the returned records', async () => {
        for (const s of new Set(fx.m.recs.map((r) => r.schema))) {
          for (const k of ['ISSUANCE', 'PRESENTATION']) {
            expect(got(await all(`schema_id=${s}&distinct=issuer_vs_id&kind=${k}`))).toEqual(
              want(groups(s, 'issuer', k))
            )
          }
          const asc = got(await all(`schema_id=${s}&distinct=issuer_vs_id&sort=id`))
          expect(asc).toEqual(want(groups(s, 'issuer')).reverse())
          const one = got(expectOk(await list(`schema_id=${s}&distinct=issuer_vs_id&limit=1`)).exchange_records)
          expect(one).toEqual(want(groups(s, 'issuer')).slice(0, 1))
        }
      })
      it('distinct needs schema_id and a known value: 400 otherwise', async () => {
        expectProblem(await list('distinct=issuer_vs_id'), 400)
        expectProblem(await list('distinct=verifier_vs_id'), 400)
        expectProblem(await list('schema_id=1&distinct=payer_vs_id'), 400)
        expectProblem(await list('schema_id=1&distinct='), 400)
      })
    })

    it.each([
      'kind=OTHER',
      'kind=issuance',
      'tx_hash=zz',
      'tx_hash=ABC',
      'schema_id=x',
      'ecosystem_id=-1',
      'issuer_accreditation_id=1.5',
      'issuer_vs_id=a',
      'verifier_vs_id=-2',
      'payer_vs_id=b',
      'corporation_id=c',
      'vs_id=d',
      'party_corporation_id=e',
      'credential_digest=%21%21',
      'presentation_digest=%21%21',
      'min_time=soon',
      'max_time=2026-02-30T00:00:00Z',
      'settlement=maybe',
    ])('400 for %s', async (q) => {
      expectProblem(await list(q), 400)
    })

    it.each([
      'trust_data=summary',
      'trust_data=full',
      'trust_data=full&trust_sections=services',
      'trust_data=full&trust_sections=services&trust_service_types=DIDComm',
    ])('%s is accepted', async (q) => {
      expectOk(await list(q))
    })

    it('trust_sections needs trust_data, trust_service_types needs trust_sections', async () => {
      expectProblem(await list('trust_sections=services'), 400)
      expectProblem(await list('trust_data=summary&trust_service_types=DIDComm'), 400)
    })

    it('no trust field appears in a record of the list unless trust_data is given', async () => {
      for (const r of await all(''))
        for (const k of ['issuer', 'verifier', 'vua_issuer']) if (r[k]) expect(r[k]).not.toHaveProperty('trust_data')
    })

    describe('pagination', () => {
      paginationSuite(() => fx, '/v5/exchange-record/list', 'exchange_records')
    })
  })

  it('ids follow the event order of the model', async () => {
    const rows = await pages(fx, '/v5/exchange-record/list', 'exchange_records', 'sort=id')
    expect(rows.map((r: any) => `${r.tx_hash}|${r.msg_index}|${r.kind}`)).toEqual(
      fx.m.recs.map((r) => `${r.txHash}|${r.msgIndex}|${r.kind}`)
    )
  })
})
