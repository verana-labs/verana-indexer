// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-DI-QRY-1 Get Digest, IDX-DI-QRY-2 List Digests, IDX-DI-QRY-3 List Digest Anchorings (spec L3797-3995)
import { Buffer } from 'node:buffer'
import { anchoringJson, digestJson, expectLike, joinsAt } from './_expected'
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
} from './_fixture'
import { paginationSuite } from './_listsuite'
import { ANCHORING, type DigestRow } from './_model'
import { DATASETS } from './_recording'

jest.setTimeout(600_000)

const b64 = (n: number): string => Buffer.alloc(n, 7).toString('base64')

describe.each(DATASETS)('digest methods $name', (ds) => {
  let fx: Fx
  let ids: Ids
  let heights: number[]
  let keys: string[]
  beforeAll(async () => {
    fx = await open(ds, 'di')
    await alive(fx, '/v5/digest/list')
    ids = await idsOf(fx)
    heights = probeHeights(fx, 12)
    keys = [...new Set(fx.m.digests.map((r) => r.digest))]
  }, 600_000)
  afterAll(() => close(fx))

  const rowsOf = (h: number, f: (r: DigestRow) => boolean = () => true) => fx.m.rowsAt(h).filter((r) => f(r))
  const live = (h: number, f: (r: DigestRow) => boolean = () => true) => rowsOf(h, (r) => fx.m.isLive(r, h) && f(r))

  describe('DI-QRY-1 get', () => {
    const get1 = (d: string, h?: number) => getAt(fx, `/v5/digest/get?digest=${enc(d)}`, h)

    it('the response holds a Digest and the block height, and the Digest the registry fields (L3815-3836)', async () => {
      if (keys.length === 0) return
      const body = expectOk(await get1(keys[0]))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'digest'])
      expect(body.block_height).toBe(String(fx.m.lastHeight))
      shape('Digest', body.digest)
    })

    it('every digest answers its model row at each probe height: live row, else latest ended, 404 before the first row (L3813, L3840)', async () => {
      for (const d of keys) {
        for (const h of heights) {
          const row = fx.m.getRow(d, h)
          const res = await get1(d, h)
          if (row === null) {
            expectProblem(res, 404)
            continue
          }
          const body = expectOk(res)
          expect(body.block_height).toBe(String(h))
          const j = await joinsAt(fx, h, row.schema ? [row.schema] : [])
          expectLike(body.digest, digestJson(fx, row, h, j, ids), `${d}@${h}`)
        }
      }
    })

    it('a digest anchored again after its row ended answers the new row, the older rows stay for the earlier blocks (L3815)', async () => {
      for (const d of keys) {
        const rows = fx.m.digests.filter((r) => r.digest === d)
        if (rows.length < 2) continue
        for (const r of rows) {
          const body = expectOk(await get1(d, Math.min(r.createdHeight, fx.m.lastHeight)))
          const want = fx.m.getRow(d, r.createdHeight) as DigestRow
          expect(body.digest.id).toBe(ids.digest.get(want.seq))
        }
        const first = rows[0]
        if (first.end && first.end.height < rows[1].createdHeight) {
          const mid = expectOk(await get1(d, first.end.height)).digest
          expect(mid.id).toBe(ids.digest.get(first.seq))
          expect(mid.deleted).toBe(true)
        }
      }
    })

    it('L820 a deleted digest is a tombstone with HTTP 200 and the six marker fields, a live one has them null', async () => {
      for (const r of fx.m.digests.filter((x) => x.end !== null && x.end.reason === 'EXPIRED')) {
        const e = r.end as NonNullable<DigestRow['end']>
        const only = fx.m.digests.filter(
          (x) => x.digest === r.digest && x.seq > r.seq && x.createdHeight <= fx.m.lastHeight
        )
        if (only.length > 0) continue
        const body = expectOk(await get1(r.digest, fx.m.lastHeight)).digest
        expect([body.deleted, body.deleted_height, body.end_reason, body.deleted_tx_hash]).toEqual([
          true,
          String(e.height),
          'EXPIRED',
          null,
        ])
        expect(body.deleted_at).toBe(r.expires)
        const before = e.height - 1
        if (before >= r.createdHeight) {
          const b = expectOk(await get1(r.digest, before)).digest
          expect([b.deleted, b.deleted_at, b.deleted_height, b.swept_height, b.end_reason]).toEqual([
            false,
            null,
            null,
            null,
            null,
          ])
        }
      }
    })

    it('L3813 a due row that no sweep has removed yet is not live: it is the tombstone, not the live entry', async () => {
      for (const r of fx.m.digests) {
        if (r.end?.reason !== 'EXPIRED' || r.swept === null || r.swept <= r.end.height) continue
        const mid = r.end.height
        const body = expectOk(await get1(r.digest, mid)).digest
        if (body.id === ids.digest.get(r.seq)) {
          expect(body.deleted).toBe(true)
          expect(body.swept_height).toBeNull()
        }
        const after = expectOk(await get1(r.digest, r.swept)).digest
        if (after.id === ids.digest.get(r.seq)) expect(after.swept_height).toBe(String(r.swept))
      }
    })

    it('a notarization renders schema_id and ecosystem_id as null, never "0" (L3824-3825)', async () => {
      for (const r of fx.m.digests.filter((x) => x.schema === null).slice(0, 6)) {
        const d = expectOk(await get1(r.digest, Math.max(r.createdHeight, fx.m.firstHeight))).digest
        expect(d.schema_id).toBeNull()
        expect(d.ecosystem_id).toBeNull()
        expect(d.source === 'STORE_DIGEST' || d.source === 'GENESIS').toBe(true)
      }
    })

    it('L3829 source is CREDENTIAL_ISSUANCE with an anchoring_record_id for a revocable issuance, null otherwise', async () => {
      for (const r of fx.m.digests.slice(0, 40)) {
        const d = expectOk(await get1(r.digest, Math.max(r.createdHeight, fx.m.firstHeight))).digest
        if (d.id !== ids.digest.get(r.seq)) continue
        expect(d.source).toBe(r.source)
        expect(d.anchoring_record_id === null).toBe(r.source !== 'CREDENTIAL_ISSUANCE')
        expect(d.created_height).toBe(String(r.createdHeight))
      }
    })

    it('L3833 a seeded revoked row has revoked_height = initial_height and revoked_tx_hash null', async () => {
      for (const r of fx.m.digests.filter((x) => x.genesis && x.revoked !== null)) {
        const d = expectOk(await get1(r.digest, r.createdHeight)).digest
        if (d.id !== ids.digest.get(r.seq)) continue
        expect(d.revoked_height).toBe(String(r.createdHeight))
        expect(d.revoked_tx_hash).toBeNull()
        expect(d.source).toBe('GENESIS')
      }
    })

    it('revoked, revoked_height, revoked_tx_hash and revoked_by_corporation_id appear from the block of the revocation (L3827, L3832-3835)', async () => {
      for (const r of fx.m.digests.filter((x) => x.revokedHeight !== null && !x.genesis)) {
        const h = r.revokedHeight as number
        const j = await joinsAt(fx, h)
        const after = expectOk(await get1(r.digest, h)).digest
        if (after.id !== ids.digest.get(r.seq)) continue
        expect(after.revoked).toBe(r.revoked)
        expect(after.revoked_height).toBe(String(h))
        expect(after.revoked_tx_hash).toBe(r.revokedTx)
        expect(after.revoked_by_corporation_id).toBe(r.revokedPolicy ? j.corp(r.revokedPolicy) : null)
        expect(after.revoked_accreditation_id).toBe(r.revokedAcc)
        const before = expectOk(await get1(r.digest, h - 1)).digest
        expect([before.revoked, before.revoked_height, before.revoked_tx_hash]).toEqual([null, null, null])
      }
    })

    it('L3835 revoked_accreditation_id is set when a VS account revoked in the context of an entry, null otherwise', async () => {
      const withAcc = fx.m.digests.filter((x) => x.revokedAcc !== null)
      for (const r of withAcc) {
        const d = expectOk(await get1(r.digest, fx.m.lastHeight)).digest
        if (d.id === ids.digest.get(r.seq)) expect(d.revoked_accreditation_id).toBe(r.revokedAcc)
      }
      for (const r of fx.m.digests.filter((x) => x.revokedHeight !== null && x.revokedAcc === null).slice(0, 6)) {
        const d = expectOk(await get1(r.digest, fx.m.lastHeight)).digest
        if (d.id === ids.digest.get(r.seq)) expect(d.revoked_accreditation_id).toBeNull()
      }
    })

    it('L3822 vid is the identifier of vs_id at the response block, corporation_id its owner', async () => {
      for (const r of fx.m.digests.slice(0, 10)) {
        for (const h of [r.createdHeight, fx.m.lastHeight]) {
          if (h < fx.m.firstHeight) continue
          const j = await joinsAt(fx, h)
          const d = expectOk(await get1(r.digest, h)).digest
          if (d.id !== ids.digest.get(r.seq)) continue
          expect([d.vid, d.corporation_id]).toEqual([j.vid(r.vs), j.owner(r.vs)])
        }
      }
    })

    it('L3877 the bytes of a DIGEST-anchored credential that no store_digest kept answer 404', async () => {
      const anchored = fx.m.recs.filter(
        (x) => x.kind === 'ISSUANCE' && x.credentialDigest && x.anchoring === ANCHORING.digest
      )
      for (const r of anchored) {
        if (fx.m.digests.some((d) => d.digest === r.credentialDigest)) continue
        expectProblem(await get1(r.credentialDigest as string), 404)
      }
    })

    it('404 for a valid digest that never had a row, and for a block before the first row (L3840)', async () => {
      expectProblem(await get1(b64(48)), 404)
      expectProblem(await get1(b64(64)), 404)
      if (keys.length > 0) {
        const r = fx.m.digests.find((x) => x.createdHeight > fx.m.firstHeight)
        if (r) expectProblem(await get1(r.digest, r.createdHeight - 1), 404)
      }
    })

    it('At-Block-Height above the last processed block is a 400 as for every method', async () => {
      expectProblem(await get1(keys[0] ?? b64(48), fx.m.lastHeight + 10), 400)
    })

    it('L3801 400 when digest is missing, not standard base64, or not 48 or 64 bytes', async () => {
      expectProblem(await getAt(fx, '/v5/digest/get'), 400)
      expectProblem(await getAt(fx, '/v5/digest/get?digest='), 400)
      expectProblem(await getAt(fx, `/v5/digest/get?digest=${enc('!!!notbase64!!!')}`), 400)
      expectProblem(await get1(b64(47)), 400)
      expectProblem(await get1(b64(49)), 400)
      expectProblem(await get1(b64(63)), 400)
      expectProblem(await get1(b64(65)), 400)
      expectProblem(await get1(b64(32)), 400)
      expectProblem(await get1(b64(96)), 400)
      expectProblem(
        await getAt(
          fx,
          `/v5/digest/get?digest=${enc(Buffer.alloc(48, 251).toString('base64').replace(/\+/g, '-').replace(/\//g, '_'))}`
        ),
        400
      )
    })

    it('B1 an unknown parameter is HTTP 400', async () => {
      expectProblem(await getAt(fx, `/v5/digest/get?digest=${enc(b64(48))}&nonsense=1`), 400)
    })
  })

  describe('DI-QRY-2 list', () => {
    const list = (q = '', h?: number) => getAt(fx, `/v5/digest/list${q ? `?${q}` : ''}`, h)
    const wantIds = (rows: DigestRow[]) => rows.map((r) => ids.digest.get(r.seq))

    it('the response is {digests, block_height} and each entry has the registry fields', async () => {
      const body = expectOk(await list('limit=1024'))
      expect(Object.keys(body).sort()).toEqual(['block_height', 'digests'])
      for (const d of body.digests.slice(0, 20)) shape('Digest', d)
    })

    it('L3894 the default list is the live rows, newest first, at every probe height', async () => {
      for (const h of heights) {
        const body = expectOk(await list('limit=1024', h))
        expect(body.block_height).toBe(String(h))
        expect(body.digests.map((d: any) => d.id)).toEqual(wantIds(live(h)).reverse())
        for (const d of body.digests) expect(d.deleted).toBe(false)
      }
    })

    it('L3894 include_deleted=true adds the ended rows, every row once, each equal to its model row', async () => {
      for (const h of [heights[Math.floor(heights.length / 2)], fx.m.lastHeight]) {
        const body = expectOk(await list('limit=1024&include_deleted=true', h))
        expect(body.digests.map((d: any) => d.id)).toEqual(wantIds(rowsOf(h)).reverse())
        for (const d of body.digests.slice(0, 30)) {
          const seq = [...ids.digest.entries()].find(([, v]) => v === d.id)?.[0] as number
          const row = fx.m.digests[seq]
          expectLike(d, digestJson(fx, row, h, await joinsAt(fx, h, row.schema ? [row.schema] : []), ids), d.id)
        }
      }
    })

    it('include_deleted=false is the default', async () => {
      const a = expectOk(await list('limit=1024&include_deleted=false')).digests
      const b = expectOk(await list('limit=1024')).digests
      expect(a.map((d: any) => d.id)).toEqual(b.map((d: any) => d.id))
    })

    const filters: [string, (r: DigestRow, vals: any) => boolean, (fx: Fx) => string[]][] = [
      ['vs_id', (r, v) => r.vs === v, (f) => [...new Set(f.m.digests.map((r) => r.vs))]],
      [
        'schema_id',
        (r, v) => r.schema === v,
        (f) => [...new Set(f.m.digests.map((r) => r.schema).filter((x): x is string => x !== null))],
      ],
      ['source', (r, v) => r.source === v, () => ['STORE_DIGEST', 'CREDENTIAL_ISSUANCE', 'GENESIS']],
    ]
    it.each(
      filters.map((f) => [f[0], f] as const)
    )('%s keeps the matching rows, with and without include_deleted', async (name, f) => {
      for (const v of f[2](fx).slice(0, 4)) {
        for (const inc of [false, true]) {
          const h = fx.m.lastHeight
          const got = expectOk(await list(`limit=1024&${name}=${v}&include_deleted=${inc}`, h)).digests
          const want = (inc ? rowsOf(h) : live(h)).filter((r) => f[1](r, v))
          expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
        }
      }
    })

    it('corporation_id keeps the rows of the entries the corporation owns', async () => {
      const h = fx.m.lastHeight
      const j = await joinsAt(fx, h)
      for (const c of [...new Set(fx.m.digests.map((r) => j.owner(r.vs)))].slice(0, 4)) {
        const got = expectOk(await list(`limit=1024&corporation_id=${c}&include_deleted=true`, h)).digests
        const want = rowsOf(h, (r) => j.owner(r.vs) === c)
        expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
      }
    })

    it('ecosystem_id keeps the rows of the schemas of the ecosystem, never a notarization', async () => {
      const h = fx.m.lastHeight
      const j = await joinsAt(fx, h, [])
      const ecos = [...new Set(fx.m.digests.filter((r) => r.schema).map((r) => j.eco(r.schema as string)))]
      for (const e of ecos.slice(0, 4)) {
        const got = expectOk(await list(`limit=1024&ecosystem_id=${e}&include_deleted=true`, h)).digests
        const want = rowsOf(h, (r) => r.schema !== null && j.eco(r.schema) === e)
        expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
      }
    })

    it('notarization=true keeps the rows with a null schema_id, false the others', async () => {
      const h = fx.m.lastHeight
      for (const v of [true, false]) {
        const got = expectOk(await list(`limit=1024&notarization=${v}&include_deleted=true`, h)).digests
        const want = rowsOf(h, (r) => (r.schema === null) === v)
        expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
        for (const d of got) expect(d.schema_id === null).toBe(v)
      }
    })

    it('revoked=true keeps the revoked rows at the block, false the others', async () => {
      for (const h of heights) {
        for (const v of [true, false]) {
          const got = expectOk(await list(`limit=1024&revoked=${v}&include_deleted=true`, h)).digests
          const want = rowsOf(h, (r) => (r.revokedHeight !== null && r.revokedHeight <= h) === v)
          expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
        }
      }
    })

    it('L3894 min_created is inclusive and max_created exclusive', async () => {
      const h = fx.m.lastHeight
      const times = [...new Set(fx.m.digests.map((r) => r.created))].sort()
      if (times.length < 2) return
      const t = times[Math.floor(times.length / 2)]
      const lo = expectOk(await list(`limit=1024&include_deleted=true&min_created=${enc(t)}`, h)).digests
      expect(lo.map((d: any) => d.id)).toEqual(wantIds(rowsOf(h, (r) => r.created >= t)).reverse())
      const hi = expectOk(await list(`limit=1024&include_deleted=true&max_created=${enc(t)}`, h)).digests
      expect(hi.map((d: any) => d.id)).toEqual(wantIds(rowsOf(h, (r) => r.created < t)).reverse())
      const both = expectOk(
        await list(`limit=1024&include_deleted=true&min_created=${enc(t)}&max_created=${enc(t)}`, h)
      ).digests
      expect(both).toEqual([])
    })

    it('filters combine with AND and a filter that matches nothing is a 200 with an empty array', async () => {
      const h = fx.m.lastHeight
      const r = fx.m.digests[0]
      if (r) {
        const got = expectOk(
          await list(
            `limit=1024&include_deleted=true&vs_id=${r.vs}&source=${r.source}&notarization=${r.schema === null}`,
            h
          )
        ).digests
        const want = rowsOf(
          h,
          (x) => x.vs === r.vs && x.source === r.source && (x.schema === null) === (r.schema === null)
        )
        expect(got.map((d: any) => d.id)).toEqual(wantIds(want).reverse())
      }
      const none = expectOk(await list('vs_id=999999&include_deleted=true'))
      expect(none.digests).toEqual([])
      expect(none.block_height).toBe(String(fx.m.lastHeight))
    })

    it.each([
      'vs_id=abc',
      'vs_id=-1',
      'corporation_id=x',
      'schema_id=1.5',
      'ecosystem_id=-3',
      'notarization=maybe',
      'revoked=2',
      'include_deleted=x',
      'source=OTHER',
      'min_created=yesterday',
      'max_created=2026-13-01T00:00:00Z',
    ])('400 for %s', async (q) => {
      expectProblem(await list(q), 400)
    })

    it('the list at a past block hides the rows created later and the revocations that came later', async () => {
      const h = heights[Math.floor(heights.length / 3)]
      const got = expectOk(await list('limit=1024&include_deleted=true', h)).digests
      for (const d of got) expect(Number(d.created_height)).toBeLessThanOrEqual(h)
      for (const d of got) if (d.revoked_height !== null) expect(Number(d.revoked_height)).toBeLessThanOrEqual(h)
    })

    it('ids follow the creation order of the model, genesis rows aside', async () => {
      const rows = await pages(fx, '/v5/digest/list', 'digests', 'include_deleted=true&sort=id')
      const model = fx.m.digests.map((r) => `${r.digest}|${r.createdHeight}`)
      const seeded = new Set(fx.m.digests.filter((r) => r.genesis).map((r) => `${r.digest}|${r.createdHeight}`))
      const got = rows.map((r: any) => `${r.digest}|${r.created_height}`)
      expect(got.length).toBe(model.length)
      const strip = (xs: string[]) => xs.filter((x) => !seeded.has(x))
      expect(strip(got)).toEqual(strip(model))
      expect(new Set(got.filter((x: string) => seeded.has(x)))).toEqual(seeded)
    })

    describe('pagination', () => {
      paginationSuite(() => fx, '/v5/digest/list', 'digests', { extra: 'include_deleted=true' })
    })
  })

  describe('DI-QRY-3 anchorings', () => {
    const anch = (q: string, h?: number) => getAt(fx, `/v5/digest/anchorings?${q}`, h)
    const issuances = () => fx.m.recs.filter((r) => r.kind === 'ISSUANCE' && r.credentialDigest !== null)
    const digestsWithRecs = () => [...new Set(issuances().map((r) => r.credentialDigest as string))]

    it('the response is {digest, digest_entry, digest_entries, anchorings, block_height} with the registry fields', async () => {
      const d = digestsWithRecs()[0] ?? keys[0]
      if (!d) return
      const body = expectOk(await anch(`digest=${enc(d)}`))
      expect(Object.keys(body).sort()).toEqual([
        'anchorings',
        'block_height',
        'digest',
        'digest_entries',
        'digest_entry',
      ])
      expect(body.digest).toBe(d)
      shape(
        'ListDigestAnchoringsResponse',
        { ...body, digest_entry: body.digest_entry, anchorings: body.anchorings },
        []
      )
      for (const a of body.anchorings) shape('DigestAnchoring', a)
      for (const e of body.digest_entries) shape('Digest', e)
    })

    it('every anchored digest answers its anchorings, rows and entry at each probe height (L3903-3937)', async () => {
      for (const d of [...digestsWithRecs(), ...keys.slice(0, 6)]) {
        for (const h of heights) {
          const body = expectOk(await anch(`digest=${enc(d)}`, h))
          expect(body.block_height).toBe(String(h))
          const rows = fx.m.rowsAt(h).filter((r) => r.digest === d)
          const entry = fx.m.getRow(d, h)
          expect(body.digest_entries.map((e: any) => e.id)).toEqual(rows.map((r) => ids.digest.get(r.seq)))
          expect(body.digest_entry?.id ?? null).toBe(entry ? ids.digest.get(entry.seq) : null)
          for (const e of body.digest_entries) {
            const row = rows.find((r) => ids.digest.get(r.seq) === e.id) as DigestRow
            expectLike(e, digestJson(fx, row, h, await joinsAt(fx, h, row.schema ? [row.schema] : []), ids), e.id)
          }
          const want = issuances().filter((r) => r.credentialDigest === d && r.height <= h)
          expect(body.anchorings.map((a: any) => a.exchange_record_id)).toEqual(want.map((r) => ids.rec.get(r.seq)))
          for (const [i, a] of body.anchorings.entries())
            expectLike(a, anchoringJson(fx, want[i], await joinsAt(fx, want[i].height), ids), `${d}#${i}@${h}`)
        }
      }
    })

    it('L3931 duplicate is computed over every anchoring, whatever the filters and the page', async () => {
      for (const d of digestsWithRecs()) {
        const all = issuances().filter((r) => r.credentialDigest === d)
        const full = expectOk(await anch(`digest=${enc(d)}`)).anchorings
        expect(full.map((a: any) => a.duplicate)).toEqual(all.map((r) => r.duplicate))
        const last = all[all.length - 1]
        const one = expectOk(await anch(`digest=${enc(d)}&vs_id=${last.payerVs}&schema_id=${last.schema}`)).anchorings
        const sameKey = all.filter((r) => r.payerVs === last.payerVs && r.schema === last.schema)
        expect(one.map((a: any) => a.duplicate)).toEqual(sameKey.map((r) => r.duplicate))
        const paged = expectOk(await anch(`digest=${enc(d)}&limit=1&sort=-id`)).anchorings
        expect(paged[0].duplicate).toBe(last.duplicate)
      }
    })

    it('vs_id keeps the anchorings whose payer entry it is, schema_id those of the schema, both together', async () => {
      for (const d of digestsWithRecs()) {
        const all = issuances().filter((r) => r.credentialDigest === d)
        for (const r of all.slice(0, 3)) {
          const a = expectOk(await anch(`digest=${enc(d)}&vs_id=${r.payerVs}`)).anchorings
          expect(a.map((x: any) => x.exchange_record_id)).toEqual(
            all.filter((x) => x.payerVs === r.payerVs).map((x) => ids.rec.get(x.seq))
          )
          const b = expectOk(await anch(`digest=${enc(d)}&schema_id=${r.schema}`)).anchorings
          expect(b.map((x: any) => x.exchange_record_id)).toEqual(
            all.filter((x) => x.schema === r.schema).map((x) => ids.rec.get(x.seq))
          )
          const c = expectOk(await anch(`digest=${enc(d)}&schema_id=${r.schema}&vs_id=999999`)).anchorings
          expect(c).toEqual([])
        }
      }
    })

    it('the filters leave digest_entry and digest_entries as they are', async () => {
      for (const d of digestsWithRecs().slice(0, 4)) {
        const full = expectOk(await anch(`digest=${enc(d)}`))
        const f = expectOk(await anch(`digest=${enc(d)}&vs_id=999999`))
        expect(f.digest_entries).toEqual(full.digest_entries)
        expect(f.digest_entry).toEqual(full.digest_entry)
        expect(f.anchorings).toEqual([])
      }
    })

    it('L3913 the default sort is id ascending on exchange_record_id, sort=-id reverses, min_id and max_id bound it', async () => {
      for (const d of digestsWithRecs()) {
        const asc = expectOk(await anch(`digest=${enc(d)}`)).anchorings.map((a: any) => a.exchange_record_id)
        if (asc.length < 2) continue
        const nums = asc.map((x: string) => BigInt(x))
        for (let i = 1; i < nums.length; i++) expect(nums[i] > nums[i - 1]).toBe(true)
        expect(
          expectOk(await anch(`digest=${enc(d)}&sort=-id`)).anchorings.map((a: any) => a.exchange_record_id)
        ).toEqual([...asc].reverse())
        expect(
          expectOk(await anch(`digest=${enc(d)}&sort=id`)).anchorings.map((a: any) => a.exchange_record_id)
        ).toEqual(asc)
        const mid = asc[1]
        expect(
          expectOk(await anch(`digest=${enc(d)}&min_id=${mid}`)).anchorings.map((a: any) => a.exchange_record_id)
        ).toEqual(asc.slice(1))
        expect(
          expectOk(await anch(`digest=${enc(d)}&max_id=${mid}`)).anchorings.map((a: any) => a.exchange_record_id)
        ).toEqual(asc.slice(0, 1))
        expect(
          expectOk(await anch(`digest=${enc(d)}&limit=1`)).anchorings.map((a: any) => a.exchange_record_id)
        ).toEqual(asc.slice(0, 1))
      }
    })

    it('L3937 a notarization never anchored is 200 with its entry and no anchoring', async () => {
      for (const r of fx.m.digests.filter((x) => x.schema === null).slice(0, 4)) {
        if (issuances().some((x) => x.credentialDigest === r.digest)) continue
        const body = expectOk(await anch(`digest=${enc(r.digest)}`, Math.max(r.createdHeight, fx.m.firstHeight)))
        expect(body.anchorings).toEqual([])
        expect(body.digest_entry).not.toBeNull()
        expect(body.digest_entries.length).toBeGreaterThanOrEqual(1)
      }
    })

    it('L3995 a digest with no row and no anchoring is 200 with null entry, empty rows and anchorings', async () => {
      const body = expectOk(await anch(`digest=${enc(b64(48))}`))
      expect([body.digest_entry, body.digest_entries, body.anchorings]).toEqual([null, [], []])
    })

    it('a DIGEST-anchored credential is listed with no entry, digest_entry_id null and its schema anchoring', async () => {
      for (const r of issuances().filter((x) => x.anchoring === ANCHORING.digest)) {
        const body = expectOk(await anch(`digest=${enc(r.credentialDigest as string)}`))
        const a = body.anchorings.find((x: any) => x.exchange_record_id === ids.rec.get(r.seq))
        expect(a).toBeDefined()
        expect(a.credential_anchoring).toBe(ANCHORING.digest)
        expect(a.digest_entry_id).toBeNull()
        expect(a.stored_digest).toBe(false)
        expect(a.credential_valid_until).toBeNull()
      }
    })

    it('a revocable issuance links its anchoring to the row it created or met, and a met row is not changed (L3935)', async () => {
      for (const r of issuances().filter((x) => x.anchoring === ANCHORING.revocable)) {
        const body = expectOk(await anch(`digest=${enc(r.credentialDigest as string)}`))
        const a = body.anchorings.find((x: any) => x.exchange_record_id === ids.rec.get(r.seq))
        expect(a.digest_entry_id).toBe(r.digestEntrySeq === null ? null : ids.digest.get(r.digestEntrySeq))
        expect(a.stored_digest).toBe(r.storedDigest)
        const row = fx.m.digests[r.digestEntrySeq as number]
        if (!r.storedDigest) expect(row.createdHeight).toBeLessThan(r.height === row.createdHeight ? 0 : r.height + 1)
        expect(a.credential_valid_until).toBe(r.validUntil)
      }
    })

    it('the anchoring of a record stays on the row it relied on when a later row appears (L3915)', async () => {
      for (const d of digestsWithRecs()) {
        const rows = fx.m.digests.filter((x) => x.digest === d)
        if (rows.length < 2) continue
        const body = expectOk(await anch(`digest=${enc(d)}`))
        for (const r of issuances().filter((x) => x.credentialDigest === d && x.digestEntrySeq !== null)) {
          const a = body.anchorings.find((x: any) => x.exchange_record_id === ids.rec.get(r.seq))
          expect(a.digest_entry_id).toBe(ids.digest.get(r.digestEntrySeq as number))
        }
      }
    })

    it('400 as Get Digest for a missing, malformed or wrongly sized digest, and for a bad filter', async () => {
      expectProblem(await anch(''), 400)
      expectProblem(await anch('digest='), 400)
      expectProblem(await anch(`digest=${enc('###')}`), 400)
      expectProblem(await anch(`digest=${enc(b64(47))}`), 400)
      expectProblem(await anch(`digest=${enc(b64(65))}`), 400)
      for (const q of [
        'vs_id=x',
        'schema_id=-1',
        'min_id=x',
        'max_id=1.5',
        'limit=0',
        'limit=1025',
        'sort=name',
        'nonsense=1',
      ])
        expectProblem(await anch(`digest=${enc(b64(48))}&${q}`), 400)
    })

    it('At-Block-Height hides the anchorings and rows that came later', async () => {
      const r = issuances()[0]
      if (!r) return
      const body = expectOk(
        await anch(
          `digest=${enc(r.credentialDigest as string)}`,
          r.height - 1 < fx.m.firstHeight ? r.height : r.height - 1
        )
      )
      if (r.height - 1 >= fx.m.firstHeight)
        expect(body.anchorings.map((a: any) => a.exchange_record_id)).not.toContain(ids.rec.get(r.seq))
    })
  })
})
