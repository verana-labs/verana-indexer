// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// List Presented Credentials over more services than a page: pages read from the first entries after the cursor
// give what the presenters give
import { startWorldApi } from './_contract'
import { get, PRESENTED } from './_http'
import { anchoring, baseline, mkCred, mkEvaluation, mkService, single } from './_world'

jest.setTimeout(300_000)

const N = 900
// the services whose DID presents a schema-1 credential
const presenting = (i: number): boolean => i % 3 === 0 || (i > 600 && i < 640)

let api: Awaited<ReturnType<typeof startWorldApi>>

beforeAll(async () => {
  const s = baseline()
  for (let i = 0; i < N; i++) {
    const id = String(100 + i)
    const did = `did:web:p${i}.test`
    const oc = mkCred({ key: `oc-${i}`, issuer: did, subject: did, schema: '2', claims: { legalName: `Org ${i}` } })
    const creds = [oc]
    s.anchorings.push(anchoring(oc, id, '2', 101 + i * 2, null))
    if (presenting(i)) {
      const sc = mkCred({ key: `sc-${i}`, issuer: did, subject: did, schema: '1', claims: { name: `Service ${i}` } })
      creds.push(sc)
      s.anchorings.push(anchoring(sc, id, '1', 100 + i * 2, String(100 + i * 2)))
      s.digests.push({
        id: String(100 + i * 2),
        digest: sc.digests?.sha384 ?? '',
        vsId: id,
        schemaId: '1',
        createdHeight: 50,
        revoked: null,
        expires: '2026-03-07T22:40:00Z',
        deleted: false,
        deletedHeight: null,
        endReason: null,
      } as any)
    }
    s.services.push(mkService(id, '2', did))
    s.evaluations.push(mkEvaluation(did, creds))
  }
  api = await startWorldApi(single(s), 'presented_probe')
})

afterAll(async () => {
  await api?.close()
})

async function walk(q: string, limit: number): Promise<{ ids: string[]; pages: number }> {
  const ids: string[] = []
  let cursor: string | null = null
  let pages = 0
  do {
    const res: any = await get(api, `${PRESENTED}?${q}&limit=${limit}${cursor ? `&cursor=${cursor}` : ''}`)
    expect(res.status).toBe(200)
    expect(res.json.items.length).toBeLessThanOrEqual(limit)
    ids.push(...res.json.items.map((i: any) => i.vsId))
    cursor = res.json.nextCursor ?? null
    pages++
  } while (cursor && pages < 2000)
  return { ids, pages }
}

describe('List Presented Credentials: pages over many services', () => {
  const want = Array.from({ length: N }, (_, i) => i)
    .filter(presenting)
    .map((i) => String(100 + i))

  it.each([1, 7, 100, 256, 1000, 1024])('every presenter once, in order, with pages of %i', async (limit) => {
    const { ids } = await walk('schemaIds=1', limit)
    const own = ids.filter((v) => Number(v) >= 100)
    expect(own).toEqual(want)
    expect(ids.slice(0, ids.length - own.length).every((v) => Number(v) < 100)).toBe(true)
    expect(ids.length).toBeGreaterThan(own.length)
  })

  it('a page that starts in a stretch with no presenters skips to the next presenter', async () => {
    const res: any = await get(api, `${PRESENTED}?schemaIds=1&limit=5&cursor=${await cursorAfter('399')}`)
    expect(res.json.items.map((i: any) => i.vsId)).toEqual(want.filter((v) => Number(v) > 399).slice(0, 5))
  })

  it('a schema nobody presents gives an empty page', async () => {
    const res: any = await get(api, `${PRESENTED}?schemaIds=3&limit=1000`)
    expect(res.status).toBe(200)
    expect(res.json.items).toEqual([])
    expect(res.json.nextCursor ?? null).toBeNull()
  })
})

async function cursorAfter(vsId: string): Promise<string> {
  // the cursor of the page that ends at the last presenter at or below vsId
  const target = Number(vsId)
  let cursor: string | null = null
  for (let guard = 0; guard < 2000; guard++) {
    const res: any = await get(api, `${PRESENTED}?schemaIds=1&limit=1${cursor ? `&cursor=${cursor}` : ''}`)
    const last = Number(res.json.items[0]?.vsId)
    if (last >= target) {
      if (cursor === null) throw new Error('no cursor before the first presenter')
      return cursor
    }
    cursor = res.json.nextCursor
    if (!cursor) throw new Error('the last page')
  }
  throw new Error('no cursor')
}
