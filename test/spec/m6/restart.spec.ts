// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Genesis and restart: the digest rows a genesis seeds, the compare of a restart against the live rows (an ended row
// is not live), and the exchange records, payouts and ids that a restart keeps
import { digestJson, joinsAt } from './_expected'
import { alive, at, close, expectOk, type Fx, get, idsOf, open, openFiles, pages } from './_fixture'
import type { DigestRow } from './_model'
import { DATASETS, loadChain, SYNTHETIC, type Synthetic } from './_recording'

jest.setTimeout(900_000)

const restarts = (files: string[]): number[] =>
  files
    .map((f) => loadChain(f))
    .flatMap((c) => (c.continuation ? [] : [c.initialHeight]))
    .slice(1)

function suite(getFx: () => Fx): void {
  const fx = () => getFx()
  const list = (h: number, q = 'include_deleted=true&sort=id'): Promise<any[]> =>
    pages(fx(), '/v5/digest/list', 'digests', q, at(h))
  const find = (rows: any[], r: DigestRow) =>
    rows.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight) && x.vs_id === r.vs)
  const starts = () => fx().m.segStarts.slice(1)
  const genesisRows = () => fx().m.digests.filter((r) => r.genesis)

  it('a genesis row is source GENESIS, created at the initial height, schema_id null for the notarization sentinel, no revoking transaction', async () => {
    const rows = await list(fx().m.lastHeight)
    for (const r of genesisRows()) {
      const got = find(rows, r)
      expect(got).toBeDefined()
      expect(got.source).toBe('GENESIS')
      expect(got.created_height).toBe(String(r.createdHeight))
      expect(got.anchoring_record_id).toBeNull()
      expect(got.schema_id).toBe(r.schema)
      expect(got.ecosystem_id).toBe(r.schema === null ? null : fx().schemas.get(r.schema)?.ecosystem_id)
      expect(got.expires).toBe(r.expires)
      expect(got.revoked).toBe(r.revoked)
      expect(got.revoked_height).toBe(r.revoked === null ? null : String(r.createdHeight))
      expect(got.revoked_tx_hash).toBeNull()
    }
  })

  it('a genesis row is absent one block before the initial height and present at it, with its seed item', async () => {
    for (const c of starts()) {
      const rows = genesisRows().filter((r) => r.createdHeight === c)
      if (rows.length === 0) continue
      const before = await list(c - 1)
      const now = await list(c)
      for (const r of rows.slice(0, 50)) {
        expect(find(before, r)).toBeUndefined()
        expect(find(now, r)).toBeDefined()
      }
      const body = expectOk(await get(fx().api, '/v5/indexer/changes?limit=1024', at(c)))
      const seeds = body.activity.filter((i: any) => i.entity_type === 'DIGEST' && i.origin === 'GENESIS')
      expect(seeds.length).toBe(
        fx().m.items.filter((i) => i.type === 'DIGEST' && i.origin === 'GENESIS' && i.height === c).length
      )
    }
  })

  it('the rows of the API are the rows of the model, one per digest the compare keeps or replaces, none twice', async () => {
    const ids = await idsOf(fx())
    const rows = await list(fx().m.lastHeight)
    expect(rows.length).toBe(fx().m.digests.length)
    const j = await joinsAt(fx(), fx().m.lastHeight)
    for (const r of fx()
      .m.digests.filter((x) => x.genesis)
      .slice(0, 60)) {
      const want = digestJson(fx(), r, fx().m.lastHeight, j, ids)
      expect(find(rows, r).id).toBe(want.id)
    }
  })

  it('a live row the genesis lacks or changes ends with GENESIS_REMOVED at the initial height, deleted_at genesis_time, swept_height null', async () => {
    const removed = fx().m.digests.filter((r) => r.end?.reason === 'GENESIS_REMOVED')
    for (const r of removed) {
      const end = r.end as NonNullable<DigestRow['end']>
      const rows = await list(end.height)
      const got = find(rows, r)
      expect(got.deleted).toBe(true)
      expect(got.end_reason).toBe('GENESIS_REMOVED')
      expect(got.deleted_height).toBe(String(end.height))
      expect(got.deleted_at).toBe(end.at)
      expect(got.swept_height).toBeNull()
      expect(got.deleted_tx_hash).toBeNull()
      const before = find(await list(end.height - 1), r)
      expect(before.deleted).toBe(false)
      const items = expectOk(await get(fx().api, '/v5/indexer/changes?limit=1024', at(end.height))).activity
      const gone = items.filter(
        (i: any) =>
          i.entity_type === 'DIGEST' &&
          i.entity_key === r.digest &&
          i.origin === 'GENESIS' &&
          i.changes.deleted === true
      )
      expect(gone.length).toBeGreaterThan(0)
      expect(gone[0].changes.end_reason).toBe('GENESIS_REMOVED')
    }
  })

  it('a live row the genesis keeps unchanged gets no new row and no item', async () => {
    const keptItems = fx().m.items.filter((i) => i.origin === 'GENESIS' && i.type === 'DIGEST')
    for (const c of starts()) {
      const body = expectOk(await get(fx().api, '/v5/indexer/changes?limit=1024', at(c))).activity.filter(
        (i: any) => i.entity_type === 'DIGEST' && i.origin === 'GENESIS'
      )
      expect(body.length).toBe(keptItems.filter((i) => i.height === c).length)
    }
  })

  it('an ended row is not live for the compare: the genesis row for its digest is a new row, the ended one stays as it was', async () => {
    for (const r of fx().m.digests.filter((x) => x.genesis && x.end === null)) {
      const earlier = fx().m.digests.find(
        (x) => x.digest === r.digest && x.seq < r.seq && x.end !== null && x.end.reason === 'EXPIRED'
      )
      if (!earlier) continue
      const rows = await list(fx().m.lastHeight)
      expect(find(rows, earlier).end_reason).toBe('EXPIRED')
      expect(find(rows, r).deleted).toBe(false)
    }
  })

  it('the exchange records before a restart are the same rows with the same ids afterwards, and the ids go on', async () => {
    for (const c of starts()) {
      const before = await pages(fx(), '/v5/exchange-record/list', 'exchange_records', 'sort=id', at(c - 1))
      const after = await pages(fx(), '/v5/exchange-record/list', 'exchange_records', 'sort=id', at(fx().m.lastHeight))
      expect(after.slice(0, before.length).map((r) => [r.id, r.tx_hash, r.height, r.exchange_id])).toEqual(
        before.map((r) => [r.id, r.tx_hash, r.height, r.exchange_id])
      )
      const ascending = after.map((r) => BigInt(r.id))
      for (let i = 1; i < ascending.length; i++) expect(ascending[i] > ascending[i - 1]).toBe(true)
    }
  })

  it('the epochs and validator payouts closed before a restart are unchanged afterwards', async () => {
    for (const c of starts()) {
      const e1 = await pages(fx(), '/v5/distribution/epochs', 'epochs', '', at(c - 1), 1024, 'epoch')
      const e2 = await pages(fx(), '/v5/distribution/epochs', 'epochs', '', at(fx().m.lastHeight), 1024, 'epoch')
      const old = new Map(e2.map((e) => [e.epoch, e]))
      for (const e of e1) expect(old.get(e.epoch)).toEqual(e)
      const v1 = await pages(fx(), '/v5/distribution/validator-payouts', 'validator_payouts', '', at(c - 1))
      const v2 = new Map(
        (await pages(fx(), '/v5/distribution/validator-payouts', 'validator_payouts', '', at(fx().m.lastHeight))).map(
          (v) => [v.id, v]
        )
      )
      for (const v of v1) expect(v2.get(v.id)).toEqual(v)
    }
  })

  it('the epoch that closes in the first block of the restart chain has its payout data', async () => {
    for (const c of starts()) {
      const e = fx().m.epochs.find((x) => x.height === c)
      if (!e) continue
      const rows = await pages(fx(), '/v5/distribution/epochs', 'epochs', '', at(c), 1024, 'epoch')
      const got = rows.find((x) => x.epoch === e.epoch)
      expect(got.payout_status).toBe(e.status)
      expect(got.closed_height).toBe(String(c))
    }
  })
}

describe.each(DATASETS.filter((d) => restarts(d.files).length > 0))('restart $name', (ds) => {
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'rs')
    await alive(fx, '/v5/digest/list')
  }, 900_000)
  afterAll(() => close(fx))
  suite(() => fx)
})

const synth = (name: string, extra?: (fx: () => Fx) => void): void => {
  describe(`restart of the synthetic blocks ${name}`, () => {
    const s: Synthetic | undefined = SYNTHETIC.find((x) => x.name === name)
    if (!s) {
      it.skip('needs the synthetic fixtures', () => {})
      return
    }
    let fx: Fx
    beforeAll(async () => {
      fx = await openFiles(s.name, s.files, `rs_${name}`)
      await alive(fx, '/v5/digest/list')
    }, 900_000)
    afterAll(() => close(fx))
    suite(() => fx)
    extra?.(() => fx)
  })
}

synth('restart_removed', (fx) => {
  it('the fixture removes at least one live row', () => {
    expect(fx().m.digests.some((r) => r.end?.reason === 'GENESIS_REMOVED')).toBe(true)
  })
})

synth('restart_after_skip', (fx) => {
  it('a row whose sweep was skipped is not live at the restart: it stays deleted with swept_height null and is not removed again', async () => {
    const skipped = fx().m.digests.filter((r) => r.skippedAt !== null)
    expect(skipped.length).toBeGreaterThan(0)
    for (const r of skipped) {
      const rows = await pages(
        fx(),
        '/v5/digest/list',
        'digests',
        'include_deleted=true&sort=id',
        at(fx().m.lastHeight)
      )
      const got = rows.find(
        (x) => x.digest === r.digest && x.created_height === String(r.createdHeight) && x.vs_id === r.vs
      )
      expect(got.end_reason).toBe('EXPIRED')
      expect(got.swept_height).toBeNull()
    }
  })
})
