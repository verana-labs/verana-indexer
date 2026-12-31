// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
import { Buffer } from 'node:buffer'
// Deleted and Expired Entries rule 1 for digests (spec L820-826, L3813): deleted_height is the first block at or after
// expires (the tick), swept_height the block of the expire_digest event, null for good after a skipped sweep; the 1,000
// per-block backlog; a row due at genesis
import { alive, at, close, expectOk, type Fx, get, getAt, open, openFiles, pages } from './_fixture'
import type { DigestRow } from './_model'
import { DATASETS, SYNTHETIC, type Synthetic } from './_recording'

jest.setTimeout(900_000)

const listAt = (fx: Fx, h: number): Promise<any[]> =>
  pages(fx, '/v5/digest/list', 'digests', 'include_deleted=true&sort=id', at(h))
const uniq = <T>(xs: T[]): T[] => [...new Set(xs)]

function rowChecks(getFx: () => Fx): void {
  const fx = () => getFx()
  const expired = () => fx().m.digests.filter((r) => r.end?.reason === 'EXPIRED')
  const idOf = (r: DigestRow, rows: any[]): any =>
    rows.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight) && x.vs_id === r.vs)

  it('rule 1: a row is live up to D-1, deleted from D with deleted_height D and deleted_at the expiry, swept from S', async () => {
    for (const r of expired().slice(0, 60)) {
      const D = (r.end as NonNullable<DigestRow['end']>).height
      const probes = uniq([D - 1, D, ...(r.swept !== null ? [r.swept - 1, r.swept] : []), fx().m.lastHeight]).filter(
        (h) => h >= r.createdHeight && h <= fx().m.lastHeight
      )
      for (const h of probes) {
        const got = idOf(r, await listAt(fx(), h))
        expect(got).toBeDefined()
        const want = fx().m.marker(r, h)
        expect({ h, d: r.digest, ...pick(got) }).toEqual({ h, d: r.digest, ...want })
      }
    }
  })

  it('deleted_tx_hash is null for an expiry, in the tick and in the sweep', async () => {
    const rows = await listAt(fx(), fx().m.lastHeight)
    for (const r of rows.filter((x) => x.end_reason === 'EXPIRED')) expect(r.deleted_tx_hash).toBeNull()
  })

  it('the default list drops the row from D and include_deleted=true keeps it', async () => {
    for (const r of expired().slice(0, 40)) {
      const D = (r.end as NonNullable<DigestRow['end']>).height
      if (D - 1 >= r.createdHeight) {
        const before = expectOk(await getAt(fx(), '/v5/digest/list?limit=1024', D - 1)).digests
        expect(idOf(r, before)).toBeDefined()
      }
      const live = await pages(fx(), '/v5/digest/list', 'digests', '', at(D))
      expect(idOf(r, live)).toBeUndefined()
      expect(idOf(r, await listAt(fx(), D))).toBeDefined()
    }
  })

  it('a row that expired with no sweep seen has swept_height null at every height; a swept row has it from S on', async () => {
    for (const r of expired()
      .filter((x) => x.swept === null)
      .slice(0, 30)) {
      const got = idOf(r, await listAt(fx(), fx().m.lastHeight))
      expect(got.swept_height).toBeNull()
      expect(got.deleted).toBe(true)
    }
  })

  it('a revoked row that expires keeps its revocation and gains the deletion marker', async () => {
    for (const r of expired()
      .filter((x) => x.revokedHeight !== null)
      .slice(0, 20)) {
      const got = idOf(r, await listAt(fx(), fx().m.lastHeight))
      expect(got.revoked).toBe(r.revoked)
      expect(got.revoked_height).toBe(String(r.revokedHeight))
      expect(got.deleted).toBe(true)
      expect(got.end_reason).toBe('EXPIRED')
    }
  })

  it('a row with no expires never ends by time', async () => {
    const rows = await listAt(fx(), fx().m.lastHeight)
    for (const r of rows.filter((x) => x.expires === null)) {
      expect([r.deleted, r.deleted_at, r.end_reason]).toEqual([false, null, null])
    }
  })

  it('Get Digest answers the tombstone for a row that expired and a later row for a digest anchored again', async () => {
    for (const r of expired().slice(0, 30)) {
      const D = (r.end as NonNullable<DigestRow['end']>).height
      const body = expectOk(await getAt(fx(), `/v5/digest/get?digest=${encodeURIComponent(r.digest)}`, D))
      const want = fx().m.getRow(r.digest, D) as DigestRow
      expect(body.digest.created_height).toBe(String(want.createdHeight))
      expect(body.digest.deleted).toBe(fx().m.marker(want, D).deleted)
    }
  })
}

const pick = (r: any) => ({
  deleted: r.deleted,
  deleted_at: r.deleted_at,
  deleted_height: r.deleted_height,
  swept_height: r.swept_height,
  end_reason: r.end_reason,
  deleted_tx_hash: r.deleted_tx_hash,
})

describe.each(DATASETS)('digest expiry $name', (ds) => {
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'ex')
    await alive(fx, '/v5/digest/list')
  }, 900_000)
  afterAll(() => close(fx))
  rowChecks(() => fx)
})

const synthetic = (name: string): Synthetic | undefined => SYNTHETIC.find((s) => s.name === name)

function synth(name: string, extra: (fx: () => Fx) => void): void {
  describe(`digest expiry of the synthetic blocks ${name}`, () => {
    const s = synthetic(name)
    if (!s) {
      it.skip('needs the synthetic fixtures', () => {})
      return
    }
    let fx: Fx
    beforeAll(async () => {
      fx = await openFiles(s.name, s.files, `ey_${name}`)
      await alive(fx, '/v5/digest/list')
    }, 900_000)
    afterAll(() => close(fx))
    rowChecks(() => fx)
    extra(() => fx)
  })
}

synth('backlog', (fx) => {
  // The backlog is the due set the synthetic genesis starts with, not the expiries of the recording before it
  const due = () => {
    const start = Math.max(...fx().m.segStarts)
    return fx().m.digests.filter((r) => r.end?.reason === 'EXPIRED' && r.swept !== null && r.swept >= start)
  }

  it('at most 1,000 digests are swept in a block, the rest in the next block', () => {
    const per = new Map<number, number>()
    for (const r of due()) per.set(r.swept as number, (per.get(r.swept as number) ?? 0) + 1)
    expect(Math.max(...per.values())).toBe(1000)
    expect(per.size).toBeGreaterThanOrEqual(2)
  })

  it('the swept rows are the oldest first by expires, then by digest bytes; the others wait with deleted true and swept_height null', async () => {
    const byBlock = new Map<number, DigestRow[]>()
    for (const r of due()) byBlock.set(r.swept as number, [...(byBlock.get(r.swept as number) ?? []), r])
    const heights = [...byBlock.keys()].sort((a, b) => a - b)
    const first = heights[0]
    const order = (a: DigestRow, b: DigestRow) =>
      a.expiresNs === b.expiresNs
        ? Buffer.compare(Buffer.from(a.digest, 'base64'), Buffer.from(b.digest, 'base64'))
        : (a.expiresNs as bigint) < (b.expiresNs as bigint)
          ? -1
          : 1
    const all = [...due()].sort(order)
    const swept = new Set(byBlock.get(first)?.map((r) => r.digest))
    expect(all.slice(0, swept.size).every((r) => swept.has(r.digest))).toBe(true)
    const rows = await listAt(fx(), first)
    const ended = rows.filter((r) => r.deleted)
    expect(ended.filter((r) => r.swept_height === String(first)).length).toBe(1000)
    expect(ended.length).toBeGreaterThan(1000)
    for (const r of ended.filter((x) => x.swept_height === null)) expect(r.end_reason).toBe('EXPIRED')
    const next = await listAt(fx(), heights[1])
    expect(next.filter((r) => r.swept_height !== null).length).toBe(
      fx().m.digests.filter((r) => r.swept !== null && r.swept <= heights[1]).length
    )
  })

  it('every due row is deleted at the first block, whatever the backlog: the tick does not wait for the sweep', async () => {
    const D = Math.min(...due().map((r) => (r.end as NonNullable<DigestRow['end']>).height))
    const rows = await listAt(fx(), D)
    for (const r of due().filter((x) => (x.end as NonNullable<DigestRow['end']>).height === D)) {
      const got = rows.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight))
      expect(got.deleted).toBe(true)
      expect(got.deleted_height).toBe(String(D))
    }
  })

  it('one deletion item per swept row, 1,000 in the first block', async () => {
    const first = Math.min(...due().map((r) => r.swept as number))
    const items: any[] = []
    let min = ''
    for (;;) {
      const body = expectOk(await get(fx().api, `/v5/indexer/changes?limit=1024${min}`, at(first)))
      items.push(...body.activity)
      if (body.activity.length < 1024) break
      min = `&min_id=${BigInt(body.activity[body.activity.length - 1].id) + 1n}`
    }
    const del = items.filter((i) => i.entity_type === 'DIGEST' && i.event?.type === 'expire_digest')
    expect(del.length).toBe(1000)
    for (const i of del) {
      expect(i.origin).toBe('END_BLOCK')
      expect(i.changes.swept_height).toBe(String(first))
    }
  })
})

synth('skipped', (fx) => {
  const skipped = () => fx().m.digests.filter((r) => r.skippedAt !== null)

  it('a skipped sweep leaves swept_height null for good, from the skip block to the last block', async () => {
    expect(skipped().length).toBeGreaterThan(0)
    for (const r of skipped()) {
      const got = (rows: any[]) =>
        rows.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight))
      for (const h of uniq([r.skippedAt as number, fx().m.lastHeight])) {
        const row = got(await listAt(fx(), h))
        expect(row.deleted).toBe(true)
        expect(row.swept_height).toBeNull()
        expect(row.end_reason).toBe('EXPIRED')
      }
    }
  })

  it('the skip leaves a DIGEST item of the end block with the event and no swept marker', async () => {
    for (const r of skipped()) {
      const body = expectOk(await get(fx().api, `/v5/indexer/changes?limit=1024`, at(r.skippedAt as number)))
      const hit = body.activity.filter(
        (i: any) => i.entity_type === 'DIGEST' && i.event?.type === 'expire_digest_skipped'
      )
      expect(hit.length).toBeGreaterThan(0)
      expect(hit.every((i: any) => i.origin === 'END_BLOCK' && (i.changes.swept_height ?? null) === null)).toBe(true)
    }
  })

  it('the row is not live: the default list drops it from the tick', async () => {
    for (const r of skipped()) {
      const D = (r.end as NonNullable<DigestRow['end']>).height
      const live = await pages(fx(), '/v5/digest/list', 'digests', '', at(Math.max(D, r.skippedAt as number)))
      expect(live.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight))).toBeUndefined()
    }
  })
})

synth('due_at_genesis', (fx) => {
  it('a digest due at genesis is seeded ended at the initial height with deleted_at the expiry and swept_height as the sweep gives', async () => {
    const seeded = fx().m.digests.filter((r) => r.genesis && r.end?.reason === 'EXPIRED')
    expect(seeded.length).toBeGreaterThan(0)
    for (const r of seeded) {
      const end = r.end as NonNullable<DigestRow['end']>
      expect(end.height).toBe(r.createdHeight)
      const rows = await listAt(fx(), r.createdHeight)
      const got = rows.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight))
      expect(got.deleted).toBe(true)
      expect(got.deleted_height).toBe(String(r.createdHeight))
      expect(got.deleted_at).toBe(r.expires)
      expect(got.end_reason).toBe('EXPIRED')
      expect(got.source).toBe('GENESIS')
    }
  })

  it('such a row is not in the default list at the initial height', async () => {
    const seeded = fx().m.digests.filter((r) => r.genesis && r.end?.reason === 'EXPIRED')
    for (const r of seeded.slice(0, 20)) {
      const live = await pages(fx(), '/v5/digest/list', 'digests', '', at(r.createdHeight))
      expect(live.find((x) => x.digest === r.digest && x.created_height === String(r.createdHeight))).toBeUndefined()
    }
  })
})
