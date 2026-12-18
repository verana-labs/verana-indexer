// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The conventions every statistics method shares: 503 while the indexer cannot answer, block_height at the top, and a past
// block that stays what it was while the indexer goes on
import { afterAll, beforeAll, describe, expect, it } from '@jest/globals'
import { eventually, get } from '../m1b/_http'
import { rangeQuery, spanOf } from './_checks_range'
import { expectOk, expectProblem, getAt, statsQuery, withoutId } from './_fixture'
import { type Api, dbName, notifyProcessed, setIndexerState, startApi, syncRecording } from './_harness'
import { DATASETS, oracleOf, snapshot, statsEntry } from './_recording'

const ds =
  DATASETS.find((d) => d.name === 'm5b') ?? (DATASETS.find((d) => d.name === 'm2') as (typeof DATASETS)[number])
const o = oracleOf(ds.name, ds.files)

const METHODS = [
  {
    name: 'STATS-QRY-1',
    path: `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0].start)}`,
  },
  {
    name: 'STATS-QRY-2',
    path: `/v5/stats/stats?${rangeQuery({ ...spanOf({ o } as any), kind: 'GLOBAL' })}`,
  },
  { name: 'STATS-QRY-3', path: '/v5/stats/count-accreditations?entity_type=GLOBAL' },
  { name: 'STATS-QRY-4', path: '/v5/stats/snapshot' },
  { name: 'STATS-QRY-5', path: '/v5/stats/most-active?entity_type=CORPORATION' },
  { name: 'INDEXER-QRY-4', path: `/v5/indexer/snapshot?vs_id=${o.vsIds()[0]}` },
]

describe('L821 503 while the indexer cannot answer', () => {
  const DB = dbName('conv_state')
  let api: Api

  beforeAll(async () => {
    await syncRecording(DB, ds.files[0], { to: 300 })
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    await setIndexerState(DB, { is_running: true, is_crawling: true, stopped_reason: null, last_error: null })
    await api?.close()
  })

  const stop = async (): Promise<void> => {
    await setIndexerState(DB, { is_running: false })
    await eventually(
      () => get(api, '/v5/stats/snapshot'),
      (r) => r.status === 503
    )
  }

  it.each(METHODS)('$name is 503 with Retry-After while not running, before any 400', async ({ path }) => {
    await stop()
    const res = await get(api, path)
    expectProblem(res, 503)
    expect(res.headers.get('retry-after')).toMatch(/^[0-9]+$/)
    expectProblem(await get(api, `${path}${path.includes('?') ? '&' : '?'}bogus=1`), 503)
    await setIndexerState(DB, { is_running: true })
    await eventually(
      () => get(api, '/v5/stats/snapshot'),
      (r) => r.status === 200
    )
  })
})

describe('L821 503 before the initial height is processed', () => {
  const DB = dbName('conv_empty')
  let api: Api

  beforeAll(async () => {
    await syncRecording(DB, ds.files[0], { to: 0 })
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    await api?.close()
  })

  it.each(METHODS)('$name is 503 with Retry-After', async ({ path }) => {
    const res = await get(api, path)
    expectProblem(res, 503)
    expect(res.headers.get('retry-after')).toMatch(/^[0-9]+$/)
  })
})

describe('L300 a past block is the same while the indexer goes on, and the live head is as of its block (A1 A2)', () => {
  const DB = dbName('conv_grow')
  let api: Api
  // a block inside an hour that goes on changing afterwards
  const rows = o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)
  const wide = rows.find((r) => r.lastHeight - r.firstHeight >= 3 && r.firstHeight + 1 <= o.segStarts[1] - 1) ?? rows[0]
  const mid = wide.firstHeight + 1
  const asked = (): string[] => [
    `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', wide.start)}`,
    '/v5/stats/snapshot',
    '/v5/stats/count-accreditations?entity_type=GLOBAL&role=ISSUER',
    `/v5/stats/stats?${rangeQuery({ ...spanOf({ o } as any), kind: 'GLOBAL' })}`,
  ]
  let before: any[] = []

  beforeAll(async () => {
    await syncRecording(DB, ds.files[0], { to: mid })
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    await api?.close()
  })

  it('at the head the answer is the bucket as of that block', async () => {
    const head = expectOk(await getAt({ api }, asked()[0]))
    expect(head.block_height).toBe(String(mid))
    expect(withoutId(head.stats)).toEqual(
      statsEntry('GLOBAL', 'HOUR', o.rowAt('GLOBAL', 'HOUR', wide.start, mid) as any)
    )
    expect(expectOk(await getAt({ api }, '/v5/stats/snapshot'))).toEqual(snapshot(o, 'GLOBAL', mid))
    before = []
    for (const path of asked()) before.push(expectOk(await getAt({ api }, path, mid)))
  })

  // syncing the rest of the recording takes about 15 s
  it('after the indexer has processed more blocks, the same height gives the same answers', async () => {
    for (const f of ds.files) await syncRecording(DB, f)
    await notifyProcessed(DB)
    const latest = await eventually(
      () => getAt({ api }, '/v5/stats/snapshot'),
      (r) => r.json?.block_height === String(o.lastHeight)
    )
    expect(latest.json).toEqual(snapshot(o, 'GLOBAL', o.lastHeight))
    for (const [i, path] of asked().entries()) {
      const again = expectOk(await getAt({ api }, path, mid))
      expect(again).toEqual(before[i])
    }
    const fullRow = expectOk(await getAt({ api }, asked()[0]))
    expect(withoutId(fullRow.stats)).toEqual(
      statsEntry('GLOBAL', 'HOUR', o.rowAt('GLOBAL', 'HOUR', wide.start, o.lastHeight) as any)
    )
    // the row id does not change with the later changes of its bucket
    expect(fullRow.stats.id).toBe(before[0].stats.id)
  }, 120_000)

  it('every response names the response block at the top level (L312)', async () => {
    const vs = o.vsIds().find((v) => o.exists(`VERIFIABLE_SERVICE:${v}`, mid))
    for (const m of METHODS) {
      const path = m.name === 'INDEXER-QRY-4' ? `/v5/indexer/snapshot?vs_id=${vs}` : m.path
      const body = expectOk(await getAt({ api }, path, mid))
      expect(body.block_height).toBe(String(mid))
    }
  })
})
