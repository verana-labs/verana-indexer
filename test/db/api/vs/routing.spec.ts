import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { inWindow } from '../../../../src/api/indexer/routing'
import {
  type Filter,
  matches,
  type RoutedItem,
  resolveFilter,
  routedOfRow,
  whereSql,
} from '../../../../src/api/indexer/selection'
import { vsRoutingResolver } from '../../../../src/api/verifiable-service/routing'
import { closeVidRow, openVidRow } from '../../../../src/modules/vs/vid_history'
import {
  corporationSelects,
  holdersAt,
  type OracleItem,
  type OracleRow,
  lastMatching as oracleLast,
  readVsOracle,
  type VsOracle,
  vidSelects,
} from '../../../helper/vs_oracle'
import type { ApiFixture } from '../harness'
import { openVsFixture } from './fixture'

jest.setTimeout(180000)

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5')
const files = ['seg1-cut.jsonl.gz', 'seg1-gap.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(fixtures, f))

let fx: ApiFixture
let oracle: VsOracle
let rows: Record<string, unknown>[]
let items: RoutedItem[]
const eventOf = new Map<string, string>()
const heights: number[] = []

beforeAll(async () => {
  oracle = await readVsOracle(files)
  fx = await openVsFixture()
  rows = (await fx.t.db('activity_items').select().orderBy('id')) as Record<string, unknown>[]
  items = rows.map(routedOfRow)
  for (const r of rows) eventOf.set(String(r.id), String(r.event_type))
  heights.push(...[...oracle.blockTimes.keys()])
})
afterAll(async () => {
  await fx?.close()
})

const lastMatching = (row: OracleRow): number | null => oracleLast(oracle, row)
const itemOf = (i: RoutedItem): OracleItem => ({
  id: i.id,
  height: i.height,
  vsIds: i.vsIds,
  corporationIds: i.corporationIds,
  corporationId: i.corporationId,
  corpAll: i.corpAll,
  event: eventOf.get(i.id) ?? '',
})

const oracleIds = (vids: string[] | undefined, corporation: string | undefined, height: number): string[] =>
  items
    .filter(
      (i) =>
        i.height <= height &&
        (vids === undefined || vidSelects(oracle, itemOf(i), vids)) &&
        (corporation === undefined || corporationSelects(oracle, itemOf(i), corporation))
    )
    .map((i) => i.id)

const sqlIds = async (filter: Filter, height: number): Promise<string[]> => {
  const resolution = await resolveFilter(fx.t.db, filter, [vsRoutingResolver])
  const got = (
    await fx.t
      .db('activity_items')
      .select('id')
      .where(whereSql(filter, height, resolution))
      .orderBy('id')
  ).map((r) => String(r.id))
  const memory = items.filter((i) => i.height <= height && matches(i, filter, resolution)).map((i) => i.id)
  expect(got).toEqual(memory)
  return got
}

function prng(seed: number): () => number {
  let s = seed >>> 0
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0
    return s / 4294967296
  }
}

describe('the vs resolvers make the vids and corporation_id filters match the entries of the recording', () => {
  test('the rotated identifier selects its entry across the window', async () => {
    const row = oracle.rows.find((r) => r.vsId === 16 && r.replacedHeight !== null) as OracleRow
    const got = await sqlIds({ vids: [row.vid] }, oracle.tip)
    expect(got).toEqual(oracleIds([row.vid], undefined, oracle.tip))
    // the items of entry 16 after the rotation are selected by its former identifier only while the window runs
    const after = items.filter((i) => i.vsIds.includes('16') && i.height > (row.replacedHeight as number))
    const lastIn = lastMatching(row) as number
    for (const i of after) expect(got.includes(i.id)).toBe(i.height <= lastIn)
    expect(got.length).toBeGreaterThan(1)
  })

  test('many random filters select what the spec reading selects (fixed seed)', async () => {
    const rand = prng(20261217)
    const vidList = [...new Set(oracle.rows.map((r) => r.vid))]
    const corporations = [...new Set([...oracle.entries.values()].map((e) => String(e.corporationId)))]
    const pick = <T>(list: T[]): T => list[Math.floor(rand() * list.length)]
    const rotatedVid = (oracle.rows.find((r) => r.replacedHeight !== null && r.vsId === 16) as OracleRow).vid
    let nonEmpty = 0
    let total = 0
    for (let n = 0; n < 120; n++) {
      const vids = rand() < 0.7 ? [...new Set([pick(vidList), ...(rand() < 0.3 ? [rotatedVid] : [])])] : undefined
      const corporation = rand() < 0.5 || vids === undefined ? pick(corporations) : undefined
      const height = rand() < 0.6 ? oracle.tip : pick(heights)
      const filter: Filter = {}
      if (vids) filter.vids = vids
      if (corporation) filter.corporationId = corporation
      const got = await sqlIds(filter, height)
      expect({ vids, corporation, height, ids: got }).toEqual({
        vids,
        corporation,
        height,
        ids: oracleIds(vids, corporation, height),
      })
      total += got.length
      if (got.length > 0) nonEmpty++
    }
    expect(nonEmpty).toBeGreaterThan(40)
    expect(total).toBeGreaterThan(100)
    expect(nonEmpty).toBeLessThan(120)
  })

  test('the events route answers with the same events for vids and for corporation_id', async () => {
    const row = oracle.rows.find((r) => r.vsId === 16 && r.replacedHeight !== null) as OracleRow
    const reply = await fx.get(`/v5/indexer/events?vids=${encodeURIComponent(row.vid)}&limit=1024`)
    expect(reply.status).toBe(200)
    expect(holdersAt(oracle, row.vid, oracle.tip).current).toBeNull()
    expect(reply.json.events.length).toBe(oracleIds([row.vid], undefined, oracle.tip).length)
    const corp = await fx.get('/v5/indexer/events?corporation_id=13&limit=1024')
    expect(corp.status).toBe(200)
    expect(corp.json.events.length).toBe(oracleIds(undefined, '13', oracle.tip).length)
    expect(corp.json.events.length).toBeGreaterThan(0)
  })

  test.each([
    'vs_ids=9223372036854775808',
    'vs_ids=18446744073709551615',
    'corporation_id=9223372036854775808',
    'corporation_ids=18446744073709551615,13',
  ])('an id above 2^63-1 answers 200 and matches nothing: %s', async (query) => {
    const reply = await fx.get(`/v5/indexer/events?${query}&limit=1024`)
    expect(reply.status).toBe(200)
    expect(reply.json.events.length).toBe(query.endsWith(',13') ? oracleIds(undefined, '13', oracle.tip).length : 0)
  })
})

describe('resolver answers', () => {
  test('owners: the corporation of each entry and the block that created it', async () => {
    const out = await vsRoutingResolver.owners?.(fx.t.db, { entries: ['16', '1'], corporations: ['13'] })
    const byEntry = new Map((out ?? []).map((o) => [o.entry, o]))
    expect(byEntry.get('16')).toEqual({ entry: '16', corporation: '12', from: 105 })
    expect(byEntry.get('1')).toEqual({ entry: '1', corporation: '1', from: 1 })
    const ofThirteen = [...oracle.entries.values()].filter((e) => e.corporationId === 13).map((e) => String(e.id))
    expect(
      (out ?? [])
        .filter((o) => o.corporation === '13')
        .map((o) => o.entry)
        .sort()
    ).toEqual(ofThirteen.sort())
    expect(await vsRoutingResolver.owners?.(fx.t.db, {})).toEqual([])
  })

  test('vidRows: from the acquisition to the last block of the window; open rows have no end', async () => {
    const row = oracle.rows.find((r) => r.vsId === 16 && r.replacedHeight !== null) as OracleRow
    const out = (await vsRoutingResolver.vidRows?.(fx.t.db, { vids: [row.vid] })) ?? []
    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ entry: '16', vid: row.vid, from: row.acquiredHeight, to: lastMatching(row) })
    const open = (await vsRoutingResolver.vidRows?.(fx.t.db, { entries: ['98'] })) ?? []
    expect(open).toHaveLength(1)
    expect(open[0].to).toBeNull()
    const byRef = (await vsRoutingResolver.vidRows?.(fx.t.db, { refs: [out[0].ref] })) ?? []
    expect(byRef.map((r) => r.ref)).toEqual([out[0].ref])
    expect(await vsRoutingResolver.vidRows?.(fx.t.db, {})).toEqual([])
  })
})

describe('a row closed with no window', () => {
  const RESTARTED = 9001
  const ROTATED = 9002
  const timeOf = async (height: number): Promise<bigint> =>
    BigInt((await fx.t.db('blocks').where('height', String(height)).first()).time_ns)

  beforeAll(async () => {
    await fx.t.db.transaction(async (trx) => {
      for (const vsId of [RESTARTED, ROTATED]) {
        await openVidRow(trx, { vsId, vid: `did:example:old-${vsId}`, at: await timeOf(5), height: 5 })
      }
      await closeVidRow(trx, { vsId: RESTARTED, at: await timeOf(50), height: 50, transitionUntil: null })
      await closeVidRow(trx, { vsId: ROTATED, at: await timeOf(50), height: 50, transitionUntil: await timeOf(80) })
    })
  })
  afterAll(async () => {
    await fx.t
      .db('vid_history')
      .whereIn('vs_id', [String(RESTARTED), String(ROTATED)])
      .delete()
  })

  test('its window ends at the block before the one that closed it', async () => {
    const [row] = (await vsRoutingResolver.vidRows?.(fx.t.db, { entries: [String(RESTARTED)] })) ?? []
    expect(row).toMatchObject({ from: 5, to: 49 })
    expect(inWindow(row, 49)).toBe(true)
    expect(inWindow(row, 50)).toBe(false)
    expect(inWindow(row, oracle.tip)).toBe(false)
  })

  test('a row closed with a window keeps matching until the window ends', async () => {
    const [row] = (await vsRoutingResolver.vidRows?.(fx.t.db, { entries: [String(ROTATED)] })) ?? []
    expect(row).toMatchObject({ from: 5, to: 79 })
    expect(inWindow(row, 79)).toBe(true)
    expect(inWindow(row, 80)).toBe(false)
  })
})
