// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 7: INDEXER-QRY-5 List Changes (B37-B38, A15, P8, P12)
import { checkItem, checkOrder, sameJson } from './_expect'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, get, walkChanges } from './_http'
import { eventsOf, loadRecording, type ModuleName, paramsAt, SEG1, SEG2 } from './_recording'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)
const recs = [rec1, rec2]
const DB = dbName('changes')
let api: Api
let pages: { height: number; body: any }[] = []

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  await syncRecording(DB, SEG2)
  api = await startApi(DB)
  pages = await walkChanges(api, 1, 961)
}, 900_000)

afterAll(async () => {
  await api?.close()
})

const itemsAt = (h: number): any[] => pages.find((p) => p.height === h)?.body.activity ?? []

describe('B37 L5151-5167 the items of one block', () => {
  it('response is { block_height, next_change_at, activity }', async () => {
    const body = expectOk(await get(api, '/v5/indexer/changes', at(37)))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'next_change_at'])
    expect(body.block_height).toBe('37')
    expect(typeof body.next_change_at === 'string' || body.next_change_at === null).toBe(true)
  })

  it('without the header the evaluation block is the last processed block (961)', async () => {
    const body = expectOk(await get(api, '/v5/indexer/changes?limit=1024'))
    expect(body.block_height).toBe('961')
    expect(body.next_change_at).toBeNull()
    expect(body.activity.every((i: any) => i.height === '961')).toBe(true)
  })

  it('the walk by next_change_at reaches blocks with items and every page holds only items of its block', () => {
    // the genesis block and the parameter updates; the 15 epoch closings join them with M5a2
    expect(pages.length).toBeGreaterThan(5)
    for (const p of pages) {
      expect(p.body.block_height).toBe(String(p.height))
      for (const i of p.body.activity) expect(i.height).toBe(String(p.height))
    }
  })

  // spec L1286, L1328: close_epoch is an END_BLOCK EPOCH item; the td and ds handlers of the epoch come with M5a2
  it.failing('EPOCH items pending (M5a2): the walk reaches the block of every close_epoch', () => {
    const heights = rec1.blocks.filter((b) => b.finalize.some((e) => e.type === 'close_epoch')).map((b) => b.height)
    expect(pages.map((p) => p.height)).toEqual(expect.arrayContaining(heights))
  })

  it('B38 every item is checked against the recording: time, tx hash, event attributes, origin', () => {
    for (const p of pages) for (const item of p.body.activity) checkItem(item, recs)
  })

  it('B38 L5166 inside a block: GENESIS, then transactions in block order, then end-block events; ids ascending', () => {
    for (const p of pages) checkOrder(p.body.activity, recs)
    // origin rank never goes back inside a block
    const rank: Record<string, number> = { GENESIS: 0, TX: 1, PROPOSAL: 1, END_BLOCK: 2 }
    for (const p of pages) {
      const r = p.body.activity.map((i: any) => rank[i.origin])
      expect([...r].sort((a, b) => a - b)).toEqual(r)
    }
  })

  it('B38 the item ids are unique and increasing across the whole feed', () => {
    let prev = 0n
    for (const p of pages) {
      for (const i of p.body.activity) {
        expect(BigInt(i.id)).toBeGreaterThan(prev)
        prev = BigInt(i.id)
      }
    }
  })

  it('the sum of the per-block pages equals the QRY-6 feed (same items, same ids)', async () => {
    const events = await allEvents(api)
    const fromPages = pages.flatMap((p) => p.body.activity)
    expect(fromPages.map((i: any) => i.id)).toEqual(events.map((e: any) => e.id))
  })
})

describe('B38 L5033, L5166 genesis items come first at the initial height', () => {
  it('block 1: GENESIS items, MODULE_PARAMS of every VPR module among them, before any other item', () => {
    const items = itemsAt(1)
    const genesis = items.filter((i) => i.origin === 'GENESIS')
    expect(genesis.length).toBeGreaterThanOrEqual(7)
    expect(items.slice(0, genesis.length).every((i) => i.origin === 'GENESIS')).toBe(true)
    const keys = genesis.filter((i) => i.entity_type === 'MODULE_PARAMS').map((i) => i.entity_key)
    expect(new Set(keys)).toEqual(new Set(['ac', 'cs', 'ds', 'gf', 'td', 'vs', 'xr']))
    for (const g of genesis) expect(g.height).toBe('1')
  })

  it.each([
    'ac',
    'cs',
    'ds',
    'td',
    'vs',
    'xr',
  ] as ModuleName[])('P12 L796 GENESIS item of %s params carries the full seeded state', (mod) => {
    const item = itemsAt(1).find((i) => i.entity_type === 'MODULE_PARAMS' && i.entity_key === mod)
    const expected = paramsAt(rec1, mod, 1).params
    for (const [k, v] of Object.entries(expected)) expect(item.changes[k]).toEqual(v)
    expect(item.previous).toEqual({})
  })

  it.failing('EPOCH items pending (M5a2): the restart block 919: GENESIS items of the exported genesis first, then the end-block events', () => {
    const items = itemsAt(919)
    expect(items.length).toBeGreaterThan(0)
    const rank: Record<string, number> = { GENESIS: 0, TX: 1, PROPOSAL: 1, END_BLOCK: 2 }
    const r = items.map((i) => rank[i.origin])
    expect([...r].sort((a, b) => a - b)).toEqual(r)
    for (const g of items.filter((i) => i.origin === 'GENESIS')) {
      expect(g.time).toBe(rec2.genesisTime)
      expect(g.height).toBe('919')
    }
    // the first block of the new chain also closes epoch 15
    expect(items.some((i) => i.origin === 'END_BLOCK' && i.event?.type === 'close_epoch')).toBe(true)
  })

  it('Genesis and restarts, step 3: an exported entity equal to the indexer state produces no GENESIS item (module params unchanged by the export)', () => {
    const modules: ModuleName[] = ['ac', 'cs', 'ds', 'td', 'vs', 'xr']
    const items919 = itemsAt(919).filter((i) => i.origin === 'GENESIS' && i.entity_type === 'MODULE_PARAMS')
    for (const m of modules) {
      const before = paramsAt(rec1, m, 918)
      const after = paramsAt(rec2, m, 919)
      const differs = !sameJson(before, after)
      expect(items919.some((i) => i.entity_key === m)).toBe(differs)
    }
    expect(sameJson(rec1.appState.gf.params, rec2.appState.gf.params)).toBe(true)
    expect(items919.some((i) => i.entity_key === 'gf')).toBe(false)
  })
})

describe('B37 next_change_at and A15 empty blocks', () => {
  it('next_change_at is the first later block with at least one item', () => {
    for (let i = 0; i + 1 < pages.length; i++) {
      expect(pages[i].body.next_change_at).toBe(String(pages[i + 1].height))
    }
    expect(pages[pages.length - 1].body.next_change_at).toBeNull()
  })

  it('A15 a block with no item is 200 with activity [] and the next block with items', async () => {
    const gap = pages.find((p, i) => i + 1 < pages.length && pages[i + 1].height > p.height + 1)
    expect(gap).toBeDefined()
    const empty = (gap as { height: number }).height + 1
    const next = pages[pages.findIndex((p) => p.height === (gap as { height: number }).height) + 1].height
    const body = expectOk(await get(api, '/v5/indexer/changes', at(empty)))
    expect(body.activity).toEqual([])
    expect(body.block_height).toBe(String(empty))
    expect(body.next_change_at).toBe(String(next))
    // the last block of the gap too
    const last = expectOk(await get(api, '/v5/indexer/changes', at(next - 1)))
    expect(last.activity).toEqual([])
    expect(last.next_change_at).toBe(String(next))
  })

  it('every block of a sample of gaps is empty', async () => {
    let checked = 0
    for (let i = 0; i + 1 < pages.length && checked < 60; i++) {
      for (let h = pages[i].height + 1; h < pages[i + 1].height && checked < 60; h += 7) {
        const body = expectOk(await get(api, '/v5/indexer/changes', at(h)))
        expect(body.activity).toEqual([])
        expect(body.next_change_at).toBe(String(pages[i + 1].height))
        checked++
      }
    }
    expect(checked).toBeGreaterThan(10)
  })

  it('an empty block with min_id and max_id is still 200 and empty', async () => {
    const gap = pages.find((p, i) => i + 1 < pages.length && pages[i + 1].height > p.height + 1)
    const h = (gap as { height: number }).height + 1
    const body = expectOk(await get(api, '/v5/indexer/changes?min_id=1&max_id=999999999&limit=3', at(h)))
    expect(body.activity).toEqual([])
  })
})

describe('known events of the recording are items of their block', () => {
  it.each([
    ['vs', 37, 'PROPOSAL'],
    ['td', 677, 'PROPOSAL'],
    ['td', 690, 'PROPOSAL'],
    ['ds', 703, 'PROPOSAL'],
    ['vs', 884, 'PROPOSAL'],
  ])('L1288, L1329, L1340 %s update_module_parameters at %i is a MODULE_PARAMS item with origin %s', (mod, h, origin) => {
    const items = itemsAt(h).filter((i) => i.entity_type === 'MODULE_PARAMS' && i.entity_key === mod)
    expect(items).toHaveLength(1)
    const item = items[0]
    expect(item.origin).toBe(origin)
    expect(item.event).toEqual({ module: mod, type: 'update_module_parameters' })
    expect(item.msg).toBe('MsgUpdateParams')
    expect(item.msg_type_url).toMatch(/\.MsgUpdateParams$/)
    expect(item.proposal_id).toMatch(/^[1-9][0-9]*$/)
    expect(item.corporation_id).toBeNull()
    const block = (h >= 919 ? rec2 : rec1).block(h)
    const ev = eventsOf(block).find((e) => e.event.module === mod && e.event.type === 'update_module_parameters')
    expect(item.signer).toBe(JSON.parse(ev?.event.attrs.msg ?? '{}').signer)
    expect(item.tx_hash).toBe(ev?.tx?.hash)
    expect(item.attributes).toEqual({})
    expect(item.message).toEqual(JSON.parse(ev?.event.attrs.msg ?? '{}'))
  })

  it.failing('EPOCH items pending (M5a2): L1286, L1328 each close_epoch of td and ds at an epoch boundary is an END_BLOCK EPOCH item with the emitted attributes', () => {
    const heights = rec1.blocks.filter((b) => b.finalize.some((e) => e.type === 'close_epoch')).map((b) => b.height)
    expect(heights.length).toBe(15)
    for (const h of heights) {
      const items = itemsAt(h).filter((i) => i.event?.type === 'close_epoch')
      expect(items.map((i) => i.event.module).sort()).toEqual(expect.arrayContaining(['ds', 'td']))
      for (const i of items) {
        expect(i.origin).toBe('END_BLOCK')
        expect(i.entity_type).toBe('EPOCH')
        expect(i.tx_hash).toBeNull()
        expect(i.msg_index).toBeNull()
        expect(i.msg).toBeNull()
      }
    }
  })
})

describe('B37 next_change_at is null until a later item is indexed', () => {
  const DBP = dbName('changes_prog')
  let papi: Api

  beforeAll(async () => {
    await syncRecording(DBP, SEG1, { to: 100 })
    papi = await startApi(DBP)
  }, 600_000)

  afterAll(async () => {
    await papi?.close()
  })

  it('at the last processed block the next change is unknown (null), after more blocks it names the block', async () => {
    const before = expectOk(await get(papi, '/v5/indexer/changes'))
    expect(before.block_height).toBe('100')
    expect(before.next_change_at).toBeNull()
    // the next item is the first group of a corporation, in block 101
    await syncRecording(DBP, SEG1, { to: 300 })
    await notifyProcessed(DBP)
    expect(expectOk(await get(papi, '/v5/indexer/changes', at(100))).next_change_at).toBe('101')
    // the parameter update of block 677 follows block 676
    await syncRecording(DBP, SEG1, { to: 700 })
    await notifyProcessed(DBP)
    const after = expectOk(await get(papi, '/v5/indexer/changes', at(100)))
    expect(after.next_change_at).toBe('101')
    expect(expectOk(await get(papi, '/v5/indexer/changes', at(676))).next_change_at).toBe('677')
    const there = expectOk(await get(papi, '/v5/indexer/changes', at(677)))
    expect(there.activity.length).toBeGreaterThan(0)
    const latest = expectOk(await get(papi, '/v5/indexer/changes'))
    expect(latest.block_height).toBe('700')
  })
})

describe('B37 next_change_at names the epoch closing', () => {
  const DBE = dbName('changes_epoch')
  let eapi: Api

  beforeAll(async () => {
    await syncRecording(DBE, SEG1, { to: 300 })
    eapi = await startApi(DBE)
  }, 600_000)

  afterAll(async () => {
    await eapi?.close()
  })

  // the first close_epoch after block 100 is at block 118; the td and ds handlers of the epoch come with M5a2
  it.failing('EPOCH items pending (M5a2): block 118 holds the epoch closing', async () => {
    const origins = expectOk(await get(eapi, '/v5/indexer/changes', at(118))).activity.map((i: any) => i.origin)
    expect(origins).toContain('END_BLOCK')
  })
})
