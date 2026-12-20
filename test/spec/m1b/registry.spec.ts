// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Registry check: every field of an M1b response owned by M1a or M1b is present, no later-milestone field is
import { readFileSync } from 'node:fs'
import { FIELDS_TSV as DEFAULT_FIELDS_TSV } from '../../helper/registry_shape'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { at, expectOk, get, PARAMS_PATHS } from './_http'
import { SEG1 } from './_recording'
import { connect, subscribe, type WsClient } from './_ws'

jest.setTimeout(120_000)

const FIELDS_TSV = process.env.M1B_FIELDS_TSV ?? DEFAULT_FIELDS_TSV

interface Row {
  object: string
  field: string
  kind: string
  owner: string
  status: string
  line: string
}

const rows: Row[] = readFileSync(FIELDS_TSV, 'utf8')
  .split('\n')
  .slice(1)
  .filter(Boolean)
  .map((l) => {
    const [object, field, kind, owner, status, line] = l.split('\t')
    return { object, field, kind, owner, status, line }
  })

// ruling A12: tu_decay_rate is served by M1b (the registry still lists M5a2)
const OWNER_OVERRIDE: Record<string, string> = {
  'TdParams.tu_decay_rate': 'M1a',
  'IndexerStatus.material_from_height': 'M1b',
  'IndexerStatus.vpr_whitelist': 'M1b',
  'IndexerStatus.ecs_whitelist': 'M1b',
  'IndexerStatus.ecs_whitelist_from_height': 'M1b',
}
const SERVED = new Set(['M0', 'M1a', 'M1b'])
const ownerOf = (r: Row) => OWNER_OVERRIDE[`${r.object}.${r.field}`] ?? r.owner

const has = (obj: any, path: string): boolean => {
  let cur = obj
  for (const part of path.split('.')) {
    if (cur === null || typeof cur !== 'object' || !Object.hasOwn(cur, part)) return false
    cur = cur[part]
  }
  return true
}

function check(object: string, instance: any): void {
  const objectRows = rows.filter((r) => r.object === object)
  expect(objectRows.length).toBeGreaterThan(0)
  const problems: string[] = []
  for (const r of objectRows) {
    const served = SERVED.has(ownerOf(r))
    // an `item` field (the DeletedMarker) appears only in deletion items
    if (served && r.kind !== 'item' && !has(instance, r.field))
      problems.push(`${object}.${r.field} (owner ${ownerOf(r)}) is missing`)
    if (!served && has(instance, r.field))
      problems.push(`${object}.${r.field} (owner ${ownerOf(r)}) must not be served yet`)
  }
  expect(problems).toEqual([])
}

const DB = dbName('registry')
let api: Api
let ws: WsClient | null = null

beforeAll(async () => {
  await syncRecording(DB, SEG1, { to: 869 })
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  ws?.close()
  await api?.close()
})

describe('registry: params objects', () => {
  it.each([
    ['VsParams', PARAMS_PATHS.vs],
    ['CsParams', PARAMS_PATHS.cs],
    ['AcParams', PARAMS_PATHS.ac],
    ['DsParams', PARAMS_PATHS.ds],
    ['XrParams', PARAMS_PATHS.xr],
  ])('%s fields are the keys of params', async (object, path) => {
    const body = expectOk(await get(api, path))
    check(object, body.params)
    // no field outside the registry either
    const known = new Set(rows.filter((r) => r.object === object).map((r) => r.field))
    for (const k of Object.keys(body.params)) expect(known.has(k)).toBe(true)
  })

  it('TdParams: the nine params plus pending_tu_decay_rate beside them; tu_decay_rate is served (A12)', async () => {
    const body = expectOk(await get(api, PARAMS_PATHS.td))
    check('TdParams', { ...body.params, pending_tu_decay_rate: body.pending_tu_decay_rate })
    expect(Object.hasOwn(body.params, 'tu_decay_rate')).toBe(true)
  })
})

describe('registry: indexer objects', () => {
  it('BlockHeight', async () => {
    check('BlockHeight', expectOk(await get(api, '/v5/indexer/block-height')))
  })

  it('IndexerStatus: the resolver fields are served', async () => {
    const st = expectOk(await get(api, '/v5/indexer/status'))
    check('IndexerStatus', st)
    for (const k of ['material_from_height', 'vpr_whitelist', 'ecs_whitelist', 'ecs_whitelist_from_height'])
      expect(Object.hasOwn(st, k)).toBe(true)
  })

  it('IndexerVersion (dotted names are the nested environment.network object)', async () => {
    check('IndexerVersion', expectOk(await get(api, '/v5/indexer/version')))
  })

  it('ListChanges and ActivityItem', async () => {
    for (const h of [1, 37, 677]) {
      const body = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(h)))
      check('ListChanges', body)
      expect(body.activity.length).toBeGreaterThan(0)
      for (const item of body.activity) check('ActivityItem', item)
    }
  })

  // spec L1286, L1328: close_epoch is an EPOCH item
  it('block 59, which closes epoch 0, has items that conform to ActivityItem', async () => {
    const body = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(59)))
    check('ListChanges', body)
    expect(body.activity.length).toBeGreaterThan(0)
    for (const item of body.activity) check('ActivityItem', item)
  })

  it('ListIndexerEvents and IndexerEvent (7 routing fields M1b, the ActivityItem fields M1a)', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?limit=1024'))
    check('ListIndexerEvents', body)
    expect(body.events.length).toBeGreaterThan(0)
    for (const e of body.events) check('IndexerEvent', e)
  })

  it('HistoryEnvelope', async () => {
    const body = expectOk(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=vs'))
    check('HistoryEnvelope', body)
    for (const item of body.activity) check('ActivityItem', item)
  })

  it('ProblemDetails', async () => {
    const res = await get(api, '/v5/indexer/events?limit=0')
    expect(res.status).toBe(400)
    check('ProblemDetails', res.json)
    const missing = await get(api, '/v5/indexer/history?entity_type=GROUP&entity_key=999999')
    expect(missing.status).toBe(404)
    check('ProblemDetails', missing.json)
  })
})

describe('registry: WebSocket messages', () => {
  it('IndexerEventsReady, IndexerEventsSubscribed, IndexerEventsBlock, IndexerEventsError', async () => {
    const c = await connect(api)
    ws = c.ws
    check('IndexerEventsReady', c.ready)
    const sub = await subscribe(c.ws, {})
    check('IndexerEventsSubscribed', sub)
    await syncRecording(DB, SEG1, { to: 884 })
    await notifyProcessed(DB)
    const blocks = await c.ws.blocks(15)
    for (const b of blocks) check('IndexerEventsBlock', b)
    const withEvents = blocks.find((b) => b.events.length > 0)
    expect(withEvents).toBeDefined()
    for (const e of (withEvents as { events: any[] }).events) check('IndexerEvent', e)
    c.ws.send({ action: 'subscribe', nope: 1 })
    const err = await c.ws.until((m) => m.type === 'error')
    check('IndexerEventsError', err)
  })

  it('every object of the registry with M1a or M1b fields is exercised or named as not served by M1b', () => {
    const exercised = new Set([
      'VsParams',
      'CsParams',
      'AcParams',
      'TdParams',
      'DsParams',
      'XrParams',
      'BlockHeight',
      'IndexerStatus',
      'IndexerVersion',
      'ListChanges',
      'ListIndexerEvents',
      'IndexerEvent',
      'ActivityItem',
      'HistoryEnvelope',
      'ProblemDetails',
      'IndexerEventsReady',
      'IndexerEventsSubscribed',
      'IndexerEventsBlock',
      'IndexerEventsError',
    ])
    // Coin, DeletedMarker (deletion items only) and VidRef belong to M1b/M1a but no M1b response carries them
    const notServed = new Set(['Coin', 'DeletedMarker', 'VidRef'])
    const objects = new Set(rows.filter((r) => SERVED.has(ownerOf(r))).map((r) => r.object))
    for (const o of objects) expect(exercised.has(o) || notServed.has(o)).toBe(true)
  })
})
