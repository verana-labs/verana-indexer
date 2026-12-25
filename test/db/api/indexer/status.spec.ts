import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import type { ChainProxy } from '../../../../src/core/proxy'
import { NodeStatusClient, ProxyClient } from '../../../../src/core/proxy'
import type { Transport } from '../../../../src/core/proxy/transport'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { fakeTransport, json } from '../../../unit/core/proxy/helpers'
import { DATETIME, expectProblem, type IndexerFixture, LAST, openIndexerFixture, SECOND_START } from './fixture'

const URL = '/v5/indexer/status'
const BASE = 'http://node'
const PRUNED =
  'codespace sdk code 38: not found: failed to load state at height 7; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 1200)'

interface Node {
  // first height whose state the node keeps
  from: number
  latest: number | null
}

// A node of the recordings' second chain: node_info, latest block, and the state probe
function node(spec: Node) {
  const f = fakeTransport((call) => {
    if (call.url.endsWith('/node_info')) {
      return json({
        default_node_info: { network: 'vna-idx5-2' },
        application_version: { app_name: 'veranad', version: '0.11.0', cosmos_sdk_version: 'v0.54.4' },
      })
    }
    if (call.url.endsWith('/blocks/latest')) {
      return spec.latest === null
        ? json({ message: 'down' }, 500)
        : json({ block: { header: { height: String(spec.latest) } } })
    }
    return Number(call.height) >= spec.from ? json({ params: {} }) : json({ code: 2, message: PRUNED }, 500)
  })
  return {
    ...f,
    proxy: chainProxy(f.transport),
    setLatest: (latest: number | null) => {
      spec.latest = latest
    },
  }
}

function chainProxy(transport: Transport, timeoutMs = 2000): ChainProxy {
  return {
    client: new ProxyClient({
      segmentFor: (h) =>
        h >= SECOND_START
          ? { chainId: 'vna-idx5-2', initialHeight: SECOND_START }
          : h >= 1
            ? { chainId: 'vna-idx5-1', initialHeight: 1 }
            : undefined,
      urls: { 'vna-idx5-1': BASE, 'vna-idx5-2': BASE },
      processedHeight: () => LAST,
      transport,
      timeoutMs,
    }),
    node: new NodeStatusClient(BASE, { transport, timeoutMs }),
  }
}

let f: IndexerFixture
let baseline: Record<string, unknown>

async function open(proxy?: unknown) {
  f = await openIndexerFixture({ proxy })
  baseline = await f.fx.t.db('indexer_state').where('id', 1).first()
}
const clearStored = () => f.setState({ node_latest_height: null })
const restore = () =>
  f.setState({
    is_running: baseline.is_running,
    is_crawling: baseline.is_crawling,
    stopped_at: baseline.stopped_at,
    stopped_reason: baseline.stopped_reason,
    last_error: baseline.last_error,
    processed_height: baseline.processed_height,
    chain_applied_height: baseline.chain_applied_height,
    history_complete: baseline.history_complete,
    node_latest_height: baseline.node_latest_height,
    heartbeat_at_ns: baseline.heartbeat_at_ns,
  })

describe('Get Indexer Status without a node (L5070-5105)', () => {
  beforeAll(() => open())
  afterEach(() => restore())
  afterAll(() => f.close())

  test('B34 every field owned by M1b, with the values of the replayed state', async () => {
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
    expect(r.json).toMatchObject({
      is_running: true,
      is_crawling: true,
      chain_id: 'vna-idx5-2',
      vpr_id: 'vna-idx5-1',
      last_processed_height: String(LAST),
      node_latest_height: String(LAST),
      catching_up: false,
      block_interval_ms: 6000,
      earliest_proxy_height: null,
      history_complete: true,
      stopped_at: null,
      stopped_reason: null,
      last_error: null,
    })
    expect(r.json.last_processed_time).toBe('2026-12-15T19:47:29.716266672Z')
    expect(r.json.last_processed_time).toMatch(DATETIME)
  })

  test('B35 the resolver fields: no material fetched before the tip, the whitelists of the state', async () => {
    const body = (await f.get(URL)).json
    expect(body).toMatchObject({
      material_from_height: null,
      vpr_whitelist: ['vpr:verana:vna-idx5-1'],
      ecs_whitelist: [],
      ecs_whitelist_from_height: String(body.segments[0].initial_height),
    })
  })

  test('ecs_whitelist holds the ids in force, the entries of the version that are not void (L5272)', async () => {
    const { db } = f.fx.t
    const eco = { entry_id: '9001' }
    await db('ecosystem_v').insert({
      entry_id: eco.entry_id,
      valid_from: '1',
      id: eco.entry_id,
      vs_id: '1',
      created: '1',
      archived: false,
      language: 'en',
      active_version: 1,
      modified: '1',
    })
    const late = '9999-12-31T23:59:59Z'
    await db('ecs_whitelist_version').insert({
      from_height: '1',
      ecosystem_ids: [eco.entry_id, '99999', '99998'],
      entries: JSON.stringify([
        { id: eco.entry_id, listed: late },
        { id: '99998', listed: null },
        { id: '99999', listed: late },
      ]),
    })
    try {
      const body = (await f.get(URL)).json
      expect(body.ecs_whitelist).toEqual([String(eco.entry_id)])
      expect(body.ecs_whitelist_from_height).toBe('1')
    } finally {
      await db('ecs_whitelist_version').delete()
      await db('ecosystem_v').where('entry_id', eco.entry_id).delete()
    }
  })

  test('B34 the body has no block_height field', async () => {
    expect((await f.get(URL)).json).not.toHaveProperty('block_height')
  })

  test('B34 segments oldest first, the current one has last_height null', async () => {
    const { segments } = (await f.get(URL)).json
    expect(segments).toEqual([
      {
        chain_id: 'vna-idx5-1',
        genesis: 'FIRST',
        initial_height: '1',
        genesis_time: '2026-12-15T19:30:23.798889044Z',
        last_height: '918',
      },
      {
        chain_id: 'vna-idx5-2',
        genesis: 'EXPORTED',
        initial_height: String(SECOND_START),
        genesis_time: '2026-12-15T19:46:45.832987Z',
        last_height: null,
      },
    ])
    for (const s of segments) expect(s.genesis_time).toMatch(DATETIME)
  })

  test('B34 history_complete follows the state', async () => {
    await f.setState({ history_complete: false })
    expect((await f.get(URL)).json.history_complete).toBe(false)
  })

  test('B34 the header is ignored, valid or not', async () => {
    for (const h of ['5', 'abc', '99999']) {
      const r = await f.get(URL, { 'At-Block-Height': h })
      expect(r.status).toBe(200)
      expect(r.json.last_processed_height).toBe(String(LAST))
    }
  })

  test('B8 a parameter is refused', async () => {
    expectProblem(await f.get(`${URL}?limit=3`), 400)
  })

  test('B34 A1 stopped: still answers 200 with is_running false and the stop headers', async () => {
    await f.setState({
      is_running: false,
      is_crawling: false,
      stopped_at: '1764597202120000000',
      stopped_reason: 'node unreachable',
      last_error: JSON.stringify({
        message: 'node read failed',
        timestamp: '2025-12-01T13:53:22.000Z',
        service: 'apply',
      }),
    })
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
    expect(r.json).toMatchObject({
      is_running: false,
      is_crawling: false,
      stopped_at: '2025-12-01T13:53:22.120Z',
      stopped_reason: 'node unreachable',
    })
    expect(r.headers['x-indexer-status']).toBe('stopped')
    expect(r.headers['x-crawling-status']).toBe('stopped')
    expect(r.headers['x-crawling-reason']).toBe('node unreachable')
    expect(r.headers['x-crawling-error']).toBe('node read failed')
    expect(r.headers['x-crawling-stopped-at']).toBe('2025-12-01T13:53:22.120Z')
  })

  test('A14 last_error has a message, a whole-second or 3-digit time and a service name of the list', async () => {
    await f.setState({
      last_error: JSON.stringify({ message: 'bad block', timestamp: '2025-12-01T13:53:22.000Z', service: 'apply' }),
    })
    expect((await f.get(URL)).json.last_error).toEqual({
      message: 'bad block',
      timestamp: '2025-12-01T13:53:22Z',
      service: 'apply',
    })
    await f.setState({
      last_error: JSON.stringify({ message: 'x', timestamp: '2025-12-01T13:53:22.125Z', service: 'resolver' }),
    })
    const error = (await f.get(URL)).json.last_error
    expect(error).toEqual({ message: 'x', timestamp: '2025-12-01T13:53:22.125Z', service: 'resolver' })
    expect(error.timestamp).toMatch(DATETIME)
  })

  test('B11 the initial height not processed is 503 also for the status', async () => {
    await f.setState({ processed_height: '0', chain_applied_height: '0' })
    expectProblem(await f.get(URL), 503)
  })

  test('a crawling applier with no heartbeat for max(3 intervals, 30 s) is reported as not crawling, running unchanged', async () => {
    const ns = (ms: number) => (BigInt(ms) * BigInt(1_000_000)).toString()
    await f.setState({
      is_crawling: true,
      stopped_at: null,
      stopped_reason: null,
      heartbeat_at_ns: ns(Date.now() - 5000),
    })
    let r = await f.get(URL)
    expect(r.json).toMatchObject({ is_running: true, is_crawling: true, stopped_at: null, stopped_reason: null })
    expect(r.headers['x-crawling-status']).toBe('active')

    const beat = Date.now() - 60_000
    await f.setState({ heartbeat_at_ns: ns(beat) })
    r = await f.get(URL)
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
    expect(r.json).toMatchObject({
      is_running: true,
      is_crawling: false,
      stopped_at: new Date(beat).toISOString().replace(/\.000Z$/, 'Z'),
      stopped_reason: 'no heartbeat',
    })
    expect(r.headers['x-indexer-status']).toBe('running')
    expect(r.headers['x-crawling-status']).toBe('stopped')
    expect(r.headers['x-crawling-reason']).toBe('no heartbeat')
    expect(r.headers['x-crawling-stopped-at']).toBe(r.json.stopped_at)
    // the other methods still answer (A1 concerns is_running only)
    expect((await f.get('/v5/indexer/block-height')).status).toBe(200)

    await f.setState({ heartbeat_at_ns: ns(Date.now()) })
    expect((await f.get(URL)).json.is_crawling).toBe(true)
  })

  test('B34 the state is read again after a notification', async () => {
    await f.setState({ is_crawling: false })
    expect((await f.get(URL)).json.is_crawling).toBe(false)
  })
})

describe('Get Indexer Status with the node height the applier stored', () => {
  const ns = (ms: number) => (BigInt(ms) * BigInt(1_000_000)).toString()
  beforeAll(() => open())
  afterEach(() => restore())
  afterAll(() => f.close())

  test('far behind: the stored height is served and the indexer is catching up', async () => {
    await f.setState({ processed_height: String(LAST - 10), node_latest_height: String(LAST + 40) })
    const r = await f.get(URL)
    expect(r.json).toMatchObject({ node_latest_height: String(LAST + 40), catching_up: true })
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
  })

  test('at the head: the stored height equals the last processed height and catching_up is false', async () => {
    await f.setState({ node_latest_height: String(LAST) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: String(LAST), catching_up: false })
  })

  test('a stored height one heartbeat old, below the last processed height, is not served below it', async () => {
    await f.setState({ node_latest_height: String(LAST - 3) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: String(LAST), catching_up: false })
  })

  test('a stopped applier gives null: the node is not known to be reachable', async () => {
    await f.setState({
      is_running: false,
      is_crawling: false,
      processed_height: String(LAST - 10),
      node_latest_height: String(LAST + 40),
    })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: null, catching_up: false })
  })

  test('an applier with no heartbeat for max(3 intervals, 30 s) gives null', async () => {
    await f.setState({
      is_crawling: true,
      processed_height: String(LAST - 10),
      node_latest_height: String(LAST + 40),
      heartbeat_at_ns: ns(Date.now() - 60_000),
    })
    expect((await f.get(URL)).json).toMatchObject({ is_crawling: false, node_latest_height: null, catching_up: false })
    await f.setState({ heartbeat_at_ns: ns(Date.now() - 5000) })
    expect((await f.get(URL)).json).toMatchObject({ is_crawling: true, node_latest_height: String(LAST + 40) })
  })

  test('a failed read of the node leaves no stored height: null', async () => {
    await f.setState({ processed_height: String(LAST - 10), node_latest_height: null })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: null, catching_up: false })
  })
})

describe('Get Indexer Status with a node (A8, A8b, A19)', () => {
  afterEach(async () => {
    await restore()
    await f.close()
  })

  test('B34 node_latest_height and catching_up when the node is ahead', async () => {
    const n = node({ from: 1, latest: LAST + 40 })
    await open(n.proxy)
    const r = await f.get(URL)
    expect(r.json).toMatchObject({ node_latest_height: String(LAST + 40), catching_up: true })
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
  })

  test('B34 node_latest_height never lags the last processed height while the applier moves', async () => {
    const n = node({ from: 1, latest: LAST - 8 })
    await open(n.proxy)
    await f.setState({ processed_height: String(LAST - 10) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: String(LAST - 8), catching_up: true })
    n.setLatest(LAST - 3)
    await f.setState({ processed_height: String(LAST - 5) })
    const r = await f.get(URL)
    expect(r.json).toMatchObject({ last_processed_height: String(LAST - 5), node_latest_height: String(LAST - 3) })
    expect(r.json.catching_up).toBe(true)
  })

  test('the REST value wins over the stored height', async () => {
    await open(node({ from: 1, latest: LAST + 40 }).proxy)
    await f.setState({ node_latest_height: String(LAST + 5) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: String(LAST + 40), catching_up: true })
  })

  test('the stored height serves when REST does not answer', async () => {
    await open(node({ from: 1, latest: null }).proxy)
    await f.setState({ node_latest_height: String(LAST + 5) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: String(LAST + 5), catching_up: true })
  })

  test('B34 a node that went down while the applier moved gives null', async () => {
    const n = node({ from: 1, latest: LAST - 8 })
    await open(n.proxy)
    await clearStored()
    await f.setState({ processed_height: String(LAST - 10) })
    await f.get(URL)
    n.setLatest(null)
    await f.setState({ processed_height: String(LAST - 5) })
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: null, catching_up: false })
  })

  test('B34 caught up: the node latest equals the last processed height, and one below it', async () => {
    for (const latest of [LAST, LAST - 1]) {
      const n = node({ from: 1, latest })
      await open(n.proxy)
      const r = await f.get(URL)
      expect(r.json).toMatchObject({ node_latest_height: String(latest), catching_up: false })
      await f.close()
    }
    await open()
  })

  test('A8 an archive node answers at the initial height of the current segment', async () => {
    const n = node({ from: 1, latest: LAST })
    await open(n.proxy)
    const r = await f.get(URL)
    expect(r.json.earliest_proxy_height).toBe(String(SECOND_START))
    const probes = n.calls.filter((c) => c.url.endsWith('/td/v1/params'))
    expect(probes).toEqual([{ url: `${BASE}/td/v1/params`, height: String(SECOND_START) }])
  })

  test('A8b a pruned node: the first retained height is found by binary search up to the node latest', async () => {
    const n = node({ from: 957, latest: LAST })
    await open(n.proxy)
    const r = await f.get(URL)
    expect(r.json.earliest_proxy_height).toBe('957')
    expect(r.json.node_latest_height).toBe(String(LAST))
    const probes = n.calls.filter((c) => c.url.endsWith('/td/v1/params'))
    expect(probes[0].height).toBe(String(SECOND_START))
    expect(probes.length).toBeLessThanOrEqual(2 + Math.ceil(Math.log2(LAST - SECOND_START)))
  })

  test('A8b only the latest state retained gives the latest height', async () => {
    const n = node({ from: LAST, latest: LAST })
    await open(n.proxy)
    expect((await f.get(URL)).json.earliest_proxy_height).toBe(String(LAST))
  })

  test('A8 a node that is down gives null for each node field, and the answer is still 200', async () => {
    const down: Transport = async () => {
      throw new Error('connection refused')
    }
    await open(chainProxy(down))
    await clearStored()
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ node_latest_height: null, catching_up: false, earliest_proxy_height: null })
    expectRegistryShape('IndexerStatus', r.json, { milestone: 'M8a', closed: true })
  })

  test('A8b a pruned node whose latest height is unknown gives null for earliest_proxy_height', async () => {
    const n = node({ from: 957, latest: null })
    await open(n.proxy)
    await clearStored()
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: null, earliest_proxy_height: null })
  })

  test('A19 the node answers are cached: a second status call makes no new node call', async () => {
    const n = node({ from: 957, latest: LAST })
    await open(n.proxy)
    await f.get(URL)
    const made = n.calls.length
    await f.get(URL)
    await f.get(URL)
    expect(n.calls).toHaveLength(made)
  })

  test('A19 a node that does not answer holds the status for no more than 1 s', async () => {
    const hang: Transport = () => new Promise(() => undefined)
    await open(chainProxy(hang, 5000))
    await clearStored()
    const started = Date.now()
    const r = await f.get(URL)
    const took = Date.now() - started
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ node_latest_height: null, earliest_proxy_height: null })
    expect(took).toBeGreaterThanOrEqual(900)
    expect(took).toBeLessThan(2500)
  })

  test('B34 the node fields are null when no proxy is configured at all', async () => {
    await open()
    await clearStored()
    expect((await f.get(URL)).json).toMatchObject({ node_latest_height: null, earliest_proxy_height: null })
  })
})
