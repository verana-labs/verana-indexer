// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of live responses
// Live acceptance of the M1b methods against running services and a node
//   IDX5_LIVE_API=http://localhost:3001 IDX5_LIVE_NODE=http://idx5-chain-<name>:1317 [IDX5_LIVE_RECORDING=<file>]
//   jest --selectProjects replay test/replay/m1b_live.spec.ts   (run where both addresses answer)
// The chain has closed an epoch that applied a changed `tu_decay_rate`.
import { readFileSync } from 'node:fs'
import { describe, expect, test } from '@jest/globals'
import { buildOracle, normalize, PARAMS_MODULES, type ParamsModule } from '../helper/params_oracle'
import { expectRegistryShape } from '../helper/registry_shape'

const API = process.env.IDX5_LIVE_API
const NODE = process.env.IDX5_LIVE_NODE ?? ''
const RECORDING = process.env.IDX5_LIVE_RECORDING
const live = API ? describe : describe.skip

interface Reply {
  status: number
  headers: Record<string, string>
  json: any
}

async function call(base: string, path: string, headers: Record<string, string> = {}): Promise<Reply> {
  const res = await fetch(`${base}${path}`, { headers })
  const text = await res.text()
  let json: any = null
  try {
    json = JSON.parse(text)
  } catch {
    // not JSON
  }
  return { status: res.status, headers: Object.fromEntries(res.headers.entries()), json }
}
const api = (path: string, headers: Record<string, string> = {}) => call(API as string, path, headers)
const node = (path: string, height?: number) =>
  call(NODE, path, height === undefined ? {} : { 'x-cosmos-block-height': String(height) })

const out = (text: string) => process.stdout.write(`${text}\n`)

const SHAPE = { milestone: 'M1b', closed: true } as const
const RE = {
  time: /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{3}|\.[0-9]{6}|\.[0-9]{9})?Z$/,
  int: /^(0|[1-9][0-9]*)$/,
  id: /^[1-9][0-9]*$/,
  hash: /^[0-9A-F]{64}$/,
  account: /^verana1[02-9ac-hj-np-z]{38,}$/,
  msgType: /^MSG_TYPE_[A-Z0-9_]+$/,
  semver:
    /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$/,
}
const canon = (v: unknown): string =>
  JSON.stringify(v, (_, x) =>
    x && typeof x === 'object' && !Array.isArray(x)
      ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b)))
      : x
  )

const PATHS: Record<ParamsModule, { path: string; node: string; object: string }> = {
  vs: { path: '/v5/verifiable-service/params', node: '/vs/v1/params', object: 'VsParams' },
  cs: { path: '/v5/credential-schema/params', node: '/cs/v1/params', object: 'CsParams' },
  ac: { path: '/v5/accreditation/params', node: '/ac/v1/params', object: 'AcParams' },
  td: { path: '/v5/trust-deposit/params', node: '/td/v1/params', object: 'TdParams' },
  ds: { path: '/v5/distribution/params', node: '/ds/v1/params', object: 'DsParams' },
  xr: { path: '/v5/exchange-rate/params', node: '/xr/v1/params', object: 'XrParams' },
}

const tipNow = async (): Promise<number> => Number((await api('/v5/indexer/block-height')).json.height)

// every event of QRY-6 up to a block, as the chain goes on meanwhile, paged to a short page
async function allEvents(tip: number, query = '', limit = 100): Promise<any[]> {
  const out: any[] = []
  let after = ''
  for (;;) {
    const r = await api(`/v5/indexer/events?limit=${limit}${query}${after}`, { 'at-block-height': String(tip) })
    expect(r.status).toBe(200)
    out.push(...r.json.events)
    if (r.json.events.length < limit) return out
    after = `&after_id=${r.json.next_after_id}`
  }
}

async function history(type: string, key: string): Promise<any[]> {
  const out: any[] = []
  let min = ''
  for (;;) {
    const r = await api(
      `/v5/indexer/history?entity_type=${type}&entity_key=${encodeURIComponent(key)}&limit=100&sort=id${min}`
    )
    if (r.status === 404) return []
    expect(r.status).toBe(200)
    out.push(...r.json.activity)
    if (r.json.activity.length < 100) return out
    min = `&min_id=${BigInt(r.json.activity[r.json.activity.length - 1].id) + BigInt(1)}`
  }
}

live('M1b methods against the running services', () => {
  test('status and version: every field non-null where the node answers, status headers present', async () => {
    const r = await api('/v5/indexer/status')
    expect(r.status).toBe(200)
    expectRegistryShape('IndexerStatus', r.json, { ...SHAPE, milestone: 'M8a' })
    const s = r.json
    expect(s.is_running).toBe(true)
    expect(s.is_crawling).toBe(true)
    for (const f of ['node_latest_height', 'earliest_proxy_height', 'block_interval_ms', 'chain_id', 'vpr_id']) {
      expect([f, s[f] === null]).toEqual([f, false])
    }
    expect(s.node_latest_height).toMatch(RE.id)
    expect(typeof s.catching_up).toBe('boolean')
    expect(s.earliest_proxy_height).toBe('1')
    expect(s.block_interval_ms).toBe(1000)
    expect(s.last_processed_time).toMatch(RE.time)
    expect(s.segments.length).toBeGreaterThanOrEqual(1)
    expect(s.segments[0]).toMatchObject({ genesis: 'FIRST', initial_height: '1' })
    expect(r.headers['x-indexer-status']).toBe('running')
    expect(r.headers['x-crawling-status']).toBe('active')
    expect(r.headers['x-crawling-reason']).toBeUndefined()

    // no version to give before the release tools set 5.y.z in package.json
    const released = JSON.parse(readFileSync('package.json', 'utf8')).version.startsWith('5.')
    const v = await api('/v5/indexer/version')
    expect(v.status).toBe(released ? 200 : 500)
    if (released) {
      expectRegistryShape('IndexerVersion', v.json, { ...SHAPE, types: undefined })
      expect(v.json.app_version).toMatch(RE.semver)
      expect(v.json.spec_version).toMatch(RE.semver)
      const net = v.json.environment.network
      expect(net.chain_id).toBe(s.chain_id)
      for (const f of ['app_name', 'node_version', 'cosmos_sdk_version']) expect(typeof net[f]).toBe('string')
      expect(net.cosmos_sdk_version).toMatch(/^v[0-9]+\.[0-9]+\.[0-9]+/)
    }

    const h = await api('/v5/indexer/block-height')
    expect(h.status).toBe(200)
    expectRegistryShape('BlockHeight', h.json, SHAPE)
    expect(h.json.height).toMatch(RE.id)
  })

  test('the six params methods equal the node at each update height, the block before, height 1 and the tip', async () => {
    const tip = await tipNow()
    const oracle = RECORDING ? await buildOracle([RECORDING]) : null
    const differences: string[] = []
    let compared = 0
    for (const mod of PARAMS_MODULES) {
      const updates = (await history('MODULE_PARAMS', mod)).map((i) => Number(i.height))
      const heights = new Set<number>([1, tip])
      for (const h of updates) {
        heights.add(h)
        heights.add(h - 1)
      }
      for (const height of [...heights].filter((h) => h >= 1 && h <= tip).sort((a, b) => a - b)) {
        const mine = await api(PATHS[mod].path, { 'at-block-height': String(height) })
        expect([mod, height, mine.status]).toEqual([mod, height, 200])
        expect(mine.json.block_height).toBe(String(height))
        expectRegistryShape(
          PATHS[mod].object,
          { ...mine.json.params, ...(mod === 'td' ? { pending_tu_decay_rate: mine.json.pending_tu_decay_rate } : {}) },
          { ...SHAPE }
        )
        if (mod !== 'ds') {
          const theirs = await node(PATHS[mod].node, height)
          if (canon(mine.json.params) !== canon(normalize(theirs.json.params)))
            differences.push(`${mod}@${height} node`)
          if (mod === 'td' && canon(mine.json.pending_tu_decay_rate) !== canon(theirs.json.pending_tu_decay_rate)) {
            differences.push(`${mod}@${height} pending`)
          }
        }
        if (oracle) {
          const expected = oracle.at(mod, height)
          if (canon(mine.json.params) !== canon(expected.params)) differences.push(`${mod}@${height} oracle`)
        }
        compared++
      }
    }
    out(`params parity: ${compared} module heights compared, ${differences.length} differences`)
    expect(differences).toEqual([])
    expect(compared).toBeGreaterThan(20)
  }, 600_000)

  test('QRY-6: every event renders with the regexes and the registry, paging to a short page', async () => {
    const tip = await tipNow()
    const all = await allEvents(tip)
    expect(all.length).toBeGreaterThan(20)
    let previous = BigInt(0)
    const seen = new Set<string>()
    for (const e of all) {
      expectRegistryShape('IndexerEvent', e, SHAPE)
      expect(e.id).toMatch(RE.id)
      expect(BigInt(e.id) > previous).toBe(true)
      previous = BigInt(e.id)
      expect(seen.has(e.id)).toBe(false)
      seen.add(e.id)
      expect(e.time).toMatch(RE.time)
      expect(e.height).toMatch(RE.id)
      expect(['GENESIS', 'TX', 'PROPOSAL', 'END_BLOCK']).toContain(e.origin)
      if (e.tx_hash !== null) expect(e.tx_hash).toMatch(RE.hash)
      if (e.msg_type !== null) expect(e.msg_type).toMatch(RE.msgType)
      if (e.signer !== null) expect(e.signer).toMatch(RE.account)
      for (const a of e.accounts) expect(a).toMatch(RE.account)
      expect(typeof e.network).toBe('boolean')
    }
    // a limit that does not divide the total: the pages give the same list
    const small = await allEvents(tip, '', 7)
    expect(small.map((e) => e.id)).toEqual(all.map((e) => e.id))
    const empty = await api(`/v5/indexer/events?limit=5&after_id=${previous}`, { 'at-block-height': String(tip) })
    expect(empty.json.events).toEqual([])
    expect(empty.json.next_after_id).toBeNull()
    expectRegistryShape('ListIndexerEvents', empty.json, SHAPE)
  }, 300_000)

  test('QRY-6: filters on real signers and network, with paging to a short page', async () => {
    const tip = await tipNow()
    const all = await allEvents(tip)
    const signers = [...new Set(all.map((e) => e.signer).filter((s) => s !== null))] as string[]
    const accounts = [...new Set(all.flatMap((e) => e.accounts))] as string[]
    expect(signers.length).toBeGreaterThan(0)
    const net = await allEvents(tip, '&network=true', 9)
    expect(net.map((e) => e.id)).toEqual(all.filter((e) => e.network).map((e) => e.id))
    const off = await allEvents(tip, '&network=false', 9)
    expect(off.map((e) => e.id)).toEqual(all.map((e) => e.id))
    for (const who of accounts.slice(0, 6)) {
      const mine = await allEvents(tip, `&accounts=${who}`, 3)
      expect(mine.map((e) => e.id)).toEqual(all.filter((e) => e.accounts.includes(who)).map((e) => e.id))
      const both = await allEvents(tip, `&accounts=${who}&network=true`, 3)
      expect(both.map((e) => e.id)).toEqual(all.filter((e) => e.accounts.includes(who) || e.network).map((e) => e.id))
    }
    const unknown = await api(`/v5/indexer/events?accounts=verana1${'q'.repeat(38)}`)
    expect(unknown.status).toBeLessThan(500)
    out(`filters: ${signers.length} signers, ${accounts.length} routed accounts, ${all.length} events`)
  }, 300_000)

  test('QRY-5: the items of every block with items, with next_change_at walking the chain', async () => {
    const tip = await tipNow()
    const all = await allEvents(tip)
    const heights = [...new Set(all.map((e) => Number(e.height)))].sort((a, b) => a - b)
    let at = heights[0]
    let walked = 0
    const visited: number[] = []
    for (;;) {
      const r = await api('/v5/indexer/changes?limit=1024', { 'at-block-height': String(at) })
      expect(r.status).toBe(200)
      expectRegistryShape('ListChanges', r.json, SHAPE)
      for (const item of r.json.activity) {
        expectRegistryShape('ActivityItem', item, SHAPE)
        expect(item.height).toBe(String(at))
        walked++
      }
      visited.push(at)
      if (r.json.next_change_at === null || Number(r.json.next_change_at) > tip) break
      expect(Number(r.json.next_change_at)).toBeGreaterThan(at)
      at = Number(r.json.next_change_at)
    }
    expect(visited).toEqual(heights)
    expect(walked).toBe(all.length)
    const empty = await api('/v5/indexer/changes', {
      'at-block-height': String(heights[0] + 1 === heights[1] ? heights[1] + 1 : heights[0] + 1),
    })
    expect(empty.status).toBe(200)
  }, 300_000)

  test('QRY-7: MODULE_PARAMS keys, the other served types found live, 404 for an unknown key', async () => {
    for (const mod of ['vs', 'cs', 'ac', 'td', 'ds', 'xr', 'gf']) {
      const r = await api(`/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=${mod}&sort=id`)
      expect(r.status).toBe(200)
      expectRegistryShape('HistoryEnvelope', r.json, SHAPE)
      expect(r.json.activity.length).toBeGreaterThanOrEqual(1)
      expect(r.json.activity[0].origin).toBe('GENESIS')
      for (const item of r.json.activity) {
        expectRegistryShape('ActivityItem', item, SHAPE)
        expect(item.entity_key).toBe(mod)
      }
    }
    // a key that is not a module is malformed, a well-formed key with no entry is 404
    const unknown = await api('/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=zz')
    expect(unknown.status).toBe(400)
    expectRegistryShape('ProblemDetails', unknown.json, SHAPE)
    const missing = await api('/v5/indexer/history?entity_type=GROUP_PROPOSAL&entity_key=999999999')
    expect(missing.status).toBe(404)
    expectRegistryShape('ProblemDetails', missing.json, SHAPE)
    const own = await api('/v5/indexer/history?entity_type=CORPORATION&entity_key=1')
    expect(own.status).toBe(400)
    const all = await allEvents(await tipNow())
    const types = new Map<string, string>()
    for (const e of all) if (e.entity_type && e.entity_key) types.set(`${e.entity_type}\t${e.entity_key}`, e.entity_key)
    let checked = 0
    for (const k of types.keys()) {
      const [type, key] = k.split('\t')
      const r = await api(`/v5/indexer/history?entity_type=${type}&entity_key=${encodeURIComponent(key)}`)
      if (r.status === 400) continue
      expect([k, r.status]).toEqual([k, 200])
      for (const item of r.json.activity) expectRegistryShape('ActivityItem', item, SHAPE)
      checked++
    }
    out(`history: ${types.size} entity keys seen, ${checked} on served types read`)
  }, 300_000)

  test('TD decay path: a pending rate, its application at an epoch close, the rate in force named again', async () => {
    const items = await history('MODULE_PARAMS', 'td')
    const closes = items.filter((i) => i.origin === 'END_BLOCK' && i.attributes?.applied_tu_decay_rate !== undefined)
    out(`td: ${items.length} MODULE_PARAMS items, ${closes.length} close_epoch items with applied_tu_decay_rate`)
    // TD-QRY-2 at the block before, at, and after each close_epoch equals the node
    for (const close of closes) {
      const h = Number(close.height)
      expect(close.changes.pending_tu_decay_rate).toBeNull()
      expect(close.previous.pending_tu_decay_rate).toBe(close.attributes.applied_tu_decay_rate)
      for (const at of [h - 1, h, h + 1]) {
        const mine = await api(PATHS.td.path, { 'at-block-height': String(at) })
        const theirs = await node(PATHS.td.node, at)
        expect([at, canon(mine.json.params), canon(mine.json.pending_tu_decay_rate)]).toEqual([
          at,
          canon(theirs.json.params),
          canon(theirs.json.pending_tu_decay_rate),
        ])
      }
      const before = await api(PATHS.td.path, { 'at-block-height': String(h - 1) })
      const after = await api(PATHS.td.path, { 'at-block-height': String(h) })
      expect(before.json.pending_tu_decay_rate).toBe(close.attributes.applied_tu_decay_rate)
      expect(after.json.params.tu_decay_rate).toBe(close.attributes.applied_tu_decay_rate)
      expect(after.json.pending_tu_decay_rate).toBeNull()
    }
    expect(closes.length).toBeGreaterThanOrEqual(1)
  })
})
