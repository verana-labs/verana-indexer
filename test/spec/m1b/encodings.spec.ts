// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 2: encodings as they appear in M1b responses (E1-E22)
import { ENTITY_TYPES, ORIGINS, RE } from './_expect'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, get, PARAMS_PATHS } from './_http'
import { fractionDigits, loadRecording, SEG1, SEG2 } from './_recording'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)

describe('E1, E3 datetimes: 0/3/6/9 fraction digits, UTC Z, block time with its sub-second part', () => {
  const DB = dbName('enc_prog')
  let api: Api

  // two heights per fraction-digit count of the block header time (6, 7, 8, 9 digits in the recording)
  const picks = [6, 7, 8, 9]
    .flatMap((d) => rec1.blocks.filter((b) => fractionDigits(b.timeRaw) === d).slice(0, 2))
    .sort((a, b) => a.height - b.height)

  beforeAll(async () => {
    await syncRecording(DB, SEG1, { to: picks[0].height })
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    await api?.close()
  })

  it('the recording has block times with 6, 7, 8 and 9 fraction digits (so every grouping is exercised)', () => {
    expect(new Set(picks.map((b) => fractionDigits(b.timeRaw)))).toEqual(new Set([6, 7, 8, 9]))
  })

  it('E3 L47 block-height block_time and status last_processed_time are the header time, trailing zero groups dropped; E1 L5052 timestamp is wall clock', async () => {
    for (const b of picks) {
      const t0 = Date.now()
      await syncRecording(DB, SEG1, { to: b.height })
      await notifyProcessed(DB)
      const t1 = Date.now()
      const bh = expectOk(await get(api, '/v5/indexer/block-height'))
      expect(bh.height).toBe(String(b.height))
      expect(bh.block_time).toBe(b.time)
      expect(bh.block_time).toMatch(RE.time)
      expect(bh.timestamp).toMatch(RE.time)
      const wall = Date.parse(bh.timestamp)
      expect(wall).toBeGreaterThanOrEqual(t0 - 1500)
      expect(wall).toBeLessThanOrEqual(t1 + 1500)
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.last_processed_height).toBe(String(b.height))
      expect(st.last_processed_time).toBe(b.time)
    }
  })

  it('E1 an encoded time with 7 or 8 digits is padded to 9 (".1234567Z" is ".123456700Z")', () => {
    const seven = picks.find((b) => fractionDigits(b.timeRaw) === 7)
    expect(seven?.time).toMatch(/\.[0-9]{9}Z$/)
    const six = picks.find((b) => fractionDigits(b.timeRaw) === 6)
    expect(six?.time).toMatch(/\.[0-9]{6}Z$/)
  })
})

describe('encodings on a full two-segment index', () => {
  const DB = dbName('enc')
  let api: Api

  beforeAll(async () => {
    await syncRecording(DB, SEG1)
    await syncRecording(DB, SEG2)
    api = await startApi(DB)
  }, 600_000)

  afterAll(async () => {
    await api?.close()
  })

  it('E1 segments genesis_time and last_processed_time match the datetime regex', async () => {
    const st = expectOk(await get(api, '/v5/indexer/status'))
    expect(st.last_processed_time).toMatch(RE.time)
    expect(st.segments).toHaveLength(2)
    for (const s of st.segments) expect(s.genesis_time).toMatch(RE.time)
    expect(st.segments[0].genesis_time).toBe(rec1.genesisTime)
    expect(st.segments[1].genesis_time).toBe(rec2.genesisTime)
    expect(rec2.genesisTime).toMatch(/\.[0-9]{6}Z$/)
  })

  it('E1 E3 every item time matches the regex and is the block time (GENESIS: genesis_time)', async () => {
    const events = await allEvents(api)
    expect(events.length).toBeGreaterThan(10)
    for (const e of events) {
      expect(e.time).toMatch(RE.time)
      const rec = Number(e.height) >= rec2.initialHeight ? rec2 : rec1
      expect(e.time).toBe(e.origin === 'GENESIS' ? rec.genesisTime : rec.block(Number(e.height)).time)
    }
  })

  it('E4 a nullable value is null, the key is present: status', async () => {
    const st = expectOk(await get(api, '/v5/indexer/status'))
    for (const k of ['node_latest_height', 'earliest_proxy_height', 'stopped_at', 'stopped_reason', 'last_error']) {
      expect(Object.hasOwn(st, k)).toBe(true)
    }
    expect(st.stopped_reason).toBeNull()
    expect(st.last_error).toBeNull()
  })

  it('E4 null versus absent in items: GENESIS items carry tx_hash, msg_index, proposal_id, msg, event as null', async () => {
    const body = expectOk(await get(api, '/v5/indexer/changes?limit=1024', at(1)))
    const genesis = body.activity.filter((i: any) => i.origin === 'GENESIS')
    expect(genesis.length).toBeGreaterThan(0)
    for (const g of genesis) {
      for (const k of [
        'tx_hash',
        'msg_index',
        'proposal_id',
        'msg',
        'msg_type_url',
        'msg_type',
        'message',
        'signer',
        'corporation_id',
        'event',
      ]) {
        expect(Object.hasOwn(g, k)).toBe(true)
        expect(g[k]).toBeNull()
      }
      expect(g.attributes).toEqual({})
      expect(g.previous).toEqual({})
    }
  })

  it('E4 an empty events page has next_after_id null, count 0, key present', async () => {
    const body = expectOk(await get(api, '/v5/indexer/events?after_id=999999999&limit=5'))
    expect(body.events).toEqual([])
    expect(body.count).toBe(0)
    expect(Object.hasOwn(body, 'next_after_id')).toBe(true)
    expect(body.next_after_id).toBeNull()
  })

  it('E7 B22 heights and ids are decimal strings without sign or leading zero; counters and uint32 are numbers', async () => {
    const events = await allEvents(api)
    for (const e of events.slice(0, 400)) {
      expect(typeof e.id).toBe('string')
      expect(e.id).toMatch(RE.id)
      expect(typeof e.height).toBe('string')
      expect(e.height).toMatch(RE.id)
      if (e.msg_index !== null) expect(typeof e.msg_index).toBe('number')
      if (e.proposal_id !== null) expect(typeof e.proposal_id).toBe('string')
    }
    const page = expectOk(await get(api, '/v5/indexer/events?limit=3'))
    expect(typeof page.count).toBe('number')
    expect(typeof page.block_height).toBe('string')
    expect(typeof page.last_processed_height).toBe('string')
    expect(typeof page.after_block_height).toBe('string')
    const st = expectOk(await get(api, '/v5/indexer/status'))
    expect(typeof st.block_interval_ms).toBe('number')
    expect(typeof st.last_processed_height).toBe('string')
    for (const s of st.segments) {
      expect(typeof s.initial_height).toBe('string')
      expect(s.last_height === null || typeof s.last_height === 'string').toBe(true)
    }
  })

  it('E14 E15 E17 hashes are upper-case hex, accounts lower-case bech32, enums upper case', async () => {
    const events = await allEvents(api)
    for (const e of events) {
      if (e.tx_hash !== null) expect(e.tx_hash).toMatch(RE.hash)
      if (e.signer !== null) expect(e.signer).toMatch(RE.account)
      expect(ORIGINS).toContain(e.origin)
      expect(ENTITY_TYPES).toContain(e.entity_type)
      if (e.msg_type !== null) expect(e.msg_type).toMatch(RE.msgType)
      expect([...e.accounts].sort()).toEqual(e.accounts)
      expect(new Set(e.accounts).size).toBe(e.accounts.length)
      for (const a of e.accounts) expect(a).toBe(a.toLowerCase())
    }
  })

  it('E18 msg_type is MSG_TYPE_ plus the upper snake name or null (A17: null when the message has no MsgType value)', async () => {
    const events = await allEvents(api)
    const withMsg = events.filter((e) => e.msg !== null)
    expect(withMsg.length).toBeGreaterThan(0)
    for (const e of withMsg) expect(e.msg_type === null || /^MSG_TYPE_[A-Z0-9_]+$/.test(e.msg_type)).toBe(true)
    for (const e of events.filter((x) => x.msg === null)) expect(e.msg_type).toBeNull()
  })

  it('E19 response keys are snake_case', async () => {
    const snake = /^[a-z][a-z0-9]*(_[a-z0-9]+)*$/
    for (const p of [
      '/v5/indexer/block-height',
      '/v5/indexer/status',
      '/v5/indexer/version',
      '/v5/indexer/changes',
      '/v5/indexer/events?limit=5',
      ...Object.values(PARAMS_PATHS),
    ]) {
      const body = expectOk(await get(api, p))
      const walk = (v: any, skip = false): void => {
        if (Array.isArray(v)) {
          for (const x of v) walk(x, skip)
          return
        }
        if (v && typeof v === 'object') {
          for (const [k, x] of Object.entries(v)) {
            if (!skip) expect(k).toMatch(snake)
            // maps with data keys: message (proto JSON), attributes, changes, previous
            walk(x, skip || ['message', 'attributes', 'changes', 'previous'].includes(k))
          }
        }
      }
      walk(body)
    }
  })

  it('E5 E20 durations in item changes are "<n>s" (genesis "1m" is "60s", events carry bare seconds)', async () => {
    const td = expectOk(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td&sort=id'))
    const genesis = td.activity[0]
    expect(genesis.origin).toBe('GENESIS')
    expect(genesis.changes.epoch_length).toBe('60s')
    const ds = expectOk(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=ds&sort=id'))
    const update = ds.activity.find((i: any) => i.height === '703')
    expect(update.changes.unbonding_period).toBe('2419200s')
    for (const k of ['validator_node_budget', 'council_budget', 'foundation_budget'])
      expect(update.changes[k]).toMatch(RE.dec18)
  })

  it('E11 GENESIS td params item carries 18-digit decimals and a null pending rate', async () => {
    const td = expectOk(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=td&sort=id'))
    const c = td.activity[0].changes
    for (const k of [
      'trust_deposit_rate',
      'tu_peg_value_genesis',
      'tu_decay_rate',
      'vua_reward_rate',
      'network_gas_price',
    ]) {
      expect(c[k]).toMatch(RE.dec18)
    }
    expect(c.vna_total_supply).toMatch(RE.int)
    expect(c.pending_tu_decay_rate).toBeNull()
  })

  it('E7 E20 an update item names only the keys the message names, in the response encoding', async () => {
    const vs = expectOk(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key=vs&sort=id'))
    const at37 = vs.activity.find((i: any) => i.height === '37')
    expect(at37.changes).toEqual({ vs_registration_deposit: '5' })
    expect(at37.previous).toEqual({ vs_registration_deposit: '0' })
  })
})
