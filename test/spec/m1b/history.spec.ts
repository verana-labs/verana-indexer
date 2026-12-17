// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 9: INDEXER-QRY-7 Get Entity History (B44-B46, A16, P10-P12)
import { Buffer } from 'node:buffer'
import { checkItem, checkOrder, makeAccount, OWN_HISTORY, SERVED_HERE } from './_expect'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { allEvents, at, expectOk, expectProblem, get } from './_http'
import { eventsOf, loadRecording, type ModuleName, SEG1, SEG2, updateHeights } from './_recording'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)
const DB = dbName('history')
let api: Api

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  await syncRecording(DB, SEG2)
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  await api?.close()
})

const q = (type: string, key: string, extra = '') =>
  `/v5/indexer/history?entity_type=${type}&entity_key=${key}${extra ? `&${extra}` : ''}`

describe('P11 L800-809 history envelope', () => {
  it('{ block_height, entity_type, entity_key, activity } with the requested type and key', async () => {
    const body = expectOk(await get(api, q('MODULE_PARAMS', 'vs')))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('MODULE_PARAMS')
    expect(body.entity_key).toBe('vs')
    expect(body.block_height).toBe('961')
    for (const i of body.activity) {
      expect(i.entity_type).toBe('MODULE_PARAMS')
      expect(i.entity_key).toBe('vs')
    }
  })
})

describe('B45 L5424 timeline of MODULE_PARAMS: the GENESIS item and one item per update event, newest first', () => {
  it.each(['vs', 'cs', 'ac', 'td', 'ds', 'xr', 'gf'])('module %s', async (mod) => {
    const updates = mod === 'gf' ? [] : updateHeights(rec1, mod as ModuleName)
    const body = expectOk(await get(api, q('MODULE_PARAMS', mod)))
    const heights = body.activity.map((i: any) => i.height)
    expect(heights).toEqual([...updates].reverse().map(String).concat(['1']))
    const origins = body.activity.map((i: any) => i.origin)
    expect(origins).toEqual([...updates].map(() => 'PROPOSAL').concat(['GENESIS']))
    for (const i of body.activity) checkItem(i, [rec1, rec2])
    checkOrder([...body.activity].reverse(), [rec1, rec2])
  })

  it('At-Block-Height cuts the timeline: vs at 36 is the GENESIS item, at 37 two items, at 884 three', async () => {
    const counts: [number, number][] = [
      [1, 1],
      [36, 1],
      [37, 2],
      [883, 2],
      [884, 3],
      [961, 3],
    ]
    for (const [h, n] of counts) {
      const body = expectOk(await get(api, q('MODULE_PARAMS', 'vs'), at(h)))
      expect(body.block_height).toBe(String(h))
      expect(body.activity).toHaveLength(n)
    }
  })

  it('P12 L796 the GENESIS item is first in time: height = initial height, time = genesis_time', async () => {
    const body = expectOk(await get(api, q('MODULE_PARAMS', 'td', 'sort=id')))
    const first = body.activity[0]
    expect(first.origin).toBe('GENESIS')
    expect(first.height).toBe('1')
    expect(first.time).toBe(rec1.genesisTime)
    expect(first.event).toBeNull()
    expect(first.previous).toEqual({})
  })

  it('P13 L811 changes hold the keys the update names with values after it, previous the values before', async () => {
    const vs = expectOk(await get(api, q('MODULE_PARAMS', 'vs', 'sort=id'))).activity
    expect(vs[1].changes).toEqual({ vs_registration_deposit: '5' })
    expect(vs[1].previous).toEqual({ vs_registration_deposit: '0' })
    expect(vs[2].changes).toEqual({ vs_registration_deposit: '0' })
    expect(vs[2].previous).toEqual({ vs_registration_deposit: '5' })
    const td = expectOk(await get(api, q('MODULE_PARAMS', 'td', 'sort=id'))).activity
    const upd = (h: number) => {
      const ev = eventsOf(rec1.block(h)).find(
        (e) => e.event.module === 'td' && e.event.type === 'update_module_parameters'
      )
      return JSON.parse(ev?.event.attrs.msg ?? '{}')
    }
    expect(Object.keys(td[1].changes)).toEqual(['max_gas_per_msg_type'])
    expect(td[1].changes.max_gas_per_msg_type).toEqual(upd(677).params.max_gas_per_msg_type)
    expect(td[1].previous.max_gas_per_msg_type).toEqual(rec1.appState.td.params.max_gas_per_msg_type)
    expect(td[2].changes.max_gas_per_msg_type).toEqual(upd(690).params.max_gas_per_msg_type)
    expect(td[2].previous.max_gas_per_msg_type).toEqual(upd(677).params.max_gas_per_msg_type)
  })

  it('B31 the ds update names every parameter: changes carry all nine, previous the genesis values', async () => {
    const ds = expectOk(await get(api, q('MODULE_PARAMS', 'ds', 'sort=id'))).activity
    expect(ds).toHaveLength(2)
    expect(Object.keys(ds[1].changes).sort()).toEqual(
      [
        'bonding_enabled',
        'council_budget',
        'foundation_account',
        'foundation_budget',
        'unbonding_period',
        'validator_min_uptime',
        'validator_node_budget',
        'validator_target_uptime',
        'vna_holder_max_yield_rate',
      ].sort()
    )
    expect(Object.keys(ds[1].previous).sort()).toEqual(Object.keys(ds[1].changes).sort())
    expect(ds[1].previous.validator_node_budget).toBe('0.000000000000000000')
    expect(ds[1].changes.validator_node_budget).toBe('1.000000000000000000')
  })
})

describe('B44 EPOCH history: one timeline per epoch', () => {
  it.failing('EPOCH items pending (M5a2): epoch 0 closes at block 59: 404 before, the close_epoch items of ds and td from then on (key "0" is a valid epoch)', async () => {
    expectProblem(await get(api, q('EPOCH', '0'), at(58)), 404)
    const body = expectOk(await get(api, q('EPOCH', '0'), at(59)))
    expect(body.activity.every((i: any) => i.height === '59' && i.origin === 'END_BLOCK')).toBe(true)
    const modules = body.activity.filter((i: any) => i.event.type === 'close_epoch').map((i: any) => i.event.module)
    expect(modules.sort()).toEqual(['ds', 'td'])
    for (const i of body.activity) checkItem(i, [rec1, rec2])
  })

  it.failing('EPOCH items pending (M5a2): a key with no item at or before the response block is 404, with an item later it is 200 at that block', async () => {
    expectProblem(await get(api, q('EPOCH', '10'), at(100)), 404)
    expectProblem(await get(api, q('EPOCH', '10'), at(640)), 404)
    expect(expectOk(await get(api, q('EPOCH', '10'), at(641))).activity.length).toBeGreaterThan(0)
  })

  it.failing('EPOCH items pending (M5a2): epoch 15 closes in the first block of the restart chain', async () => {
    const body = expectOk(await get(api, q('EPOCH', '15')))
    expect(body.activity.every((i: any) => i.height === '919')).toBe(true)
  })
})

describe('B46 L5430-5441 types with a history method of their own are 400', () => {
  it.each(OWN_HISTORY)('%s', async (type) => {
    expectProblem(await get(api, q(type, '1')), 400)
    expectProblem(await get(api, q(type, '999999')), 400)
  })
})

describe('B46 unknown or malformed entity_type, missing parameters', () => {
  it.each([
    'FOO',
    'module_params',
    'Module_Params',
    '21',
    '0',
    'MODULE_PARAMS_',
    'MODULE%20PARAMS',
    'VERIFIABLE_SERVICES',
  ])('entity_type %s is 400', async (t) => {
    expectProblem(await get(api, q(t, 'vs')), 400)
  })

  it('a missing entity_type or entity_key is 400', async () => {
    expectProblem(await get(api, '/v5/indexer/history?entity_key=vs'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=&entity_key=vs'), 400)
    expectProblem(await get(api, '/v5/indexer/history?entity_type=MODULE_PARAMS&entity_key='), 400)
  })
})

const ACCT = makeAccount(7)
const digest = (n: number, plus = false): string => {
  const raw = Buffer.alloc(n, 1)
  if (plus) Buffer.from([0xfb, 0xef, 0xbe, 0xff, 0xff, 0xff]).copy(raw)
  return raw.toString('base64')
}

// [type, a key in the format of the type that no item has, keys not in the format]
const KEYS: [string, string, string[]][] = [
  ['GOVERNANCE_FRAMEWORK_VERSION', '999999', ['abc', '0', '01', '1/2', '-1', '1.5', '1%202']],
  ['GOVERNANCE_FRAMEWORK_DOCUMENT', '999999', ['abc', '0', '01', '1/2', '-1', '1.5']],
  ['EXCHANGE_RECORD', '999999', ['abc', '0', '01', '1/2', '-1']],
  ['SPONSOR_FAILURE', '999999', ['abc', '0', '01', '1/2', '-1']],
  ['GROUP', '999999', ['abc', '0', '01', '1/2', '-1']],
  ['GROUP_PROPOSAL', '999999', ['abc', '0', '01', '1/2', '-1']],
  ['EPOCH', '999999', ['abc', '-1', '01', '1/2', '1.5']],
  ['ECOSYSTEM_ACCEPTANCE', '999999/999999', ['1', '1/2/3', 'a/b', '1/', '/1', '0/1', '01/2']],
  ['ECOSYSTEM_BAR', '999999/999999', ['1', '1/2/3', 'a/b', '1/', '/1', '0/1']],
  ['SPONSORSHIP', '999999/999999', ['1', '1/2/3', 'a/b', '1/', '/1', '0/1']],
  [
    'DELEGATE_AUTHORIZATION',
    `999999/${ACCT}`,
    ['1', `${ACCT}`, '1/notanaccount', `abc/${ACCT}`, `1/${ACCT}/x`, `0/${ACCT}`],
  ],
  ['FEE_GRANT', `999999/${ACCT}`, ['1', `${ACCT}`, '1/notanaccount', `abc/${ACCT}`, `1/${ACCT}/x`]],
  ['EXCHANGE_RATE_AUTHORIZATION', `999999/${ACCT}`, ['1', `${ACCT}`, '1/notanaccount', `abc/${ACCT}`]],
  ['VALIDATOR', ACCT, ['abc', makeAccount(7, 'cosmos'), `${ACCT}x`, '1']],
  ['MODULE_PARAMS', 'vs', ['co', 'VS', 'xx', '1', 'vs/td', 'ds%20']],
  ['NETWORK_GOVERNANCE', 'network', ['x', 'NETWORK', '1', 'network/1']],
]

describe('A16 per-type key formats', () => {
  it('every served type has a key table here', () => {
    expect(new Set(KEYS.map((k) => k[0]).concat(['DIGEST']))).toEqual(new Set(SERVED_HERE))
  })

  it.each(
    KEYS.filter((k) => k[0] !== 'MODULE_PARAMS' && k[0] !== 'NETWORK_GOVERNANCE')
  )('%s: a well-formed key without item is 404', async (type, key) => {
    expectProblem(await get(api, q(type, encodeURIComponent(key))), 404)
  })

  it.each(KEYS)('%s: a key not in the format of its type is 400', async (type, _ok, bad) => {
    for (const key of bad) expectProblem(await get(api, q(type, key)), 400)
  })

  it('NETWORK_GOVERNANCE network is a valid key: 200 with its items or 404, never 400', async () => {
    const res = await get(api, q('NETWORK_GOVERNANCE', 'network'))
    expect([200, 404]).toContain(res.status)
    if (res.status === 404) expectProblem(res, 404)
  })

  it('MODULE_PARAMS accepts exactly the module names ac, cs, ds, gf, td, vs, xr', async () => {
    for (const m of ['ac', 'cs', 'ds', 'gf', 'td', 'vs', 'xr']) expectOk(await get(api, q('MODULE_PARAMS', m)))
  })

  it('DIGEST: standard base64 with padding of 48 or 64 bytes, percent-encoded; without item it is 404', async () => {
    for (const n of [48, 64]) {
      for (const plus of [false, true]) {
        expectProblem(await get(api, q('DIGEST', encodeURIComponent(digest(n, plus)))), 404)
      }
    }
  })

  it('DIGEST: wrong length, bad alphabet, missing padding, a raw "+" are 400', async () => {
    const bad = [
      encodeURIComponent(digest(32)),
      encodeURIComponent(digest(47)),
      encodeURIComponent(digest(65)),
      encodeURIComponent(digest(64).replace(/=+$/, '')),
      encodeURIComponent(digest(48, true).replace(/\+/g, '-')),
      '!!!',
      'abc',
      digest(48, true),
    ]
    for (const k of bad) expectProblem(await get(api, q('DIGEST', k)), 400)
  })

  it('B19 an account in a key is compared on decoded bytes: upper case is the same key (404, not 400), mixed case is malformed', async () => {
    expectProblem(await get(api, q('DELEGATE_AUTHORIZATION', `999999/${ACCT.toUpperCase()}`)), 404)
    expectProblem(await get(api, q('VALIDATOR', ACCT.toUpperCase())), 404)
    const mixed = ACCT.slice(0, 12) + ACCT.slice(12).toUpperCase()
    expectProblem(await get(api, q('VALIDATOR', mixed)), 400)
  })

  it('B44 an account key is lower-cased in the echo when the entity exists (checked on a VALIDATOR of the feed, if any)', async () => {
    const feed = await allEvents(api)
    const v = feed.find((e) => e.entity_type === 'VALIDATOR')
    if (!v) return
    const body = expectOk(await get(api, q('VALIDATOR', v.entity_key.toUpperCase())))
    expect(body.entity_key).toBe(v.entity_key)
    expect(body.activity.length).toBeGreaterThan(0)
  })
})

describe('P10 QRY-7 pagination parameters', () => {
  it('limit, min_id, max_id and sort apply to the history', async () => {
    const full = expectOk(await get(api, q('MODULE_PARAMS', 'td', 'sort=id'))).activity
    expect(full).toHaveLength(3)
    const one = expectOk(await get(api, q('MODULE_PARAMS', 'td', 'sort=id&limit=1'))).activity
    expect(one.map((i: any) => i.id)).toEqual([full[0].id])
    const rest = expectOk(await get(api, q('MODULE_PARAMS', 'td', `sort=id&min_id=${full[1].id}`))).activity
    expect(rest.map((i: any) => i.id)).toEqual([full[1].id, full[2].id])
    const newest = expectOk(await get(api, q('MODULE_PARAMS', 'td', `max_id=${full[2].id}`))).activity
    expect(newest.map((i: any) => i.id)).toEqual([full[1].id, full[0].id])
  })

  it('an empty page for a known key is 200 with activity [] (the key has items, the cursor excludes them)', async () => {
    const body = expectOk(await get(api, q('MODULE_PARAMS', 'td', 'min_id=999999999999')))
    expect(body.activity).toEqual([])
  })

  it('no history method takes a parameter it does not declare', async () => {
    expectProblem(await get(api, q('MODULE_PARAMS', 'td', 'bogus=1')), 400)
    expectProblem(await get(api, q('MODULE_PARAMS', 'td', 'trust_data=summary')), 400)
    expectProblem(await get(api, q('MODULE_PARAMS', 'td', 'include_deleted=true')), 400)
  })
})
