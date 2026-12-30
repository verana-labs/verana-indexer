// Areas 5 and 2 (params): VS-QRY-4, CS-QRY-4, AC-QRY-6, TD-QRY-2, DS-QRY-1, XR-QRY-6 (B23-B32, E5, E7, E11)
import { RE } from './_expect'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { at, expectOk, get, PARAMS_PATHS } from './_http'
import { loadRecording, paramsAt, SEG1, SEG2, updateHeights } from './_recording'

jest.setTimeout(120_000)

const DB = dbName('params')
const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)
let api: Api

beforeAll(async () => {
  await syncRecording(DB, SEG1)
  await syncRecording(DB, SEG2)
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  await api?.close()
})

const recOf = (h: number) => (h >= rec2.initialHeight ? rec2 : rec1)

// genesis, between updates, after the last update, and the restart segment
type Routed = keyof typeof PARAMS_PATHS
const HEIGHTS: Record<Routed, number[]> = {
  vs: [1, 36, 37, 500, 883, 884, 918, 919, 961],
  cs: [1, 500, 918, 919, 961],
  ac: [1, 500, 918, 919, 961],
  td: [1, 676, 677, 689, 690, 918, 919, 961],
  ds: [1, 702, 703, 918, 919, 961],
  xr: [1, 500, 918, 919, 961],
}

const cases = (Object.keys(HEIGHTS) as Routed[]).flatMap((m) => HEIGHTS[m].map((h) => [m, h] as const))

describe('params methods: values at genesis, between updates and after the last update', () => {
  it.each(cases)('B24-B32 %s params at block %i equal genesis plus update events', async (mod, h) => {
    const body = expectOk(await get(api, PARAMS_PATHS[mod], at(h)))
    const expected = paramsAt(recOf(h), mod, h)
    expect(body.block_height).toBe(String(h))
    expect(body.params).toEqual(expected.params)
    if (mod === 'td') {
      expect(Object.keys(body).sort()).toEqual(['block_height', 'params', 'pending_tu_decay_rate'])
      expect(body.pending_tu_decay_rate).toBe(expected.pending)
    } else {
      expect(Object.keys(body).sort()).toEqual(['block_height', 'params'])
    }
  })

  it('B23-B32 without the header the view is at the last processed block (961)', async () => {
    for (const mod of Object.keys(PARAMS_PATHS) as Routed[]) {
      const body = expectOk(await get(api, PARAMS_PATHS[mod]))
      expect(body.block_height).toBe('961')
      expect(body.params).toEqual(paramsAt(rec2, mod, 961).params)
    }
  })

  it('B32 L4787 xr params carry only twap_window as a duration', async () => {
    const body = expectOk(await get(api, PARAMS_PATHS.xr))
    expect(Object.keys(body.params)).toEqual(['twap_window'])
    expect(body.params.twap_window).toBe('3600s')
  })
})

describe('B24 L1688 a message with keys changes only the named parameters', () => {
  it('vs update at 37 names vs_creation_fee only', async () => {
    expect(updateHeights(rec1, 'vs')).toEqual([37, 884])
    const before = expectOk(await get(api, PARAMS_PATHS.vs, at(36))).params
    const after = expectOk(await get(api, PARAMS_PATHS.vs, at(37))).params
    expect(before.vs_creation_fee).toBe('0')
    expect(after.vs_creation_fee).toBe('5')
    const { vs_creation_fee: _a, ...restBefore } = before
    const { vs_creation_fee: _b, ...restAfter } = after
    expect(restAfter).toEqual(restBefore)
  })

  it('vs creation fee is back to 0 at 884 (second update)', async () => {
    const body = expectOk(await get(api, PARAMS_PATHS.vs, at(884)))
    expect(body.params.vs_creation_fee).toBe('0')
    expect(body.params.vid_rotation_max_transition).toBe('15552000s')
    expect(body.params.vs_max_published_credentials).toBe(16)
    expect(body.params.vs_max_document_size).toBe(1048576)
  })

  it('td updates at 677 and 690 name max_gas_per_msg_type only', async () => {
    expect(updateHeights(rec1, 'td')).toEqual([677, 690])
    const p676 = expectOk(await get(api, PARAMS_PATHS.td, at(676)))
    const p677 = expectOk(await get(api, PARAMS_PATHS.td, at(677)))
    const p690 = expectOk(await get(api, PARAMS_PATHS.td, at(690)))
    expect(p677.params.max_gas_per_msg_type).not.toEqual(p676.params.max_gas_per_msg_type)
    expect(p690.params).toEqual(p676.params)
    const { max_gas_per_msg_type: _x, ...rest676 } = p676.params
    const { max_gas_per_msg_type: _y, ...rest677 } = p677.params
    expect(rest677).toEqual(rest676)
  })

  it('ds update at 703 names all nine parameters', async () => {
    expect(updateHeights(rec1, 'ds')).toEqual([703])
    const before = expectOk(await get(api, PARAMS_PATHS.ds, at(702))).params
    const after = expectOk(await get(api, PARAMS_PATHS.ds, at(703))).params
    expect(before.validator_node_budget).toBe('0.000000000000000000')
    expect(after.validator_node_budget).toBe('1.000000000000000000')
    expect(after.council_budget).toBe('2.000000000000000000')
    expect(after.foundation_budget).toBe('3.000000000000000000')
    expect(after.foundation_account).not.toBe(before.foundation_account)
  })

  it('cs, ac and xr have no update event: genesis values at every height', async () => {
    for (const mod of ['cs', 'ac', 'xr'] as const) {
      expect(updateHeights(rec1, mod)).toEqual([])
      const first = expectOk(await get(api, PARAMS_PATHS[mod], at(1))).params
      const last = expectOk(await get(api, PARAMS_PATHS[mod], at(918))).params
      expect(last).toEqual(first)
    }
  })
})

describe('B28 L2955-2967 TD params: rate in force and pending rate', () => {
  it('tu_decay_rate is served (ruling A12) and equals the genesis rate at every height of the recording', async () => {
    for (const h of [1, 59, 300, 677, 918, 961]) {
      const body = expectOk(await get(api, PARAMS_PATHS.td, at(h)))
      expect(body.params.tu_decay_rate).toBe('0.001000000000000000')
    }
  })

  it('pending_tu_decay_rate is null (present) when no update names a rate: key present, value null', async () => {
    for (const h of [1, 677, 961]) {
      const body = expectOk(await get(api, PARAMS_PATHS.td, at(h)))
      expect(Object.hasOwn(body, 'pending_tu_decay_rate')).toBe(true)
      expect(body.pending_tu_decay_rate).toBeNull()
    }
  })

  it('close_epoch events of the recording carry tu_decay_rate and no applied_tu_decay_rate: the rate does not change', async () => {
    const closes = rec1.blocks.filter((b) => b.finalize.some((e) => e.type === 'close_epoch' && e.module === 'td'))
    expect(closes.length).toBeGreaterThan(10)
    for (const b of closes) {
      const e = b.finalize.find((x) => x.type === 'close_epoch' && x.module === 'td')
      expect(e?.attrs.applied_tu_decay_rate).toBeUndefined()
    }
    const before = expectOk(await get(api, PARAMS_PATHS.td, at(58))).params
    const after = expectOk(await get(api, PARAMS_PATHS.td, at(59))).params
    expect(after).toEqual(before)
  })
})

describe('E5, E7, E11 encodings of the params responses', () => {
  it('E5 durations are "<n>s", the genesis "1m" epoch_length is 60s', async () => {
    const td = expectOk(await get(api, PARAMS_PATHS.td, at(1))).params
    expect(td.epoch_length).toBe('60s')
    const vs = expectOk(await get(api, PARAMS_PATHS.vs, at(1))).params
    const ds = expectOk(await get(api, PARAMS_PATHS.ds, at(1))).params
    const xr = expectOk(await get(api, PARAMS_PATHS.xr, at(1))).params
    for (const d of [td.epoch_length, vs.vid_rotation_max_transition, ds.unbonding_period, xr.twap_window]) {
      expect(d).toMatch(RE.duration)
    }
  })

  it('E11 decimals have exactly 18 fractional digits', async () => {
    const td = expectOk(await get(api, PARAMS_PATHS.td, at(1))).params
    for (const f of [
      'trust_deposit_rate',
      'tu_peg_value_genesis',
      'tu_decay_rate',
      'vua_reward_rate',
      'network_gas_price',
    ]) {
      expect(td[f]).toMatch(RE.dec18)
    }
    const ds = expectOk(await get(api, PARAMS_PATHS.ds, at(703))).params
    for (const f of [
      'validator_node_budget',
      'council_budget',
      'foundation_budget',
      'validator_target_uptime',
      'validator_min_uptime',
      'vna_holder_max_yield_rate',
    ]) {
      expect(ds[f]).toMatch(RE.dec18)
    }
  })

  it('E7 uint64 values are decimal strings, uint32 values are numbers', async () => {
    const td = expectOk(await get(api, PARAMS_PATHS.td)).params
    expect(td.vna_total_supply).toMatch(RE.int)
    expect(typeof td.vna_total_supply).toBe('string')
    for (const m of td.max_gas_per_msg_type) {
      expect(typeof m.max_gas).toBe('string')
      expect(m.max_gas).toMatch(RE.int)
      expect(typeof m.msg_type_url).toBe('string')
      expect(Object.keys(m).sort()).toEqual(['max_gas', 'msg_type_url'])
    }
    const cs = expectOk(await get(api, PARAMS_PATHS.cs)).params
    expect(typeof cs.credential_schema_schema_max_size).toBe('string')
    for (const [k, v] of Object.entries(cs)) {
      const text = k === 'credential_schema_schema_max_size' || k === 'credential_schema_creation_fee'
      expect(typeof v).toBe(text ? 'string' : 'number')
    }
    const ac = expectOk(await get(api, PARAMS_PATHS.ac)).params
    expect(typeof ac.accreditation_max_entries_per_participation).toBe('number')
  })

  it('B30 DS foundation_account is lower-case bech32 and bonding_enabled a boolean', async () => {
    const ds = expectOk(await get(api, PARAMS_PATHS.ds)).params
    expect(ds.foundation_account).toMatch(RE.account)
    expect(typeof ds.bonding_enabled).toBe('boolean')
  })
})
