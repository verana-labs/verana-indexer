import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../src/api/framework/registry'
import { buildOracle, PARAMS_MODULES, type ParamsModule } from '../../helper/params_oracle'
import { recordingFile } from '../../helper/recordings'
import { expectRegistryShape } from '../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from './harness'

const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map(recordingFile)

const PATHS: Record<ParamsModule, string> = {
  vs: '/v5/verifiable-service/params',
  cs: '/v5/credential-schema/params',
  ac: '/v5/accreditation/params',
  td: '/v5/trust-deposit/params',
  ds: '/v5/distribution/params',
  xr: '/v5/exchange-rate/params',
}
const OBJECT: Record<ParamsModule, string> = {
  vs: 'VsParams',
  cs: 'CsParams',
  ac: 'AcParams',
  td: 'TdParams',
  ds: 'DsParams',
  xr: 'XrParams',
}

const DEC = { type: 'string', pattern: '^[0-9]+\\.[0-9]{18}$' }
const DURATION = { type: 'string', pattern: '^[0-9]+s$' }
const UINT = { type: 'string', pattern: '^(0|[1-9][0-9]*)$' }
const NUMBER = { type: 'integer' }
const TYPES: Record<string, Record<string, Record<string, unknown>>> = {
  VsParams: {
    vs_creation_fee: UINT,
    vid_rotation_max_transition: DURATION,
    vs_max_published_credentials: { anyOf: [NUMBER, { type: 'null' }] },
    vs_max_document_size: { anyOf: [NUMBER, { type: 'null' }] },
  },
  CsParams: { credential_schema_creation_fee: UINT, credential_schema_schema_max_size: UINT },
  AcParams: { accreditation_max_entries_per_participation: NUMBER },
  TdParams: {
    trust_deposit_rate: DEC,
    tu_peg_value_genesis: DEC,
    tu_decay_rate: DEC,
    epoch_length: DURATION,
    vua_reward_rate: DEC,
    vna_total_supply: UINT,
    network_gas_price: DEC,
    max_gas_per_msg_type: {
      type: 'array',
      items: {
        type: 'object',
        required: ['msg_type_url', 'max_gas'],
        additionalProperties: false,
        properties: { msg_type_url: { type: 'string' }, max_gas: UINT },
      },
    },
    pending_tu_decay_rate: { anyOf: [DEC, { type: 'null' }] },
  },
  DsParams: {
    validator_node_budget: DEC,
    council_budget: DEC,
    foundation_budget: DEC,
    validator_target_uptime: DEC,
    validator_min_uptime: DEC,
    vna_holder_max_yield_rate: DEC,
    unbonding_period: DURATION,
    bonding_enabled: { type: 'boolean' },
  },
  XrParams: { twap_window: DURATION },
}
for (const name of Object.keys(TYPES.CsParams ?? {})) void name
for (const f of [
  'credential_schema_issuer_grantor_accreditation_validity_period_max_days',
  'credential_schema_verifier_grantor_accreditation_validity_period_max_days',
  'credential_schema_issuer_accreditation_validity_period_max_days',
  'credential_schema_verifier_accreditation_validity_period_max_days',
  'credential_schema_holder_accreditation_validity_period_max_days',
  'credential_schema_presentation_validity_period_max_days',
])
  TYPES.CsParams[f] = NUMBER

// the object the registry lists: the params, with the pending rate beside them for td
const shapeOf = (mod: ParamsModule, body: { params: Record<string, unknown>; pending_tu_decay_rate?: unknown }) =>
  mod === 'td' ? { ...body.params, pending_tu_decay_rate: body.pending_tu_decay_rate } : body.params

let fx: ApiFixture
let oracle: Awaited<ReturnType<typeof buildOracle>>

beforeAll(async () => {
  oracle = await buildOracle(files)
  fx = await openApiFixture({ routes: await loadRoutes(), files })
})
afterAll(async () => {
  await fx?.close()
})

// genesis, each update height and the block before it, the end of the first segment, the restart block and the tip
const UPDATES: Record<ParamsModule, number[]> = { vs: [37, 884], cs: [], ac: [], td: [677, 690], ds: [703], xr: [] }
const heights = (mod: ParamsModule): number[] => {
  const set = new Set<number>([1, 36, 37, 918, 919, 961])
  for (const h of UPDATES[mod]) {
    set.add(h)
    set.add(h - 1)
  }
  return [...set].sort((a, b) => a - b)
}

const cases = PARAMS_MODULES.flatMap((mod) => heights(mod).map((h) => [mod, h] as const))

describe('params methods read the version in force at the response block (L1688 L2468 L2862 L2967 L3415 L4787)', () => {
  test.each(cases)('%s at block %i equals genesis plus the update events', async (mod, height) => {
    const reply = await fx.get(PATHS[mod], { 'at-block-height': String(height) })
    expect(reply.status).toBe(200)
    const expected = oracle.at(mod, height)
    expect(reply.json.block_height).toBe(String(height))
    expect(reply.json.params).toEqual(expected.params)
    expect(Object.keys(reply.json).sort()).toEqual(
      mod === 'td' ? ['block_height', 'params', 'pending_tu_decay_rate'] : ['block_height', 'params']
    )
    if (mod === 'td') expect(reply.json.pending_tu_decay_rate).toBe(expected.pending)
    expectRegistryShape(OBJECT[mod], shapeOf(mod, reply.json), {
      milestone: 'M1b',
      types: TYPES[OBJECT[mod]],
      closed: true,
    })
  })

  test.each(PARAMS_MODULES)('%s without the header is the last processed block', async (mod) => {
    const reply = await fx.get(PATHS[mod])
    expect(reply.status).toBe(200)
    expect(reply.json.block_height).toBe('961')
    expect(reply.json.params).toEqual(oracle.at(mod, 961).params)
  })

  test.each(PARAMS_MODULES)('%s takes no parameter: any parameter is 400', async (mod) => {
    for (const query of ['?x=1', '?limit=1', '?module=vs', '?id=1']) {
      const reply = await fx.get(`${PATHS[mod]}${query}`)
      expect(reply.status).toBe(400)
      expect(reply.headers['content-type']).toBe('application/problem+json')
    }
  })
})

describe('encodings of the params responses (E5 E7 E11)', () => {
  test('the genesis epoch_length 1m is "60s" and decimals carry 18 digits', async () => {
    const td = (await fx.get(PATHS.td, { 'at-block-height': '1' })).json
    expect(td.params.epoch_length).toBe('60s')
    expect(td.params.tu_decay_rate).toBe('0.001000000000000000')
    expect(td.pending_tu_decay_rate).toBeNull()
  })

  test('uint64 values are strings and uint32 values numbers', async () => {
    const cs = (await fx.get(PATHS.cs)).json.params
    expect(cs.credential_schema_schema_max_size).toBe('8192')
    expect(cs.credential_schema_presentation_validity_period_max_days).toBe(3650)
    expect((await fx.get(PATHS.ac)).json.params.accreditation_max_entries_per_participation).toBe(8)
    expect((await fx.get(PATHS.vs, { 'at-block-height': '37' })).json.params.vs_creation_fee).toBe('5')
  })

  test('a message with keys changes only the named parameter (vs at 37)', async () => {
    const before = (await fx.get(PATHS.vs, { 'at-block-height': '36' })).json.params
    const after = (await fx.get(PATHS.vs, { 'at-block-height': '37' })).json.params
    expect(before.vs_creation_fee).toBe('0')
    expect({ ...after, vs_creation_fee: '0' }).toEqual(before)
  })
})
