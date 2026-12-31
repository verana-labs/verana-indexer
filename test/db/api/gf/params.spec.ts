import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { AC_PARAMS_ENTITY } from '../../../../src/modules/ac/params'
import { CO_PARAMS_ENTITY } from '../../../../src/modules/co/params'
import { CS_PARAMS_ENTITY } from '../../../../src/modules/cs/params'
import { DE_PARAMS_ENTITY } from '../../../../src/modules/de/params'
import { DI_PARAMS_ENTITY } from '../../../../src/modules/di/params'
import { DS_PARAMS_ENTITY } from '../../../../src/modules/ds/params'
import { EC_PARAMS_ENTITY } from '../../../../src/modules/ec/params'
import { TD_PARAMS_ENTITY } from '../../../../src/modules/td/params'
import { VS_PARAMS_ENTITY } from '../../../../src/modules/vs/params'
import { XR_PARAMS_ENTITY } from '../../../../src/modules/xr/params'
import { account, GF_PARAMS_ENTITY, type GfWorld, iso, openGfWorld } from '../../../helper/gf_world'
import { buildScenario, DEADLINE_NETWORK } from './scenario'
import { shape } from './shape'

jest.setTimeout(120000)

const CO = { corporation_creation_fee: '11' }
const EC = { ecosystem_creation_fee: '12' }
const DE = { vs_account_fee_period: '2592000s' }
const DI = { digest_creation_fee: '13' }
const CS = {
  credential_schema_creation_fee: '14',
  credential_schema_schema_max_size: '8192',
  credential_schema_issuer_grantor_accreditation_validity_period_max_days: 900,
  credential_schema_verifier_grantor_accreditation_validity_period_max_days: 901,
  credential_schema_issuer_accreditation_validity_period_max_days: 902,
  credential_schema_verifier_accreditation_validity_period_max_days: 903,
  credential_schema_holder_accreditation_validity_period_max_days: 904,
  credential_schema_presentation_validity_period_max_days: 905,
}
const AC = { accreditation_max_entries_per_participation: 7 }
const TD = {
  trust_deposit_rate: '0.200000000000000000',
  main_fiat_currency: 'USD',
  tu_peg_value_genesis: '1.000000000000000000',
  tu_decay_rate: '0.010000000000000000',
  epoch_length: '86400s',
  vua_reward_rate: '0.300000000000000000',
  vna_total_supply: '1000000000',
  network_gas_price: '0.000000000000000010',
  max_gas_per_msg_type: [{ msg_type_url: '/verana.gf.v1.MsgAcceptGovernanceFrameworkVersion', max_gas: '500000' }],
  pending_tu_decay_rate: null,
}
const DS = {
  validator_node_budget: '0.500000000000000000',
  validator_target_uptime: '0.990000000000000000',
  validator_min_uptime: '0.900000000000000000',
  council_budget: '0.100000000000000000',
  foundation_budget: '0.100000000000000000',
  foundation_account: account(9),
  vna_holder_max_yield_rate: '0.050000000000000000',
  unbonding_period: '1814400s',
  bonding_enabled: true,
}
const XR = { twap_window: '3600s' }
const VS = {
  vs_creation_fee: '1000',
  vid_rotation_max_transition: '604800s',
  vs_max_published_credentials: 100,
  vs_max_document_size: null,
}

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
  const ids: Record<string, number> = {}
  for (const [def, module, values] of [
    [CO_PARAMS_ENTITY, 'co', CO],
    [EC_PARAMS_ENTITY, 'ec', EC],
    [DE_PARAMS_ENTITY, 'de', DE],
    [DI_PARAMS_ENTITY, 'di', DI],
    [CS_PARAMS_ENTITY, 'cs', CS],
    [AC_PARAMS_ENTITY, 'ac', AC],
    [TD_PARAMS_ENTITY, 'td', TD],
    [DS_PARAMS_ENTITY, 'ds', DS],
    [XR_PARAMS_ENTITY, 'xr', XR],
    [VS_PARAMS_ENTITY, 'vs', VS],
  ] as const) {
    ids[module] = await w.entry(def, module)
    await w.put(def, ids[module], 1, values)
  }
  // 12: the grace minimum and the pending decay rate change
  await w.put(GF_PARAMS_ENTITY, 1, 12, { gf_acceptance_grace_min: '86400s', gf_document_creation_fee: '15' })
  await w.put(TD_PARAMS_ENTITY, ids.td, 12, { ...TD, pending_tu_decay_rate: '0.020000000000000000' })
}, 180000)
afterAll(async () => w?.close())

const GF = '/v5/governance-framework/params'
const NET = '/v5/indexer/params'
const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })

describe('GF-QRY-5 params', () => {
  test('N1 the grace minimum, the council, the NGF list, its deadline and the version in force', async () => {
    const reply = await w.get(GF, at(25))
    expect(reply.json).toEqual({
      block_height: '25',
      params: { gf_acceptance_grace_min: '86400s', gf_document_creation_fee: '15' },
      vpr_id: 'vpr-gf',
      council_account: account(250),
      network_governance_framework_versions: ['1', '2'],
      ngf_acceptance_deadline: iso(DEADLINE_NETWORK),
      ngf_version: 2,
    })
    shape('GovernanceFrameworkParams', reply.json)
  })

  test('N1 N9 the list appends at the add of a draft, the version in force and the deadline move at the increase', async () => {
    const state = async (h: number) => {
      const b = (await w.get(GF, at(h))).json
      return [b.network_governance_framework_versions, b.ngf_version, b.ngf_acceptance_deadline]
    }
    expect(await state(4)).toEqual([['1'], 1, null])
    expect(await state(5)).toEqual([['1', '2'], 1, null])
    expect(await state(19)).toEqual([['1', '2'], 1, null])
    expect(await state(20)).toEqual([['1', '2'], 2, iso(DEADLINE_NETWORK)])
  })

  test('G26 the grace minimum is the value in force at the response block', async () => {
    expect((await w.get(GF, at(11))).json.params.gf_acceptance_grace_min).toBe('2592000s')
    expect((await w.get(GF, at(12))).json.params.gf_acceptance_grace_min).toBe('86400s')
  })

  test('N7 no method parameters; the block height must be indexed', async () => {
    for (const q of ['bogus=1', 'limit=1', 'min_id=1', 'sort=id', 'ecosystem_id=1', 'network=true'])
      expect((await w.get(`${GF}?${q}`)).status).toBe(400)
    for (const h of [0, 51]) expect((await w.get(GF, at(h))).status).toBe(400)
    expect((await w.get(GF)).json.block_height).toBe('50')
  })
})

describe('INDEXER-QRY-8 network parameters', () => {
  const GROUPS = [
    'corporation',
    'ecosystem',
    'credential_schema',
    'accreditation',
    'trust_deposit',
    'distribution',
    'native_denom',
    'exchange_rate',
    'delegation',
    'digests',
    'verifiable_service',
    'network_fees',
    'network_governance',
    'governance_framework',
  ]

  test('L5678 N2 the fourteen groups with the fields of the table, in the encoding of their own methods', async () => {
    const reply = await w.get(NET, at(25))
    expect(reply.status).toBe(200)
    expect(Object.keys(reply.json).sort()).toEqual(['block_height', 'params'])
    expect(Object.keys(reply.json.params)).toEqual(GROUPS)
    expect(reply.json.params).toEqual({
      corporation: CO,
      ecosystem: EC,
      credential_schema: CS,
      accreditation: AC,
      trust_deposit: {
        trust_deposit_rate: TD.trust_deposit_rate,
        main_fiat_currency: 'USD',
        tu_peg_value_genesis: TD.tu_peg_value_genesis,
        tu_decay_rate: TD.tu_decay_rate,
        epoch_length: '86400s',
        vua_reward_rate: TD.vua_reward_rate,
        pending_tu_decay_rate: '0.020000000000000000',
      },
      distribution: DS,
      native_denom: { vna_total_supply: '1000000000' },
      exchange_rate: XR,
      delegation: DE,
      digests: DI,
      verifiable_service: VS,
      network_fees: { network_gas_price: TD.network_gas_price, max_gas_per_msg_type: TD.max_gas_per_msg_type },
      network_governance: {
        vpr_id: 'vpr-gf',
        council_account: account(250),
        network_governance_framework_versions: ['1', '2'],
        ngf_acceptance_deadline: iso(DEADLINE_NETWORK),
        ngf_version: 2,
      },
      governance_framework: { gf_acceptance_grace_min: '86400s', gf_document_creation_fee: '15' },
    })
    shape('NetworkParams', reply.json.params)
  })

  test('N3 every value equals the method of its group at the same block', async () => {
    for (const h of [1, 11, 12, 20, 50]) {
      const net = (await w.get(NET, at(h))).json.params
      const [cs, ac, td, ds, xr, vs, gf] = await Promise.all(
        [
          '/v5/credential-schema/params',
          '/v5/accreditation/params',
          '/v5/trust-deposit/params',
          '/v5/distribution/params',
          '/v5/exchange-rate/params',
          '/v5/verifiable-service/params',
          GF,
        ].map(async (p) => (await w.get(p, at(h))).json)
      )
      expect(net.credential_schema).toEqual(cs.params)
      expect(net.accreditation).toEqual(ac.params)
      expect(net.distribution).toEqual(ds.params)
      expect(net.exchange_rate).toEqual(xr.params)
      expect(net.trust_deposit.pending_tu_decay_rate).toBe(td.pending_tu_decay_rate)
      expect(net.trust_deposit.tu_decay_rate).toBe(td.params.tu_decay_rate)
      expect(net.native_denom.vna_total_supply).toBe(td.params.vna_total_supply)
      expect(net.network_fees).toEqual({
        network_gas_price: td.params.network_gas_price,
        max_gas_per_msg_type: td.params.max_gas_per_msg_type,
      })
      expect(net.verifiable_service).toEqual(vs.params)
      expect(net.governance_framework).toEqual(gf.params)
      const { block_height: _b, params: _p, ...gfRest } = gf
      expect(net.network_governance).toEqual(gfRest)
    }
  })

  test('N7 values are those in force at the response block', async () => {
    expect((await w.get(NET, at(11))).json.params.trust_deposit.pending_tu_decay_rate).toBeNull()
    expect((await w.get(NET, at(12))).json.params.trust_deposit.pending_tu_decay_rate).toBe('0.020000000000000000')
    expect((await w.get(NET, at(4))).json.params.network_governance.ngf_version).toBe(1)
    expect((await w.get(NET, at(25))).json.block_height).toBe('25')
  })

  test('N4 vpr_id is the one of the status method', async () => {
    const status = (await w.get('/v5/indexer/status')).json
    for (const h of [1, 50]) expect((await w.get(NET, at(h))).json.params.network_governance.vpr_id).toBe(status.vpr_id)
  })

  test('N7 no method parameters; the block height must be indexed', async () => {
    for (const q of ['bogus=1', 'limit=1', 'module=td', 'sort=id'])
      expect((await w.get(`${NET}?${q}`)).status).toBe(400)
    for (const h of [0, 51]) expect((await w.get(NET, at(h))).status).toBe(400)
    expect((await w.get(NET)).json.block_height).toBe('50')
  })

  test('a module without parameters at the block is 404 for the whole method', async () => {
    const early = await openGfWorld()
    try {
      expect((await early.get(NET, at(1))).status).toBe(404)
    } finally {
      await early.close()
    }
  })
})
