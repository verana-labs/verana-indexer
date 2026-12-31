import { readParams } from '../../modules/_params/params_route'
import { AC_PARAMS, AC_PARAMS_ENTITY } from '../../modules/ac/params'
import { CO_PARAMS, CO_PARAMS_ENTITY } from '../../modules/co/params'
import { CS_PARAMS, CS_PARAMS_ENTITY } from '../../modules/cs/params'
import { DE_PARAMS, DE_PARAMS_ENTITY } from '../../modules/de/params'
import { DI_PARAMS, DI_PARAMS_ENTITY } from '../../modules/di/params'
import { DS_PARAMS, DS_PARAMS_ENTITY } from '../../modules/ds/params'
import { EC_PARAMS, EC_PARAMS_ENTITY } from '../../modules/ec/params'
import { GF_PARAMS, GF_PARAMS_ENTITY } from '../../modules/gf/params'
import { TD_PARAMS_ENTITY } from '../../modules/td/params'
import { VS_PARAMS, VS_PARAMS_ENTITY } from '../../modules/vs/params'
import { XR_PARAMS_ENTITY } from '../../modules/xr/params'
import { type Body, defineRoute, notFound, type RouteCtx } from '../framework'
import { networkGovernance } from '../governance-framework/params'

type Values = Record<string, unknown>

const pick = (values: Values, names: string[]): Values => Object.fromEntries(names.map((n) => [n, values[n]]))

// The parameters of every module at the response block, grouped as the VPR groups them. Each value is the one of the
// method of its module.
export default defineRoute({
  path: '/v5/indexer/params',
  response: 'NetworkParams',
  handler: async (ctx: RouteCtx): Promise<Body> => {
    const read = async (entity: Parameters<typeof readParams>[1], names: string[]): Promise<Values> => {
      const row = await readParams(ctx, entity, names)
      if (!row) throw notFound('no parameters at this block')
      return row
    }
    const namesOf = (params: { name: string }[]) => params.map((p) => p.name)
    const co = await read(CO_PARAMS_ENTITY, namesOf(CO_PARAMS))
    const ec = await read(EC_PARAMS_ENTITY, namesOf(EC_PARAMS))
    const de = await read(DE_PARAMS_ENTITY, namesOf(DE_PARAMS))
    const di = await read(DI_PARAMS_ENTITY, namesOf(DI_PARAMS))
    const cs = await read(CS_PARAMS_ENTITY, namesOf(CS_PARAMS))
    const ac = await read(AC_PARAMS_ENTITY, namesOf(AC_PARAMS))
    const td = await read(TD_PARAMS_ENTITY, [
      'trust_deposit_rate',
      'main_fiat_currency',
      'tu_peg_value_genesis',
      'tu_decay_rate',
      'epoch_length',
      'vua_reward_rate',
      'pending_tu_decay_rate',
      'vna_total_supply',
      'network_gas_price',
      'max_gas_per_msg_type',
    ])
    const ds = await read(DS_PARAMS_ENTITY, namesOf(DS_PARAMS))
    const xr = await read(XR_PARAMS_ENTITY, ['twap_window'])
    const vs = await read(VS_PARAMS_ENTITY, namesOf(VS_PARAMS))
    const gf = await read(GF_PARAMS_ENTITY, namesOf(GF_PARAMS))
    const { vpr_id, ...network } = await networkGovernance(ctx)
    return {
      params: {
        corporation: co,
        ecosystem: ec,
        credential_schema: cs,
        accreditation: ac,
        trust_deposit: pick(td, [
          'trust_deposit_rate',
          'main_fiat_currency',
          'tu_peg_value_genesis',
          'tu_decay_rate',
          'epoch_length',
          'vua_reward_rate',
          'pending_tu_decay_rate',
        ]),
        distribution: ds,
        native_denom: pick(td, ['vna_total_supply']),
        exchange_rate: xr,
        delegation: de,
        digests: di,
        verifiable_service: vs,
        network_fees: pick(td, ['network_gas_price', 'max_gas_per_msg_type']),
        network_governance: { vpr_id, ...network },
        governance_framework: gf,
      },
    }
  },
})
