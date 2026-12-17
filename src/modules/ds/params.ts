import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const DS_PARAMS: ParamDef[] = [
  { name: 'validator_node_budget', type: 'dec' },
  { name: 'validator_target_uptime', type: 'dec' },
  { name: 'validator_min_uptime', type: 'dec' },
  { name: 'council_budget', type: 'dec' },
  { name: 'foundation_budget', type: 'dec' },
  { name: 'foundation_account', type: 'string' },
  { name: 'vna_holder_max_yield_rate', type: 'dec' },
  { name: 'unbonding_period', type: 'duration' },
  { name: 'bonding_enabled', type: 'bool' },
]

export const DS_PARAMS_ENTITY = paramsEntity('ds', DS_PARAMS)

export const seedDsParams = (appState: unknown) => seedParams(appState, 'ds', DS_PARAMS)

export const dsUpdateParams = updateParamsHandler(DS_PARAMS_ENTITY, 'ds', DS_PARAMS)
