import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const DE_PARAMS: ParamDef[] = [{ name: 'vs_account_fee_period', type: 'duration' }]

export const DE_PARAMS_ENTITY = paramsEntity('de', DE_PARAMS)

export const seedDeParams = (appState: unknown) => seedParams(appState, 'de', DE_PARAMS)

export const deUpdateParams = updateParamsHandler(DE_PARAMS_ENTITY, 'de', DE_PARAMS)
