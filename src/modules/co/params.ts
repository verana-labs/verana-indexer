import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const CO_PARAMS: ParamDef[] = [{ name: 'corporation_creation_fee', type: 'uint64' }]

export const CO_PARAMS_ENTITY = paramsEntity('co', CO_PARAMS)

export const seedCoParams = (appState: unknown) => seedParams(appState, 'co', CO_PARAMS)

export const coUpdateParams = updateParamsHandler(CO_PARAMS_ENTITY, 'co', CO_PARAMS)
