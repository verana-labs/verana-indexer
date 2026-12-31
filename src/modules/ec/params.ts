import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const EC_PARAMS: ParamDef[] = [{ name: 'ecosystem_creation_fee', type: 'uint64' }]

export const EC_PARAMS_ENTITY = paramsEntity('ec', EC_PARAMS)

export const seedEcParams = (appState: unknown) => seedParams(appState, 'ec', EC_PARAMS)

export const ecUpdateParams = updateParamsHandler(EC_PARAMS_ENTITY, 'ec', EC_PARAMS)
