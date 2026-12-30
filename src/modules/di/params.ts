import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const DI_PARAMS: ParamDef[] = [{ name: 'digest_creation_fee', type: 'uint64' }]

export const DI_PARAMS_ENTITY = paramsEntity('di', DI_PARAMS)

export const seedDiParams = (appState: unknown) => seedParams(appState, 'di', DI_PARAMS)

export const diUpdateParams = updateParamsHandler(DI_PARAMS_ENTITY, 'di', DI_PARAMS)
