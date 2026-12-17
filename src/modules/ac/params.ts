import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const AC_PARAMS: ParamDef[] = [{ name: 'accreditation_max_entries_per_participation', type: 'uint32' }]

export const AC_PARAMS_ENTITY = paramsEntity('ac', AC_PARAMS)

export const seedAcParams = (appState: unknown) => seedParams(appState, 'ac', AC_PARAMS)

export const acUpdateParams = updateParamsHandler(AC_PARAMS_ENTITY, 'ac', AC_PARAMS)
