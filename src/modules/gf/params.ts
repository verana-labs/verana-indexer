import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const GF_PARAMS: ParamDef[] = [
  { name: 'gf_acceptance_grace_min', type: 'duration' },
  { name: 'gf_document_creation_fee', type: 'uint64' },
]

export const GF_PARAMS_ENTITY = paramsEntity('gf', GF_PARAMS)

export const seedGfParams = (appState: unknown) => seedParams(appState, 'gf', GF_PARAMS)

export const gfUpdateParams = updateParamsHandler(GF_PARAMS_ENTITY, 'gf', GF_PARAMS)
