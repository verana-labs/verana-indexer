import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const VS_PARAMS: ParamDef[] = [
  { name: 'vs_creation_fee', type: 'uint64' },
  { name: 'vid_rotation_max_transition', type: 'duration' },
  { name: 'vs_max_published_credentials', type: 'number' },
  { name: 'vs_max_document_size', type: 'number' },
]

export const VS_PARAMS_ENTITY = paramsEntity('vs', VS_PARAMS)

export const seedVsParams = (appState: unknown) => seedParams(appState, 'vs', VS_PARAMS)

export const vsUpdateParams = updateParamsHandler(VS_PARAMS_ENTITY, 'vs', VS_PARAMS)
