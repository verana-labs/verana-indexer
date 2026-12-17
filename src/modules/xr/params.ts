import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const XR_PARAMS: ParamDef[] = [{ name: 'twap_window', type: 'duration' }]

export const XR_PARAMS_ENTITY = paramsEntity('xr', XR_PARAMS)

export const seedXrParams = (appState: unknown) => seedParams(appState, 'xr', XR_PARAMS)

export const xrUpdateParams = updateParamsHandler(XR_PARAMS_ENTITY, 'xr', XR_PARAMS)
