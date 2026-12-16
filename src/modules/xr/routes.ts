import { paramsRoute } from '../_params/params_route'
import { XR_PARAMS, XR_PARAMS_ENTITY } from './params'

export default paramsRoute({
  path: '/v5/exchange-rate/params',
  response: 'XrParams',
  entity: XR_PARAMS_ENTITY,
  params: XR_PARAMS,
})
