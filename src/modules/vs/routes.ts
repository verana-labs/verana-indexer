import { paramsRoute } from '../_params/params_route'
import { VS_PARAMS, VS_PARAMS_ENTITY } from './params'

export default paramsRoute({
  path: '/v5/verifiable-service/params',
  response: 'VsParams',
  entity: VS_PARAMS_ENTITY,
  params: VS_PARAMS,
})
