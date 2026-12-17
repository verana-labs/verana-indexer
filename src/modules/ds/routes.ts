import { paramsRoute } from '../_params/params_route'
import { DS_PARAMS, DS_PARAMS_ENTITY } from './params'

export default paramsRoute({
  path: '/v5/distribution/params',
  response: 'DsParams',
  entity: DS_PARAMS_ENTITY,
  params: DS_PARAMS,
})
