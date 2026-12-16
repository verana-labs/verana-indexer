import { paramsRoute } from '../_params/params_route'
import { TD_PARAMS, TD_PARAMS_ENTITY } from './params'

export default paramsRoute({
  path: '/v5/trust-deposit/params',
  response: 'TdParams',
  entity: TD_PARAMS_ENTITY,
  params: TD_PARAMS,
  beside: ['pending_tu_decay_rate'],
})
