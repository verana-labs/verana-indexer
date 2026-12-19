import { registerRoutingResolver, unregisterRoutingResolver } from '../../api/indexer/routing'
import check from '../../api/verifiable-service/check'
import { getById, getByVid } from '../../api/verifiable-service/get'
import history from '../../api/verifiable-service/history'
import identifierHistory from '../../api/verifiable-service/identifier_history'
import list from '../../api/verifiable-service/list'
import { vsRoutingResolver } from '../../api/verifiable-service/routing'
import { paramsRoute } from '../_params/params_route'
import { VS_PARAMS, VS_PARAMS_ENTITY } from './params'

// Loading the routes makes the entries and identifier rows known to event selection
unregisterRoutingResolver('vs')
registerRoutingResolver('vs', vsRoutingResolver)

export default [
  paramsRoute({
    path: '/v5/verifiable-service/params',
    response: 'VsParams',
    entity: VS_PARAMS_ENTITY,
    params: VS_PARAMS,
  }),
  getById,
  getByVid,
  list,
  history,
  identifierHistory,
  check,
]
