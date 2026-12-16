import get from '../../api/credential-schema/get'
import history from '../../api/credential-schema/history'
import js from '../../api/credential-schema/js'
import list from '../../api/credential-schema/list'
import { paramsRoute } from '../_params/params_route'
import { CS_PARAMS, CS_PARAMS_ENTITY } from './params'

export default [
  paramsRoute({
    path: '/v5/credential-schema/params',
    response: 'CsParams',
    entity: CS_PARAMS_ENTITY,
    params: CS_PARAMS,
  }),
  get,
  list,
  js,
  history,
]
