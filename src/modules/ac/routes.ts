import getAccreditation from '../../api/accreditation/get'
import accreditationHistory from '../../api/accreditation/history'
import { paramsRoute } from '../_params/params_route'
import { AC_PARAMS, AC_PARAMS_ENTITY } from './params'

export default [
  paramsRoute({
    path: '/v5/accreditation/params',
    response: 'AcParams',
    entity: AC_PARAMS_ENTITY,
    params: AC_PARAMS,
  }),
  getAccreditation,
  accreditationHistory,
]
