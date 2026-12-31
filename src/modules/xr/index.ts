import { defineModule } from '../../core/types'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from './entities'
import { xrExpiry } from './expiry'
import { seedXr, seedXrRows } from './genesis'
import {
  createExchangeRate,
  grantExchangeRateAuthorization,
  rescaleExchangeRate,
  revokeExchangeRateAuthorization,
  setExchangeRateState,
  updateExchangeRate,
} from './handlers'
import { XR_PARAMS_ENTITY, xrUpdateParams } from './params'

const handlers = {
  'xr/update_module_parameters': xrUpdateParams,
  'xr/create_exchange_rate': createExchangeRate,
  'xr/update_exchange_rate': updateExchangeRate,
  'xr/rescale_exchange_rate': rescaleExchangeRate,
  'xr/set_exchange_rate_state': setExchangeRateState,
  'xr/grant_exchange_rate_authorization': grantExchangeRateAuthorization,
  'xr/revoke_exchange_rate_authorization': revokeExchangeRateAuthorization,
}

export default defineModule({
  name: 'xr',
  entities: [XR_PARAMS_ENTITY, EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION],
  handlers,
  skips: [],
  seed: seedXr,
  seedEffects: seedXrRows,
  seedAfter: [],
  ticks: [xrExpiry],
})
