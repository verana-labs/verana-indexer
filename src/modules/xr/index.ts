import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { seedXrParams, XR_PARAMS_ENTITY, xrUpdateParams } from './params'

const handlers = { 'xr/update_module_parameters': xrUpdateParams }

export default defineModule({
  name: 'xr',
  entities: [XR_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('xr', handlers),
  seed: (appState) => seedXrParams(appState),
  seedAfter: [],
  ticks: [],
})
