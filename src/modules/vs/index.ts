import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { seedVsParams, VS_PARAMS_ENTITY, vsUpdateParams } from './params'

const handlers = { 'vs/update_module_parameters': vsUpdateParams }

export default defineModule({
  name: 'vs',
  entities: [VS_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('vs', handlers),
  seed: (appState) => seedVsParams(appState),
  seedAfter: [],
  ticks: [],
})
