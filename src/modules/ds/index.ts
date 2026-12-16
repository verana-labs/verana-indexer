import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { DS_PARAMS_ENTITY, dsUpdateParams, seedDsParams } from './params'

const handlers = { 'ds/update_module_parameters': dsUpdateParams }

export default defineModule({
  name: 'ds',
  entities: [DS_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('ds', handlers),
  seed: (appState) => seedDsParams(appState),
  seedAfter: [],
  ticks: [],
})
