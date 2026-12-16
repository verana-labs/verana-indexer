import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { CS_PARAMS_ENTITY, csUpdateParams, seedCsParams } from './params'

const handlers = { 'cs/update_module_parameters': csUpdateParams }

export default defineModule({
  name: 'cs',
  entities: [CS_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('cs', handlers),
  seed: (appState) => seedCsParams(appState),
  seedAfter: [],
  ticks: [],
})
