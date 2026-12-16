import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { GF_PARAMS_ENTITY, gfUpdateParams, seedGfParams } from './params'

const handlers = { 'gf/update_module_parameters': gfUpdateParams }

export default defineModule({
  name: 'gf',
  entities: [GF_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('gf', handlers),
  seed: (appState) => seedGfParams(appState),
  seedAfter: [],
  ticks: [],
})
