import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { AC_PARAMS_ENTITY, acUpdateParams, seedAcParams } from './params'

const handlers = { 'ac/update_accreditation_module_parameters': acUpdateParams }

export default defineModule({
  name: 'ac',
  entities: [AC_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('ac', handlers),
  seed: (appState) => seedAcParams(appState),
  seedAfter: [],
  ticks: [],
})
