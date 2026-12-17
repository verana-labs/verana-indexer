import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { seedTdParams, TD_PARAMS_ENTITY, tdCloseEpochParams, tdUpdateParams } from './params'

const handlers = { 'td/update_module_parameters': tdUpdateParams, 'td/close_epoch': tdCloseEpochParams }

export default defineModule({
  name: 'td',
  entities: [TD_PARAMS_ENTITY],
  handlers,
  skips: pendingSkips('td', handlers),
  seed: (appState) => seedTdParams(appState),
  seedAfter: [],
  ticks: [],
})
