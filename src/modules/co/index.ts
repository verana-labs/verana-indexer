import { defineModule } from '../../core/types'
import { createCorporation } from './create'
import { CORPORATION } from './entities'
import { CO_PARAMS_ENTITY, coUpdateParams, seedCoParams } from './params'
import { seedCorporations } from './seed'
import { corporationTuTick } from './tu'
import { updateCorporation } from './update'

const handlers = {
  'co/update_module_parameters': coUpdateParams,
  'co/create_corporation': createCorporation,
  'co/update_corporation': updateCorporation,
}

export default defineModule({
  name: 'co',
  entities: [CO_PARAMS_ENTITY, CORPORATION],
  handlers,
  skips: [],
  seed: async (appState, ctx) => [...seedCoParams(appState), ...(await seedCorporations(appState, ctx))],
  seedAfter: [],
  ticks: [corporationTuTick],
})
