import { defineModule } from '../../core/types'
import { archiveEcosystem } from './archive'
import { createEcosystem } from './create'
import { ECOSYSTEM } from './entities'
import { EC_PARAMS_ENTITY, ecUpdateParams, seedEcParams } from './params'
import { partyCountTick } from './party_count'
import { seedEcosystems, seedVsRows } from './seed'
import { updateEcosystem } from './update'

const handlers = {
  'ec/update_module_parameters': ecUpdateParams,
  'ec/create_ecosystem': createEcosystem,
  'ec/update_ecosystem': updateEcosystem,
  'ec/archive_ecosystem': archiveEcosystem,
}

export default defineModule({
  name: 'ec',
  entities: [EC_PARAMS_ENTITY, ECOSYSTEM],
  handlers,
  skips: [],
  seed: async (appState, ctx) => [...seedEcParams(appState), ...(await seedEcosystems(appState, ctx))],
  seedEffects: seedVsRows,
  seedAfter: ['vs'],
  ticks: [partyCountTick],
})
