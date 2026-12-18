import { defineModule } from '../../core/types'
import { m2Todo } from '../_m2_todo'
import { pendingSkips } from '../_pending/skips'
import { VERIFIABLE_SERVICE } from './entities'
import { seedVs, seedVsRows } from './genesis'
import { registerVerifiableService, rotateVerifiableIdentifier, updateVerifiableService } from './handlers'
import { VS_PARAMS_ENTITY, vsUpdateParams } from './params'

const handlers = {
  'vs/update_module_parameters': vsUpdateParams,
  'vs/register_verifiable_service': registerVerifiableService,
  'vs/update_verifiable_service': updateVerifiableService,
  'vs/rotate_verifiable_identifier': rotateVerifiableIdentifier,
}

export default defineModule({
  name: 'vs',
  entities: [VS_PARAMS_ENTITY, VERIFIABLE_SERVICE],
  handlers,
  skips: [...pendingSkips('vs', handlers), ...m2Todo('vs')],
  seed: seedVs,
  seedEffects: seedVsRows,
  seedAfter: [],
  ticks: [],
})
