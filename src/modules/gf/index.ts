import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
} from './entities'
import { acceptVersion, addDocument, increaseVersion } from './handlers'
import { GF_PARAMS_ENTITY, gfUpdateParams } from './params'
import { seedDeadlines, seedGf } from './seed'

const handlers = {
  'gf/update_module_parameters': gfUpdateParams,
  'gf/add_governance_framework_document': addDocument,
  'gf/increase_active_governance_framework_version': increaseVersion,
  'gf/accept_governance_framework_version': acceptVersion,
}

export default defineModule({
  name: 'gf',
  entities: [
    GF_PARAMS_ENTITY,
    GOVERNANCE_FRAMEWORK_VERSION,
    GOVERNANCE_FRAMEWORK_DOCUMENT,
    ECOSYSTEM_ACCEPTANCE,
    NETWORK_GOVERNANCE,
  ],
  handlers,
  skips: pendingSkips('gf', handlers),
  seed: seedGf,
  seedEffects: seedDeadlines,
  seedAfter: ['co', 'ec'],
  ticks: [],
})
