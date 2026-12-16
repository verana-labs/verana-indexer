import { defineModule } from '../../core/types'
import { m2Todo } from '../_m2_todo'
import { pendingSkips } from '../_pending/skips'
import { createCorporation } from './create'
import { CORPORATION, GOVERNANCE_FRAMEWORK_DOCUMENT, GOVERNANCE_FRAMEWORK_VERSION } from './entities'
import { seedCorporations } from './seed'
import { updateCorporation } from './update'

const handlers = {
  'co/create_corporation': createCorporation,
  'co/update_corporation': updateCorporation,
}

export default defineModule({
  name: 'co',
  entities: [CORPORATION, GOVERNANCE_FRAMEWORK_VERSION, GOVERNANCE_FRAMEWORK_DOCUMENT],
  handlers,
  skips: [...pendingSkips('co', handlers), ...m2Todo('co')],
  seed: seedCorporations,
  seedAfter: [],
  ticks: [],
})
