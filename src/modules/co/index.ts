import { defineModule } from '../../core/types'
import { m2Todo } from '../_m2_todo'
import { pendingSkips } from '../_pending/skips'
import { createCorporation } from './create'
import { CORPORATION } from './entities'
import { seedCorporations } from './seed'
import { corporationTuTick } from './tu'
import { updateCorporation } from './update'

const handlers = {
  'co/create_corporation': createCorporation,
  'co/update_corporation': updateCorporation,
}

export default defineModule({
  name: 'co',
  entities: [CORPORATION],
  handlers,
  skips: [...pendingSkips('co', handlers), ...m2Todo('co')],
  seed: seedCorporations,
  seedAfter: [],
  ticks: [corporationTuTick],
})
