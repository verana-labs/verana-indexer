import { defineModule } from '../../core/types'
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
  skips: [],
  seed: seedCorporations,
  seedAfter: [],
  ticks: [corporationTuTick],
})
