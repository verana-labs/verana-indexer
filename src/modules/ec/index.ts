import { defineModule } from '../../core/types'
import { m3aTodo } from '../_m3a_todo'
import { pendingSkips } from '../_pending/skips'
import { archiveEcosystem } from './archive'
import { createEcosystem } from './create'
import { ECOSYSTEM } from './entities'
import { partyCountTick } from './party_count'
import { seedEcosystems, seedVsRows } from './seed'
import { updateEcosystem } from './update'

const handlers = {
  'ec/create_ecosystem': createEcosystem,
  'ec/update_ecosystem': updateEcosystem,
  'ec/archive_ecosystem': archiveEcosystem,
}

export default defineModule({
  name: 'ec',
  entities: [ECOSYSTEM],
  handlers,
  skips: [...pendingSkips('ec', handlers), ...m3aTodo('ec')],
  seed: seedEcosystems,
  seedEffects: seedVsRows,
  seedAfter: ['vs'],
  ticks: [partyCountTick],
})
