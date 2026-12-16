import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'

export default defineModule({
  name: 'poa',
  entities: [],
  handlers: {},
  skips: pendingSkips('poa'),
  seedAfter: [],
  ticks: [],
})
