import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'

export default defineModule({
  name: 'de',
  entities: [],
  handlers: {},
  skips: pendingSkips('de'),
  seedAfter: [],
  ticks: [],
})
