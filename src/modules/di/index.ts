import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'

export default defineModule({
  name: 'di',
  entities: [],
  handlers: {},
  skips: pendingSkips('di'),
  seedAfter: [],
  ticks: [],
})
