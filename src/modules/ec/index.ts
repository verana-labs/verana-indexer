import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'

export default defineModule({
  name: 'ec',
  entities: [],
  handlers: {},
  skips: pendingSkips('ec'),
  seedAfter: [],
  ticks: [],
})
