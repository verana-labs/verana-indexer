import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'

export default defineModule({
  name: 'co',
  entities: [],
  handlers: {},
  skips: pendingSkips('co'),
  seedAfter: [],
  ticks: [],
})
