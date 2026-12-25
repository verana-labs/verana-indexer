import { defineModule } from '../../core/types'
import { registerStatsBlockEnd } from './block_end'
import { seedStatsMetrics } from './seed'

registerStatsBlockEnd()

// The statistics rows, written once per block after every handler; the genesis and restart seeds of the count metrics.
// The other modules call the metric helpers of this module from their handlers.
export default defineModule({
  name: 'stats',
  entities: [],
  handlers: {},
  skips: [],
  seed: () => [],
  seedEffects: seedStatsMetrics,
  seedAfter: [],
  ticks: [],
})
