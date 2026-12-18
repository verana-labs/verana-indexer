import { defineModule } from '../../core/types'
import { mergeModuleUnits } from '../_unit'
import { EXCHANGE_RECORD } from './entities'
import { exchangeUnit } from './exchange'

const merged = mergeModuleUnits('ex', [exchangeUnit])

// The two events carry the module name of ac: the ex module handles them
export default defineModule({
  name: 'ex',
  entities: [EXCHANGE_RECORD],
  handlers: merged.handlers,
  msgHooks: merged.msgHooks,
  skips: [],
  seed: merged.seed,
  seedEffects: merged.seedEffects,
  seedAfter: [],
  ticks: [],
  onRestart: merged.onRestart,
})
