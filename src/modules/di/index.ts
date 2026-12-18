import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { mergeModuleUnits } from '../_unit'
import { digestUnit } from './digest'
import { DIGEST } from './entities'
import { diExpiry } from './expiry'

const merged = mergeModuleUnits('di', [digestUnit])

export default defineModule({
  name: 'di',
  entities: [DIGEST],
  handlers: merged.handlers,
  msgHooks: merged.msgHooks,
  skips: pendingSkips('di', merged.handlers),
  seed: merged.seed,
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [diExpiry],
  onRestart: merged.onRestart,
})
