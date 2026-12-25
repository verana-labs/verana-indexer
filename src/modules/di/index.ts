import { defineModule } from '../../core/types'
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
  skips: [],
  seed: merged.seed,
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [diExpiry],
  onRestart: merged.onRestart,
})
