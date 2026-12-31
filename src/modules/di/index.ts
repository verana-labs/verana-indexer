import { defineModule } from '../../core/types'
import { mergeModuleUnits } from '../_unit'
import { digestUnit } from './digest'
import { DIGEST } from './entities'
import { diExpiry } from './expiry'
import { DI_PARAMS_ENTITY, diUpdateParams, seedDiParams } from './params'

const merged = mergeModuleUnits('di', [digestUnit])

export default defineModule({
  name: 'di',
  entities: [DI_PARAMS_ENTITY, DIGEST],
  handlers: { 'di/update_module_parameters': diUpdateParams, ...merged.handlers },
  msgHooks: merged.msgHooks,
  skips: [],
  seed: async (appState, ctx) => [...seedDiParams(appState), ...((await merged.seed?.(appState, ctx)) ?? [])],
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [diExpiry],
  onRestart: merged.onRestart,
})
