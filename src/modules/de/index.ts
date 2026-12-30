import { defineModule } from '../../core/types'
import { DE_FOREIGN_EVENTS } from '../_pending/foreign'
import { delegateUnit } from './da'
import { DE_ENTITIES } from './entities'
import { feeUnit } from './fee'
import { txEventHandler } from './fee_payment'
import { IGNORED_EVENTS } from './ignored'
import { DE_PARAMS_ENTITY, deUpdateParams, seedDeParams } from './params'
import { seedSlots, slotExpiry, slotHandlers } from './slots'
import { sponsorUnit } from './sponsor'
import { mergeUnits } from './unit'

const merged = mergeUnits([delegateUnit, feeUnit, sponsorUnit])

const handlers = {
  'de/update_module_parameters': deUpdateParams,
  ...slotHandlers,
  'sdk/tx': txEventHandler(merged.onFee),
  ...merged.handlers,
}

export default defineModule({
  name: 'de',
  entities: [DE_PARAMS_ENTITY, ...DE_ENTITIES],
  handlers,
  msgHooks: merged.msgHooks,
  skips: [...DE_FOREIGN_EVENTS.filter((key) => !(key in handlers)), ...IGNORED_EVENTS],
  seed: async (appState, ctx) => [...seedDeParams(appState), ...((await merged.seed?.(appState, ctx)) ?? [])],
  seedEffects: async (appState, ctx) => {
    await seedSlots(appState, ctx)
    await merged.seedEffects?.(appState, ctx)
  },
  seedAfter: ['co', 'vs'],
  ticks: [slotExpiry],
})
