import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { mergeModuleUnits } from '../_unit'
import { IGNORED_EVENTS } from './ignored'
import { DS_PARAMS_ENTITY, dsUpdateParams, seedDsParams } from './params'
import { payoutUnit } from './payouts'

const merged = mergeModuleUnits('ds', [payoutUnit])

const handlers = { 'ds/update_module_parameters': dsUpdateParams, ...merged.handlers }

// The EPOCH def of the payout part (`EPOCH_PAYOUT`) is not listed: the type EPOCH is the td Epoch's, and a type may be
// defined once. Its table is created by the migration and the payout unit passes the def to the item writer.
export default defineModule({
  name: 'ds',
  entities: [DS_PARAMS_ENTITY],
  handlers,
  msgHooks: merged.msgHooks,
  skips: [...pendingSkips('ds', handlers), ...IGNORED_EVENTS],
  seed: async (appState, ctx) => [...seedDsParams(appState), ...(await merged.seed(appState, ctx))],
  seedEffects: merged.seedEffects,
  seedAfter: [],
  ticks: [],
  onRestart: merged.onRestart,
})
