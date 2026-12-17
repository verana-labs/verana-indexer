import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { mergeModuleUnits } from '../_unit'
import { ledgerUnit } from './ledger'
import { seedTdParams, TD_PARAMS_ENTITY, tdCloseEpochParams, tdUpdateParams } from './params'
import { PARTICIPATION_TRUST_DEPOSIT } from './participation'

const merged = mergeModuleUnits('td', [ledgerUnit])

const handlers = {
  'td/update_module_parameters': tdUpdateParams,
  'td/close_epoch': tdCloseEpochParams,
  ...merged.handlers,
}

export default defineModule({
  name: 'td',
  entities: [TD_PARAMS_ENTITY, PARTICIPATION_TRUST_DEPOSIT],
  handlers,
  msgHooks: merged.msgHooks,
  skips: pendingSkips('td', handlers),
  seed: async (appState, ctx) => [...seedTdParams(appState), ...(await merged.seed(appState, ctx))],
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [],
  onRestart: merged.onRestart,
})
