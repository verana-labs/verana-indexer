import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { mergeModuleUnits } from '../_unit'
import { ECOSYSTEM_BAR } from './bars'
import { EPOCH } from './epoch'
import { epochUnit } from './epochs'
import { ledgerUnit } from './ledger'
import { seedTdParams, TD_PARAMS_ENTITY, tdUpdateParams } from './params'
import { PARTICIPATION_TRUST_DEPOSIT } from './participation'
import { sanctionUnit } from './sanctions'
import { TRUST_DEPOSIT } from './trust_deposit'

const merged = mergeModuleUnits('td', [ledgerUnit, sanctionUnit, epochUnit])

const handlers = {
  'td/update_module_parameters': tdUpdateParams,
  ...merged.handlers,
}

export default defineModule({
  name: 'td',
  entities: [TD_PARAMS_ENTITY, PARTICIPATION_TRUST_DEPOSIT, TRUST_DEPOSIT, ECOSYSTEM_BAR, EPOCH],
  handlers,
  msgHooks: merged.msgHooks,
  skips: pendingSkips('td', handlers),
  seed: async (appState, ctx) => [...seedTdParams(appState), ...(await merged.seed(appState, ctx))],
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [],
  onRestart: merged.onRestart,
})
