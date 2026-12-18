import { defineModule } from '../../core/types'
import { pendingSkips } from '../_pending/skips'
import { type ModuleUnit, mergeModuleUnits } from '../_unit'
import { accreditationUnit } from './accreditation'
import { derivedAc } from './derived'
import { ACCREDITATION } from './entities'
import { acExpiry } from './expiry'
import { IGNORED_EVENTS } from './ignored'
import { AC_PARAMS_ENTITY, acUpdateParams, seedAcParams } from './params'
import { participationAcUnit } from './participation'

const derivedUnit: ModuleUnit = {
  handlers: {},
  seedEffects: derivedAc.seedEffects,
  onRestart: derivedAc.onRestart,
}

const merged = mergeModuleUnits('ac', [accreditationUnit, participationAcUnit, derivedUnit])

const handlers = { 'ac/update_accreditation_module_parameters': acUpdateParams, ...merged.handlers }

export default defineModule({
  name: 'ac',
  entities: [AC_PARAMS_ENTITY, ACCREDITATION],
  handlers,
  msgHooks: merged.msgHooks,
  skips: [...pendingSkips('ac', handlers), ...IGNORED_EVENTS],
  seed: async (appState, ctx) => [...seedAcParams(appState), ...(await merged.seed(appState, ctx))],
  seedEffects: merged.seedEffects,
  seedAfter: ['vs'],
  ticks: [acExpiry, ...derivedAc.ticks],
  onRestart: merged.onRestart,
})
