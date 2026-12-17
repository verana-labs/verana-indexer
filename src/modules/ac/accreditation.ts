import type { ModuleUnit } from '../_unit'
import { createRoot, selfCreate, startOnboarding } from './create'
import { expireAccreditation, expireAccreditationSkipped, revokeAccreditation, setEffectiveUntil } from './ends'
import { renewOnboarding, validateOnboarding, withdrawOnboarding } from './onboarding'
import { triggerResolver } from './resolver'
import { seedAccreditations } from './seed'

// Accreditations and onboarding: the ac events that create, change, end and sweep an entry, the root lists of the
// schemas, `trigger_resolver`, and the genesis seeding of `ac.accreditations[]`.
export const accreditationUnit: ModuleUnit = {
  handlers: {
    'ac/start_onboarding': startOnboarding,
    'ac/renew_onboarding': renewOnboarding,
    'ac/validate_onboarding': validateOnboarding,
    'ac/withdraw_onboarding_request': withdrawOnboarding,
    'ac/create_root_accreditation': createRoot,
    'ac/self_create_accreditation': selfCreate,
    'ac/set_accreditation_effective_until': setEffectiveUntil,
    'ac/revoke_accreditation': revokeAccreditation,
    'ac/expire_accreditation': expireAccreditation,
    'ac/expire_accreditation_skipped': expireAccreditationSkipped,
    'ac/trigger_resolver': triggerResolver,
  },
  seed: seedAccreditations,
}
