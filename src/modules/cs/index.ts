import { defineModule } from '../../core/types'
import { m3aTodo } from '../_m3a_todo'
import { pendingSkips } from '../_pending/skips'
import { CREDENTIAL_SCHEMA } from './entities'
import { seedCs, seedCsRows } from './genesis'
import { archiveCredentialSchema, createCredentialSchema, updateCredentialSchema } from './handlers'
import { CS_PARAMS_ENTITY, csUpdateParams } from './params'

const handlers = {
  'cs/update_module_parameters': csUpdateParams,
  'cs/create_credential_schema': createCredentialSchema,
  'cs/update_credential_schema': updateCredentialSchema,
  'cs/archive_credential_schema': archiveCredentialSchema,
}

export default defineModule({
  name: 'cs',
  entities: [CS_PARAMS_ENTITY, CREDENTIAL_SCHEMA],
  handlers,
  skips: [...pendingSkips('cs', handlers), ...m3aTodo('cs')],
  seed: seedCs,
  seedEffects: seedCsRows,
  seedAfter: [],
  ticks: [],
})
