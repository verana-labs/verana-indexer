import { defineModule, type SeedCtx, type SeedRecord } from '../../core/types'
import { nullWhereNew } from '../co/seed'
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

// an export carries no creation fee
async function seed(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const records = await seedCs(appState, ctx)
  await nullWhereNew(records, CREDENTIAL_SCHEMA, 'creation_fee', ctx)
  return records
}

export default defineModule({
  name: 'cs',
  entities: [CS_PARAMS_ENTITY, CREDENTIAL_SCHEMA],
  handlers,
  skips: [],
  seed,
  seedEffects: seedCsRows,
  seedAfter: [],
  ticks: [],
})
