import { paramsEntity, seedParams, updateParamsHandler } from '../_params/module_params'
import type { ParamDef } from '../_params/param_values'

export const CS_PARAMS: ParamDef[] = [
  { name: 'credential_schema_creation_fee', type: 'uint64' },
  { name: 'credential_schema_schema_max_size', type: 'uint64', column: 'schema_max_size' },
  {
    name: 'credential_schema_issuer_grantor_accreditation_validity_period_max_days',
    type: 'uint32',
    column: 'issuer_grantor_accreditation_validity_period_max_days',
  },
  {
    name: 'credential_schema_verifier_grantor_accreditation_validity_period_max_days',
    type: 'uint32',
    column: 'verifier_grantor_accreditation_validity_period_max_days',
  },
  {
    name: 'credential_schema_issuer_accreditation_validity_period_max_days',
    type: 'uint32',
    column: 'issuer_accreditation_validity_period_max_days',
  },
  {
    name: 'credential_schema_verifier_accreditation_validity_period_max_days',
    type: 'uint32',
    column: 'verifier_accreditation_validity_period_max_days',
  },
  {
    name: 'credential_schema_holder_accreditation_validity_period_max_days',
    type: 'uint32',
    column: 'holder_accreditation_validity_period_max_days',
  },
  {
    name: 'credential_schema_presentation_validity_period_max_days',
    type: 'uint32',
    column: 'presentation_validity_period_max_days',
  },
]

export const CS_PARAMS_ENTITY = paramsEntity('cs', CS_PARAMS)

export const seedCsParams = (appState: unknown) => seedParams(appState, 'cs', CS_PARAMS)

export const csUpdateParams = updateParamsHandler(CS_PARAMS_ENTITY, 'cs', CS_PARAMS)
