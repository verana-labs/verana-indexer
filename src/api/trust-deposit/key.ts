import { compositeKey } from '../../core/types'
import { ACCREDITATION_ROLES } from '../../modules/ac/roles'
import { enumParser, type Params, param, parseUint64 } from '../framework'

// The parameters that name a participation
export const KEY_PARAMS = [
  param('vs_id', parseUint64, { required: true }),
  param('schema_id', parseUint64, { required: true }),
  param('role', enumParser(ACCREDITATION_ROLES), { required: true }),
]

export const keyOf = (p: Params): string => compositeKey(p.vs_id, p.schema_id, p.role)
