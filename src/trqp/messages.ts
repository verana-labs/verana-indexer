import { trqpSchemas } from './schemas'

// The texts of an answer outside the profile, read from the descriptor
export type MessageKey =
  | 'unsupported_action'
  | 'unsupported_resource'
  | 'resource_other_network'
  | 'resource_not_found'
  | 'authority_not_ecosystem'
  | 'entity_not_service'
  | 'authority_not_service'
  | 'out_of_scope_recognition'

export const messageOf = (key: MessageKey): string => trqpSchemas().profile.errors[`${key}_message`]
