import { ACCREDITATION_END_REASONS } from './roles'

export const SHADOW_TABLE = 'accreditation_shadow'

// What the head of the index serves for every entry, live or deleted; a read at a past block never uses it
export const SHADOW_STATES = ['PENDING', 'EXPIRED', 'BARRED', 'FUTURE', 'ACTIVE', ...ACCREDITATION_END_REASONS] as const
export type ShadowState = (typeof SHADOW_STATES)[number]
