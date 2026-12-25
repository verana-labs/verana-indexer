import { closurePart } from './closure_part'
import { mergeDerivedParts } from './part'
import { u1Part } from './u1_state'
import { u2Part } from './u2_counters'

export * from './part'
export * from './u1_state'
export * from './u2_counters'
export * from './u3_actions'
export * from './u4_proxy'

// The parts of the accreditation module in the order they run
export const derivedParts = [closurePart, u1Part, u2Part]

export const derivedAc = mergeDerivedParts(derivedParts)
