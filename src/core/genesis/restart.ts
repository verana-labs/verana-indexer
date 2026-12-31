import type { Segment } from '../types'
import type { ParsedGenesis } from './loader'

export class ContinuityError extends Error {
  constructor(readonly failed: string[]) {
    super(`genesis does not continue the indexed chain: start a separate index (${failed.join('; ')})`)
    this.name = 'ContinuityError'
  }
}

export interface ContinuityInput {
  lastHeight: number
  lastTimeNs: bigint | null
  initialHeight: number
  genesisTimeNs: bigint
  vprId: string
  storedVprId: string | null
}

// Restart step 1: the checks that fail; empty when the genesis continues the indexed chain
export function continuityFailures(input: ContinuityInput): string[] {
  const failed: string[] = []
  if (input.initialHeight <= input.lastHeight)
    failed.push(`initial_height ${input.initialHeight} is not above the last processed block ${input.lastHeight}`)
  else if (input.lastHeight < input.initialHeight - 1)
    failed.push(
      `the earlier chain is not finished: the last processed block ${input.lastHeight} is below ${input.initialHeight - 1}`
    )
  if (input.lastTimeNs !== null && input.genesisTimeNs < input.lastTimeNs)
    failed.push('genesis_time is before the time of the last processed block')
  if (input.storedVprId !== null && input.vprId !== input.storedVprId)
    failed.push(
      input.vprId === ''
        ? `the genesis carries no vpr_id, the indexed one is ${input.storedVprId}`
        : `vpr_id ${input.vprId} is not the indexed ${input.storedVprId}`
    )
  return failed
}

// The same genesis: chain id, initial height and genesis time
export const sameGenesis = (segment: Segment, genesis: ParsedGenesis): boolean =>
  segment.chainId === genesis.chainId &&
  segment.initialHeight === genesis.initialHeight &&
  segment.genesisTimeNs === genesis.genesisTimeNs
