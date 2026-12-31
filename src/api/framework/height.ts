import type { Segment } from '../../core/types'
import { badRequest } from './errors'
import type { ApiState } from './state'

// The view a request reads: the response block and the ceiling it was checked against
export interface View {
  // the response block
  height: number
  // last processed block
  processedHeight: number
  chainAppliedHeight: number
  // the response block is the last processed one and no block is half applied: current versions are the view
  current: boolean
  // segment that holds the response block
  segment: Segment
}

const HEIGHT = /^[1-9][0-9]*$/
const MAX_INT64 = BigInt('9223372036854775807')

// One header, a positive integer up to 2^63-1
export function parseHeightHeader(values: string[]): bigint {
  if (values.length !== 1) throw badRequest('At-Block-Height must be given once')
  const raw = values[0]
  if (!HEIGHT.test(raw) || BigInt(raw) > MAX_INT64) throw badRequest('At-Block-Height must be a positive integer')
  return BigInt(raw)
}

const holds = (segment: Segment, height: number): boolean =>
  height >= segment.initialHeight && (segment.lastHeight === null || height <= segment.lastHeight)

// The caller has passed the 503 checks: there is a segment and the initial height is processed.
// `header` is the At-Block-Height values, undefined when the header is absent or ignored.
export function resolveView(state: ApiState, header: string[] | undefined): View {
  const processed = state.processedHeight
  let height = processed
  if (header !== undefined) {
    const wanted = parseHeightHeader(header)
    const first = state.segments[0].initialHeight
    if (wanted < BigInt(first)) {
      throw badRequest(`At-Block-Height ${wanted} is below the initial height ${first} of the earliest indexed segment`)
    }
    if (wanted > BigInt(processed)) {
      throw badRequest(`At-Block-Height ${wanted} is above the last processed block ${processed}`)
    }
    height = Number(wanted)
  }
  const segment = state.segments.find((s) => holds(s, height))
  if (!segment) throw badRequest(`At-Block-Height ${height} is not in an indexed segment`)
  return {
    height,
    processedHeight: processed,
    chainAppliedHeight: state.chainAppliedHeight,
    current: height === processed && state.chainAppliedHeight === processed,
    segment,
  }
}
