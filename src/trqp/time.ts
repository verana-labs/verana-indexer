import { TrqpBadRequest } from './errors'
import type { TrqpBlocks, TrqpPoint } from './types'

const HEIGHT = /^[1-9][0-9]*$/
const MAX_INT64 = BigInt('9223372036854775807')

// The evaluated block: the last block at or before context.time (the first indexed block when none is, the last
// processed one when the time is later), else the At-Block-Height value, else the last processed block.
// `header` holds the header values, undefined when absent.
export async function selectPoint(
  blocks: TrqpBlocks,
  time: bigint | null,
  header: string[] | undefined
): Promise<TrqpPoint> {
  if (time !== null && header !== undefined) throw new TrqpBadRequest('context.time and At-Block-Height are exclusive')
  let height = blocks.processedHeight
  if (time !== null) {
    if (time < blocks.genesisTimeNs) throw new TrqpBadRequest('context.time is before the genesis time')
    height = (await blocks.atOrBefore(time)) ?? blocks.firstHeight
  } else if (header !== undefined) {
    if (header.length !== 1 || !HEIGHT.test(header[0]) || BigInt(header[0]) > MAX_INT64)
      throw new TrqpBadRequest('At-Block-Height must be a positive integer')
    const wanted = BigInt(header[0])
    if (wanted < BigInt(blocks.firstHeight))
      throw new TrqpBadRequest(`At-Block-Height is below the initial height ${blocks.firstHeight}`)
    if (wanted > BigInt(blocks.processedHeight))
      throw new TrqpBadRequest(`At-Block-Height is above the last processed block ${blocks.processedHeight}`)
    height = Number(wanted)
  }
  return { height, timeNs: await blocks.timeOf(height) }
}
