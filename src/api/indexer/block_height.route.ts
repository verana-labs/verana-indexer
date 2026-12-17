import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { defineRoute } from '../framework'

export default defineRoute({
  path: '/v5/indexer/block-height',
  response: 'BlockHeight',
  atBlockHeight: false,
  echoBlockHeight: false,
  handler: (ctx) => {
    const { processedHeight, processedTimeNs, processedAtNs } = ctx.state
    if (processedTimeNs === null || processedAtNs === null) throw new Error('the last block has no stored times')
    return {
      type: 'block-indexed',
      height: encodeInt64(processedHeight),
      block_time: encodeTimeNs(processedTimeNs, 'sub'),
      timestamp: encodeTimeNs(processedAtNs, 'sub'),
    }
  },
})
