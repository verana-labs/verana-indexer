import { BinaryReader } from 'cosmjs-types/binary'
import type { MsgCodec } from './verana_modules'

export const PRUNE_ALLOWANCES_URL = '/cosmos.feegrant.v1beta1.MsgPruneAllowances'

interface MsgPruneAllowances {
  pruner: string
}

// x/feegrant MsgPruneAllowances (`string pruner = 1`), which the cosmjs-types of this version lacks
export const MsgPruneAllowances: MsgCodec = {
  decode(input: Uint8Array): MsgPruneAllowances {
    const reader = new BinaryReader(input)
    const message: MsgPruneAllowances = { pruner: '' }
    while (reader.pos < reader.len) {
      const tag = reader.uint32()
      if (tag >>> 3 === 1) message.pruner = reader.string()
      else reader.skipType(tag & 7)
    }
    return message
  },
  toJSON(message: MsgPruneAllowances): unknown {
    return { pruner: message.pruner }
  },
}
