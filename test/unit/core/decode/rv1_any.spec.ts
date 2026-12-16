import { PubKey } from 'cosmjs-types/cosmos/crypto/ed25519/keys'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { toProtoJson } from '../../../../src/core/encode/proto_json'
import { MsgAddValidator } from '../../../../src/gen/verana/poa/v1/tx'

// RV1-M2: `message` is the decoded message in proto JSON (L958): an Any renders as {"@type", ...fields}, as the node
// renders the `msg` attribute of the proposal path
describe('RV1 Any fields in the item message', () => {
  it('MsgAddValidator.pubkey renders with @type and the unpacked key', () => {
    const pk = PubKey.encode(PubKey.fromPartial({ key: new Uint8Array([1, 2, 3]) })).finish()
    const value = MsgAddValidator.encode(
      MsgAddValidator.fromPartial({
        authority: 'a',
        validatorAddress: 'v',
        pubkey: { typeUrl: '/cosmos.crypto.ed25519.PubKey', value: pk },
      })
    ).finish()
    const decoded = createCodecs().decode({ typeUrl: '/verana.poa.v1.MsgAddValidator', value })
    const json = toProtoJson(decoded.value) as { pubkey: Record<string, unknown> }
    expect(json.pubkey).toEqual({ '@type': '/cosmos.crypto.ed25519.PubKey', key: 'AQID' })
  })
})
