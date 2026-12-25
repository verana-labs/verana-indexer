import { Buffer } from 'node:buffer'
import { fromBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import {
  accountOfValoper,
  canonicalAccount,
  consensusAddressOf,
  ed25519Key,
  valoperOf,
} from '../../../../src/modules/poa/keys'

const ACCOUNT = 'verana1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs9v9a3a'
const VALOPER = 'veranavaloper1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs87fc8s'
const KEY = 'FeTKdu2sqChfFCBXJQwmfc2blF0ajFzdUIUNwqnlZaI='

describe('validator addresses (N1 N2)', () => {
  test('the consensus address is the first 20 bytes of the SHA-256 of the ed25519 key, veranavalcons', () => {
    const address = consensusAddressOf(new Uint8Array(Buffer.from(KEY, 'base64')))
    const { prefix, data } = fromBech32(address)
    expect(prefix).toBe('veranavalcons')
    expect(Buffer.from(data).toString('hex')).toBe('9d871d2a7d4c65ce9a97059448e13906adcd4862')
  })

  test('the operator address has the account bytes under the valoper prefix, both ways', () => {
    expect(valoperOf(ACCOUNT)).toBe(VALOPER)
    expect(accountOfValoper(VALOPER)).toBe(ACCOUNT)
  })

  test('an address in any case or form gives the lower-case account; a non-address gives null', () => {
    expect(canonicalAccount(ACCOUNT.toUpperCase())).toBe(ACCOUNT)
    expect(canonicalAccount(VALOPER)).toBe(ACCOUNT)
    expect(canonicalAccount('not an address')).toBeNull()
  })

  test('an ed25519 key in proto JSON is read, another type or a wrong length is not', () => {
    expect(ed25519Key({ '@type': '/cosmos.crypto.ed25519.PubKey', key: KEY })?.length).toBe(32)
    expect(ed25519Key({ '@type': '/cosmos.crypto.secp256k1.PubKey', key: KEY })).toBeNull()
    expect(ed25519Key({ '@type': '/cosmos.crypto.ed25519.PubKey', key: 'AAAA' })).toBeNull()
    expect(ed25519Key(null)).toBeNull()
  })

  test('the decoded message of the codecs has the key shape the handlers read', async () => {
    const { createCodecs } = await import('../../../../src/core/decode/codecs')
    const { MsgAddValidator } = await import('../../../../src/gen/verana/poa/v1/tx')
    const { PubKey } = await import('cosmjs-types/cosmos/crypto/ed25519/keys')
    const codecs = createCodecs()
    const bytes = MsgAddValidator.encode(
      MsgAddValidator.fromPartial({
        validatorAddress: ACCOUNT,
        pubkey: {
          typeUrl: '/cosmos.crypto.ed25519.PubKey',
          value: PubKey.encode({ key: Buffer.from(KEY, 'base64') }).finish(),
        },
      })
    ).finish()
    const decoded = codecs.decode({ typeUrl: '/verana.poa.v1.MsgAddValidator', value: bytes })
    const pubkey = (decoded.value as { pubkey: unknown }).pubkey
    expect(Buffer.from(ed25519Key(pubkey) as Uint8Array).toString('base64')).toBe(KEY)
  })
})
