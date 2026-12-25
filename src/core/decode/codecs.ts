import * as auth from 'cosmjs-types/cosmos/auth/v1beta1/tx'
import * as authzAuthz from 'cosmjs-types/cosmos/authz/v1beta1/authz'
import * as authz from 'cosmjs-types/cosmos/authz/v1beta1/tx'
import * as bankAuthz from 'cosmjs-types/cosmos/bank/v1beta1/authz'
import * as bank from 'cosmjs-types/cosmos/bank/v1beta1/tx'
import * as consensus from 'cosmjs-types/cosmos/consensus/v1/tx'
import * as ed25519 from 'cosmjs-types/cosmos/crypto/ed25519/keys'
import * as multisig from 'cosmjs-types/cosmos/crypto/multisig/keys'
import * as secp256k1 from 'cosmjs-types/cosmos/crypto/secp256k1/keys'
import * as distribution from 'cosmjs-types/cosmos/distribution/v1beta1/tx'
import * as feegrant from 'cosmjs-types/cosmos/feegrant/v1beta1/tx'
import * as govV1 from 'cosmjs-types/cosmos/gov/v1/tx'
import * as group from 'cosmjs-types/cosmos/group/v1/tx'
import * as groupTypes from 'cosmjs-types/cosmos/group/v1/types'
import * as mint from 'cosmjs-types/cosmos/mint/v1beta1/tx'
import * as slashing from 'cosmjs-types/cosmos/slashing/v1beta1/tx'
import * as stakingAuthz from 'cosmjs-types/cosmos/staking/v1beta1/authz'
import * as staking from 'cosmjs-types/cosmos/staking/v1beta1/tx'
import * as upgrade from 'cosmjs-types/cosmos/upgrade/v1beta1/tx'
import { DecodeError } from '../fetch/errors'
import type { DecodedMsg } from '../types'
import { installAnyJson } from './any_json'
import { renderLegacyDecs } from './legacy_dec'
import { installProtoJson, renderTimestamps } from './proto_json'
import { MsgPruneAllowances, PRUNE_ALLOWANCES_URL } from './prune_allowances'
import { renderAllowance, SDK_RENDERERS } from './sdk_json'
import { isCodec, isRequestName, type Module, type MsgCodec, veranaCodecs } from './verana_modules'

export interface AnyMsg {
  typeUrl: string
  value: Uint8Array
}

export interface Codecs {
  has(typeUrl: string): boolean
  typeUrls(): string[]
  // unknown type URLs give { typeUrl, value: null, inner: null }
  decode(any: AnyMsg, height?: number): DecodedMsg
}

const MAX_DEPTH = 16

function fromCosmjs(mod: Module, into: Map<string, MsgCodec>): void {
  for (const [name, value] of Object.entries(mod)) {
    const typeUrl = (value as { typeUrl?: unknown } | null)?.typeUrl
    if (isRequestName(name) && isCodec(value) && typeof typeUrl === 'string') into.set(typeUrl, value)
  }
}

// Types that only appear inside an Any: keys, group decision policies, authorizations
const ANY_ONLY: Module[] = [ed25519, secp256k1, multisig, groupTypes, authzAuthz, bankAuthz, stakingAuthz]
const ALLOWANCES = [
  '/cosmos.feegrant.v1beta1.BasicAllowance',
  '/cosmos.feegrant.v1beta1.PeriodicAllowance',
  '/cosmos.feegrant.v1beta1.AllowedMsgAllowance',
]

function fromAnyOnly(mod: Module, into: Map<string, MsgCodec>): void {
  const pkg = (mod as { protobufPackage?: string }).protobufPackage
  for (const [name, value] of Object.entries(mod)) {
    if (/^[A-Z]/.test(name) && isCodec(value)) into.set(`/${pkg}.${name}`, value)
  }
}

export function createCodecs(): Codecs {
  const map = new Map<string, MsgCodec>()
  installProtoJson()
  for (const [url, codec] of veranaCodecs()) map.set(url, codec)
  for (const m of [
    auth,
    authz,
    bank,
    consensus,
    distribution,
    feegrant,
    govV1,
    group,
    mint,
    slashing,
    staking,
    upgrade,
  ]) {
    fromCosmjs(m as Module, map)
  }
  // MsgUnjail is registered by hand when the library lacks it
  if (!map.has('/cosmos.slashing.v1beta1.MsgUnjail')) map.set('/cosmos.slashing.v1beta1.MsgUnjail', slashing.MsgUnjail)

  // MsgPruneAllowances is not in cosmjs-types of this version
  if (!map.has(PRUNE_ALLOWANCES_URL)) map.set(PRUNE_ALLOWANCES_URL, MsgPruneAllowances)

  const extra = new Map<string, MsgCodec>()
  for (const m of ANY_ONLY) fromAnyOnly(m, extra)

  const jsonOf = (typeUrl: string, codec: MsgCodec, message: unknown): unknown => {
    const render = SDK_RENDERERS[typeUrl]
    return renderLegacyDecs(
      typeUrl,
      render ? render(message as never) : renderTimestamps(codec.toJSON(message as never))
    )
  }

  installAnyJson((name, bytes) => {
    const typeUrl = `/${name}`
    if (ALLOWANCES.includes(typeUrl)) {
      const { '@type': _type, ...fields } = renderAllowance({ typeUrl, value: bytes })
      return fields
    }
    const codec = map.get(typeUrl)
    if (codec) return jsonOf(typeUrl, codec, codec.decode(bytes))
    const keyed = extra.get(typeUrl)
    if (!keyed) return undefined
    try {
      return jsonOf(typeUrl, keyed, keyed.decode(bytes))
    } catch {
      return undefined
    }
  })

  const decode = (any: AnyMsg, height: number, depth: number): DecodedMsg => {
    const codec = map.get(any.typeUrl)
    if (!codec || depth > MAX_DEPTH) return { typeUrl: any.typeUrl, value: null, inner: null }
    let message: { msgs?: AnyMsg[]; messages?: AnyMsg[] }
    let value: unknown
    try {
      message = codec.decode(any.value) as typeof message
      value = jsonOf(any.typeUrl, codec, message)
    } catch (e) {
      throw new DecodeError(`cannot decode ${any.typeUrl}: ${(e as Error).message}`, height, e)
    }
    const nested =
      any.typeUrl === '/cosmos.authz.v1beta1.MsgExec'
        ? message.msgs
        : any.typeUrl === '/cosmos.group.v1.MsgSubmitProposal'
          ? message.messages
          : undefined
    return {
      typeUrl: any.typeUrl,
      value,
      inner: nested ? nested.map((m) => decode(m, height, depth + 1)) : null,
    }
  }

  return {
    has: (typeUrl) => map.has(typeUrl),
    typeUrls: () => [...map.keys()].sort(),
    decode: (any, height = 0) => decode(any, height, 0),
  }
}
