import { GenericAuthorization } from 'cosmjs-types/cosmos/authz/v1beta1/authz'
import { MsgExec, MsgGrant } from 'cosmjs-types/cosmos/authz/v1beta1/tx'
import { SendAuthorization } from 'cosmjs-types/cosmos/bank/v1beta1/authz'
import { PubKey as Ed25519 } from 'cosmjs-types/cosmos/crypto/ed25519/keys'
import { PubKey as Secp256k1 } from 'cosmjs-types/cosmos/crypto/secp256k1/keys'
import { MsgCreateGroupWithPolicy, MsgSubmitProposal } from 'cosmjs-types/cosmos/group/v1/tx'
import { PercentageDecisionPolicy, ThresholdDecisionPolicy } from 'cosmjs-types/cosmos/group/v1/types'
import { MsgCreateValidator } from 'cosmjs-types/cosmos/staking/v1beta1/tx'
import { Duration } from 'cosmjs-types/google/protobuf/duration'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { toProtoJson } from '../../../../src/core/encode/proto_json'
import { MsgCreateCorporation } from '../../../../src/gen/verana/co/v1/tx'
import { MsgAddValidator } from '../../../../src/gen/verana/poa/v1/tx'
import { MsgUpdateParams as TdUpdateParams } from '../../../../src/gen/verana/td/v1/tx'
import { anyOf } from './builders'

const codecs = createCodecs()
const json = (typeUrl: string, bytes: Uint8Array) => toProtoJson(codecs.decode(anyOf(typeUrl, bytes)).value) as never
const pack = (typeUrl: string, value: Uint8Array) => ({ typeUrl, value })
const key = new Uint8Array([1, 2, 3])

// R113 L958: every Any field of the item message renders as {"@type": url, ...fields}
describe('Any fields as proto JSON', () => {
  it('ed25519 and secp256k1 PubKey in MsgAddValidator', () => {
    for (const [url, enc] of [
      ['/cosmos.crypto.ed25519.PubKey', Ed25519],
      ['/cosmos.crypto.secp256k1.PubKey', Secp256k1],
    ] as const) {
      const bytes = MsgAddValidator.encode(
        MsgAddValidator.fromPartial({
          authority: 'a',
          validatorAddress: 'v',
          pubkey: pack(url, enc.encode(enc.fromPartial({ key })).finish()),
        })
      ).finish()
      expect((json('/verana.poa.v1.MsgAddValidator', bytes) as { pubkey: unknown }).pubkey).toEqual({
        '@type': url,
        key: 'AQID',
      })
    }
  })

  it('MsgCreateValidator.pubkey and its LegacyDec commission', () => {
    const bytes = MsgCreateValidator.encode(
      MsgCreateValidator.fromPartial({
        pubkey: pack('/cosmos.crypto.ed25519.PubKey', Ed25519.encode(Ed25519.fromPartial({ key })).finish()),
        commission: { rate: '100000000000000000', maxRate: '200000000000000000', maxChangeRate: '10000000000000000' },
      })
    ).finish()
    const v = json('/cosmos.staking.v1beta1.MsgCreateValidator', bytes) as {
      pubkey: unknown
      commission: { rate: string }
    }
    expect(v.pubkey).toEqual({ '@type': '/cosmos.crypto.ed25519.PubKey', key: 'AQID' })
    expect(v.commission.rate).toBe('0.100000000000000000')
  })

  it('the decision policies of MsgCreateCorporation, with the percentage and durations as the node renders them', () => {
    const windows = { votingPeriod: { seconds: BigInt(3600) }, minExecutionPeriod: { seconds: BigInt(0) } }
    const cases = [
      [
        '/cosmos.group.v1.PercentageDecisionPolicy',
        PercentageDecisionPolicy.encode(
          PercentageDecisionPolicy.fromPartial({ percentage: '0.6666', windows })
        ).finish(),
        { percentage: '0.6666', windows: { voting_period: '3600s', min_execution_period: '0s' } },
      ],
      [
        '/cosmos.group.v1.ThresholdDecisionPolicy',
        ThresholdDecisionPolicy.encode(ThresholdDecisionPolicy.fromPartial({ threshold: '1', windows })).finish(),
        { threshold: '1', windows: { voting_period: '3600s', min_execution_period: '0s' } },
      ],
    ] as const
    for (const [url, bytes, fields] of cases) {
      const msg = MsgCreateCorporation.encode(
        MsgCreateCorporation.fromPartial({ signer: 's', decisionPolicy: pack(url, bytes) })
      ).finish()
      expect((json('/verana.co.v1.MsgCreateCorporation', msg) as { decision_policy: unknown }).decision_policy).toEqual(
        {
          '@type': url,
          ...fields,
        }
      )
    }
  })

  it('x/group MsgCreateGroupWithPolicy keeps the percentage "1"', () => {
    const policy = PercentageDecisionPolicy.encode(PercentageDecisionPolicy.fromPartial({ percentage: '1' })).finish()
    const bytes = MsgCreateGroupWithPolicy.encode(
      MsgCreateGroupWithPolicy.fromPartial({
        admin: 'a',
        decisionPolicy: pack('/cosmos.group.v1.PercentageDecisionPolicy', policy),
      })
    ).finish()
    const v = json('/cosmos.group.v1.MsgCreateGroupWithPolicy', bytes) as { decision_policy: { percentage: string } }
    expect(v.decision_policy.percentage).toBe('1')
  })

  it('authz grants: generic and send authorizations', () => {
    const grant = (authorization: { typeUrl: string; value: Uint8Array }) =>
      json(
        '/cosmos.authz.v1beta1.MsgGrant',
        MsgGrant.encode(MsgGrant.fromPartial({ granter: 'g', grantee: 'e', grant: { authorization } })).finish()
      ) as { grant: { authorization: unknown } }
    expect(
      grant(
        pack(
          '/cosmos.authz.v1beta1.GenericAuthorization',
          GenericAuthorization.encode(GenericAuthorization.fromPartial({ msg: '/x.Msg' })).finish()
        )
      ).grant.authorization
    ).toEqual({ '@type': '/cosmos.authz.v1beta1.GenericAuthorization', msg: '/x.Msg' })
    expect(
      grant(
        pack(
          '/cosmos.bank.v1beta1.SendAuthorization',
          SendAuthorization.encode(
            SendAuthorization.fromPartial({ spendLimit: [{ denom: 'uvna', amount: '5' }] })
          ).finish()
        )
      ).grant.authorization
    ).toMatchObject({
      '@type': '/cosmos.bank.v1beta1.SendAuthorization',
      spend_limit: [{ denom: 'uvna', amount: '5' }],
    })
  })

  it('an unknown type URL keeps {"@type", "value": base64}', () => {
    const bytes = MsgAddValidator.encode(
      MsgAddValidator.fromPartial({ authority: 'a', pubkey: pack('/x.Unknown', key) })
    ).finish()
    expect((json('/verana.poa.v1.MsgAddValidator', bytes) as { pubkey: unknown }).pubkey).toEqual({
      '@type': '/x.Unknown',
      value: 'AQID',
    })
  })

  it('a well-known type keeps its own JSON form', () => {
    const bytes = MsgAddValidator.encode(
      MsgAddValidator.fromPartial({
        authority: 'a',
        pubkey: pack(
          '/google.protobuf.Duration',
          Duration.encode(Duration.fromPartial({ seconds: BigInt(90) })).finish()
        ),
      })
    ).finish()
    expect((json('/verana.poa.v1.MsgAddValidator', bytes) as { pubkey: unknown }).pubkey).toEqual({
      '@type': '/google.protobuf.Duration',
      value: '90s',
    })
  })

  it('an Any inside an Any: a message inside MsgExec renders with its own decimals and keys', () => {
    const update = TdUpdateParams.encode(
      TdUpdateParams.fromPartial({ signer: 'a', params: { trustDepositRate: '50000000000000000' } })
    ).finish()
    const bytes = MsgExec.encode(
      MsgExec.fromPartial({ grantee: 'e', msgs: [pack('/verana.td.v1.MsgUpdateParams', update)] })
    ).finish()
    const decoded = codecs.decode(anyOf('/cosmos.authz.v1beta1.MsgExec', bytes))
    const msgs = (toProtoJson(decoded.value) as { msgs: { params: { trust_deposit_rate: string } }[] }).msgs
    expect(msgs[0]).toMatchObject({ '@type': '/verana.td.v1.MsgUpdateParams', signer: 'a' })
    expect(msgs[0].params.trust_deposit_rate).toBe('0.050000000000000000')
    expect(decoded.inner?.[0].typeUrl).toBe('/verana.td.v1.MsgUpdateParams')
  })

  it('the item message of a proposal-wrapped message equals the one of the direct message', () => {
    const inner = MsgAddValidator.encode(
      MsgAddValidator.fromPartial({
        authority: 'a',
        validatorAddress: 'v',
        pubkey: pack('/cosmos.crypto.ed25519.PubKey', Ed25519.encode(Ed25519.fromPartial({ key })).finish()),
      })
    ).finish()
    const direct = codecs.decode(anyOf('/verana.poa.v1.MsgAddValidator', inner)).value
    const submit = MsgSubmitProposal.encode(
      MsgSubmitProposal.fromPartial({
        groupPolicyAddress: 'p',
        proposers: ['x'],
        messages: [pack('/verana.poa.v1.MsgAddValidator', inner)],
      })
    ).finish()
    const wrapped = codecs.decode(anyOf('/cosmos.group.v1.MsgSubmitProposal', submit))
    const { '@type': type, ...fromValue } = (toProtoJson(wrapped.value) as { messages: Record<string, unknown>[] })
      .messages[0]
    expect(type).toBe('/verana.poa.v1.MsgAddValidator')
    expect(fromValue).toEqual(toProtoJson(direct))
    expect(toProtoJson(wrapped.inner?.[0].value)).toEqual(toProtoJson(direct))
  })
})
