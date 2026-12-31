import { MsgGrant } from 'cosmjs-types/cosmos/authz/v1beta1/tx'
import { AllowedMsgAllowance, BasicAllowance, PeriodicAllowance } from 'cosmjs-types/cosmos/feegrant/v1beta1/feegrant'
import { MsgGrantAllowance } from 'cosmjs-types/cosmos/feegrant/v1beta1/tx'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { MsgGrantDelegateAuthorization } from '../../../../src/gen/verana/de/v1/tx'
import { MsgStoreDigest } from '../../../../src/gen/verana/di/v1/tx'
import { MsgCreateExchangeRate, MsgUpdateExchangeRate } from '../../../../src/gen/verana/xr/v1/tx'
import { anyOf, authzExec } from './builders'

const codecs = createCodecs()
const SECONDS = '1767225600'
const T0 = '2026-01-01T00:00:00'

const grantAt = (nanos: number) =>
  anyOf(
    '/verana.de.v1.MsgGrantDelegateAuthorization',
    MsgGrantDelegateAuthorization.encode(
      MsgGrantDelegateAuthorization.fromPartial({
        corporation: 'c',
        signer: 's',
        grantee: 'g',
        expiration: { seconds: SECONDS, nanos },
      })
    ).finish()
  )

const expirationOf = (nanos: number) => (codecs.decode(grantAt(nanos)).value as { expiration: unknown }).expiration

describe('Verana message values keep the sub-second part of times (L41-51)', () => {
  it('9 digits for nanos 123456789', () => {
    expect(expirationOf(123_456_789)).toBe(`${T0}.123456789Z`)
  })

  it('3 digits for nanos 120000000 (trailing zero group dropped, not 2 digits)', () => {
    expect(expirationOf(120_000_000)).toBe(`${T0}.120Z`)
  })

  it('6 digits for nanos 123456000 and no fraction for whole seconds', () => {
    expect(expirationOf(123_456_000)).toBe(`${T0}.123456Z`)
    expect(expirationOf(0)).toBe(`${T0}Z`)
  })

  it('renders a time inside an authz MsgExec inner message', () => {
    const m = codecs.decode(authzExec([grantAt(7_000_001)]))
    expect((m.inner?.[0].value as { expiration: string }).expiration).toBe(`${T0}.007000001Z`)
  })

  it('leaves an unset time out', () => {
    const none = anyOf(
      '/verana.de.v1.MsgGrantDelegateAuthorization',
      MsgGrantDelegateAuthorization.encode(MsgGrantDelegateAuthorization.fromPartial({ corporation: 'c' })).finish()
    )
    expect(codecs.decode(none).value).not.toHaveProperty('expiration')
  })

  it('renders enums as names', () => {
    const m = codecs.decode(
      anyOf(
        '/verana.de.v1.MsgGrantDelegateAuthorization',
        MsgGrantDelegateAuthorization.encode(MsgGrantDelegateAuthorization.fromPartial({ msgTypes: [24] })).finish()
      )
    )
    expect(m.value).toMatchObject({ msgTypes: ['MSG_TYPE_STORE_DIGEST'] })
  })
})

describe('Verana int64 values stay exact strings', () => {
  it('keeps ids above 2^53 and the uint64 maximum', () => {
    const digest = anyOf(
      '/verana.di.v1.MsgStoreDigest',
      MsgStoreDigest.encode(MsgStoreDigest.fromPartial({ vsId: '9007199254740993' })).finish()
    )
    expect(codecs.decode(digest).value).toMatchObject({ vsId: '9007199254740993' })
    const update = anyOf(
      '/verana.xr.v1.MsgUpdateExchangeRate',
      MsgUpdateExchangeRate.encode(MsgUpdateExchangeRate.fromPartial({ id: '18446744073709551615' })).finish()
    )
    expect(codecs.decode(update).value).toMatchObject({ id: '18446744073709551615' })
  })
})

describe('Verana durations render as proto3 JSON', () => {
  const rate = (seconds: string, nanos: number) =>
    codecs.decode(
      anyOf(
        '/verana.xr.v1.MsgCreateExchangeRate',
        MsgCreateExchangeRate.encode(
          MsgCreateExchangeRate.fromPartial({ validityDuration: { seconds, nanos } })
        ).finish()
      )
    ).value as { validityDuration: string }

  it('whole seconds and 3-digit fractions', () => {
    expect(rate('3600', 0).validityDuration).toBe('3600s')
    expect(rate('3600', 500_000_000).validityDuration).toBe('3600.500s')
  })

  it('keeps seconds above 2^53 exact', () => {
    expect(rate('9007199254740993', 0).validityDuration).toBe('9007199254740993s')
  })
})

describe('SDK message values keep the sub-second part of times', () => {
  const nanos = 987_654_321

  it('authz MsgGrant expiration', () => {
    const msg = MsgGrant.fromPartial({
      granter: 'a',
      grantee: 'b',
      grant: { expiration: { seconds: BigInt(SECONDS), nanos } },
    })
    const m = codecs.decode(anyOf(MsgGrant.typeUrl, MsgGrant.encode(msg).finish()))
    expect(m.value).toMatchObject({ granter: 'a', grant: { expiration: `${T0}.987654321Z` } })
  })

  const allowance = (typeUrl: string, value: Uint8Array) =>
    codecs.decode(
      anyOf(
        MsgGrantAllowance.typeUrl,
        MsgGrantAllowance.encode(
          MsgGrantAllowance.fromPartial({ granter: 'g', grantee: 'h', allowance: { typeUrl, value } })
        ).finish()
      )
    ).value as { allowance: Record<string, unknown> }

  const basic = BasicAllowance.fromPartial({
    spendLimit: [{ denom: 'uvna', amount: '50' }],
    expiration: { seconds: BigInt(SECONDS), nanos },
  })
  const BASIC_URL = '/cosmos.feegrant.v1beta1.BasicAllowance'

  it('feegrant BasicAllowance expiration', () => {
    expect(allowance(BASIC_URL, BasicAllowance.encode(basic).finish()).allowance).toEqual({
      '@type': BASIC_URL,
      spendLimit: [{ denom: 'uvna', amount: '50' }],
      expiration: `${T0}.987654321Z`,
    })
  })

  it('feegrant PeriodicAllowance period and period_reset', () => {
    const periodic = PeriodicAllowance.fromPartial({
      basic,
      period: { seconds: BigInt(86400), nanos: 0 },
      periodSpendLimit: [{ denom: 'uvna', amount: '5' }],
      periodCanSpend: [{ denom: 'uvna', amount: '4' }],
      periodReset: { seconds: BigInt(SECONDS), nanos: 120_000_000 },
    })
    expect(
      allowance('/cosmos.feegrant.v1beta1.PeriodicAllowance', PeriodicAllowance.encode(periodic).finish()).allowance
    ).toEqual({
      '@type': '/cosmos.feegrant.v1beta1.PeriodicAllowance',
      basic: { spendLimit: [{ denom: 'uvna', amount: '50' }], expiration: `${T0}.987654321Z` },
      period: '86400s',
      periodSpendLimit: [{ denom: 'uvna', amount: '5' }],
      periodCanSpend: [{ denom: 'uvna', amount: '4' }],
      periodReset: `${T0}.120Z`,
    })
  })

  it('feegrant AllowedMsgAllowance unpacks the wrapped allowance', () => {
    const wrapped = AllowedMsgAllowance.fromPartial({
      allowance: { typeUrl: BASIC_URL, value: BasicAllowance.encode(basic).finish() },
      allowedMessages: ['/verana.di.v1.MsgStoreDigest'],
    })
    expect(
      allowance('/cosmos.feegrant.v1beta1.AllowedMsgAllowance', AllowedMsgAllowance.encode(wrapped).finish()).allowance
    ).toEqual({
      '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance',
      allowance: { '@type': BASIC_URL, spendLimit: [{ denom: 'uvna', amount: '50' }], expiration: `${T0}.987654321Z` },
      allowedMessages: ['/verana.di.v1.MsgStoreDigest'],
    })
  })

  it('feegrant allowance of an unknown type keeps its bytes as base64', () => {
    expect(allowance('/x.Unknown', new Uint8Array([1, 2, 3])).allowance).toEqual({
      '@type': '/x.Unknown',
      value: 'AQID',
    })
  })
})
