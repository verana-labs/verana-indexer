import { MsgUnjail } from 'cosmjs-types/cosmos/slashing/v1beta1/tx'
import { MsgDelegate } from 'cosmjs-types/cosmos/staking/v1beta1/tx'
import { createCodecs } from '../../../../src/core/decode/codecs'
import { veranaCodecs } from '../../../../src/core/decode/verana_modules'
import { DecodeError } from '../../../../src/core/fetch/errors'
import { anyOf, authzExec, bankSend, storeDigest, submitProposal } from './builders'

const codecs = createCodecs()

describe('codec registry', () => {
  it('has every Verana request message of the generated codecs', () => {
    const urls = [...veranaCodecs().keys()]
    expect(urls).toHaveLength(55)
    expect(urls.filter((u) => !codecs.has(u))).toEqual([])
    for (const u of ['/verana.de.v1.MsgGrantDelegateAuthorization', '/verana.di.v1.MsgStoreDigest']) {
      expect(codecs.has(u)).toBe(true)
    }
  })

  it('has bank, staking, slashing, authz, feegrant and group messages', () => {
    for (const u of [
      '/cosmos.bank.v1beta1.MsgSend',
      '/cosmos.staking.v1beta1.MsgCreateValidator',
      '/cosmos.slashing.v1beta1.MsgUnjail',
      '/cosmos.authz.v1beta1.MsgExec',
      '/cosmos.authz.v1beta1.MsgGrant',
      '/cosmos.authz.v1beta1.MsgRevoke',
      '/cosmos.feegrant.v1beta1.MsgGrantAllowance',
      '/cosmos.feegrant.v1beta1.MsgRevokeAllowance',
      '/cosmos.group.v1.MsgSubmitProposal',
      '/cosmos.group.v1.MsgVote',
      '/cosmos.group.v1.MsgExec',
      '/cosmos.group.v1.MsgCreateGroupWithPolicy',
    ]) {
      expect(codecs.has(u)).toBe(true)
    }
  })

  it('decodes MsgPruneAllowances, which cosmjs-types lacks, to its pruner', () => {
    const value = new Uint8Array([10, 5, 118, 49, 97, 98, 99])
    expect(codecs.decode({ typeUrl: '/cosmos.feegrant.v1beta1.MsgPruneAllowances', value }, 1)).toEqual({
      typeUrl: '/cosmos.feegrant.v1beta1.MsgPruneAllowances',
      value: { pruner: 'v1abc' },
      inner: null,
    })
  })

  it('lists no response types', () => {
    expect(codecs.typeUrls().filter((u) => u.endsWith('Response'))).toEqual([])
  })
})

describe('decode', () => {
  it('decodes a message to proto3 JSON with int64 as strings and enums as names', () => {
    const m = codecs.decode(bankSend('7'))
    expect(m.typeUrl).toBe('/cosmos.bank.v1beta1.MsgSend')
    expect(m.value).toEqual({ fromAddress: 'a', toAddress: 'b', amount: [{ denom: 'uvna', amount: '7' }] })
    expect(m.inner).toBeNull()
  })

  it('decodes a Verana message', () => {
    const m = codecs.decode(storeDigest())
    expect(m.value).toMatchObject({ digest: 'AQID' })
  })

  it('decodes MsgUnjail', () => {
    const m = codecs.decode(anyOf(MsgUnjail.typeUrl, MsgUnjail.encode({ validatorAddr: 'valoper1x' }).finish()))
    expect(m.value).toEqual({ validatorAddr: 'valoper1x' })
  })

  it('decodes a staking message', () => {
    const m = codecs.decode(
      anyOf(
        MsgDelegate.typeUrl,
        MsgDelegate.encode({
          delegatorAddress: 'd',
          validatorAddress: 'v',
          amount: { denom: 'uvna', amount: '1' },
        }).finish()
      )
    )
    expect(m.value).toMatchObject({ delegatorAddress: 'd' })
  })

  it('gives null value and inner for an unknown type URL and never throws', () => {
    expect(codecs.decode(anyOf('/ibc.core.client.v1.MsgCreateClient', new Uint8Array([1, 2, 3])))).toEqual({
      typeUrl: '/ibc.core.client.v1.MsgCreateClient',
      value: null,
      inner: null,
    })
    expect(codecs.decode(anyOf('/nope.Msg', new Uint8Array()))).toEqual({
      typeUrl: '/nope.Msg',
      value: null,
      inner: null,
    })
  })

  it('unwraps authz MsgExec msgs into inner', () => {
    const m = codecs.decode(authzExec([bankSend('1'), storeDigest()]))
    expect(m.inner?.map((i) => i.typeUrl)).toEqual(['/cosmos.bank.v1beta1.MsgSend', '/verana.di.v1.MsgStoreDigest'])
    expect(m.inner?.[0].value).toMatchObject({ amount: [{ amount: '1' }] })
  })

  it('unwraps group MsgSubmitProposal messages into inner', () => {
    const m = codecs.decode(submitProposal([storeDigest()]))
    expect(m.inner).toHaveLength(1)
    expect(m.inner?.[0].value).toMatchObject({ digest: 'AQID' })
  })

  it('unwraps nested executions and keeps unknown inner messages', () => {
    const m = codecs.decode(submitProposal([authzExec([bankSend(), anyOf('/ibc.x.Msg', new Uint8Array())])]))
    expect(m.inner?.[0].inner?.map((i) => i.value === null)).toEqual([false, true])
  })

  it('gives an empty inner list for an execution without messages', () => {
    expect(codecs.decode(authzExec([])).inner).toEqual([])
  })

  it('throws a DecodeError for a known type with broken bytes', () => {
    expect(() => codecs.decode(anyOf('/cosmos.bank.v1beta1.MsgSend', new Uint8Array([0x0a, 0xff])), 7)).toThrow(
      DecodeError
    )
  })
})
