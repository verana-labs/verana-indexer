import { Buffer } from 'node:buffer'
import { MsgExec as AuthzExec } from 'cosmjs-types/cosmos/authz/v1beta1/tx'
import { MsgSend } from 'cosmjs-types/cosmos/bank/v1beta1/tx'
import { MsgSubmitProposal } from 'cosmjs-types/cosmos/group/v1/tx'
import { AuthInfo, TxBody, TxRaw } from 'cosmjs-types/cosmos/tx/v1beta1/tx'
import type { AnyMsg } from '../../../../src/core/decode/codecs'
import { MsgStoreDigest } from '../../../../src/gen/verana/di/v1/tx'

export const anyOf = (typeUrl: string, value: Uint8Array): AnyMsg => ({ typeUrl, value })

export const bankSend = (amount = '5'): AnyMsg =>
  anyOf(
    MsgSend.typeUrl,
    MsgSend.encode(
      MsgSend.fromPartial({ fromAddress: 'a', toAddress: 'b', amount: [{ denom: 'uvna', amount }] })
    ).finish()
  )

export const storeDigest = (): AnyMsg =>
  anyOf(
    '/verana.di.v1.MsgStoreDigest',
    MsgStoreDigest.encode(MsgStoreDigest.fromPartial({ digest: new Uint8Array([1, 2, 3]) })).finish()
  )

export const authzExec = (msgs: AnyMsg[]): AnyMsg =>
  anyOf(AuthzExec.typeUrl, AuthzExec.encode(AuthzExec.fromPartial({ grantee: 'g', msgs })).finish())

export const submitProposal = (messages: AnyMsg[]): AnyMsg =>
  anyOf(
    MsgSubmitProposal.typeUrl,
    MsgSubmitProposal.encode(MsgSubmitProposal.fromPartial({ groupPolicyAddress: 'p', messages })).finish()
  )

export function makeTx(
  messages: AnyMsg[],
  fee: { amount?: { denom: string; amount: string }[]; payer?: string; granter?: string } = {}
): string {
  const body = TxBody.encode(TxBody.fromPartial({ messages })).finish()
  const auth = AuthInfo.encode(
    AuthInfo.fromPartial({
      fee: { amount: fee.amount ?? [], gasLimit: BigInt(100), payer: fee.payer ?? '', granter: fee.granter ?? '' },
    })
  ).finish()
  return Buffer.from(
    TxRaw.encode(TxRaw.fromPartial({ bodyBytes: body, authInfoBytes: auth, signatures: [] })).finish()
  ).toString('base64')
}

export const attr = (key: string, value: string) => ({ key, value, index: true })

export function rawBlock(
  height: number,
  opts: {
    chainId?: string
    time?: string
    txs?: string[]
    txResults?: unknown[] | null
    finalize?: unknown[] | null
  } = {}
) {
  const txs = opts.txs ?? []
  return {
    height,
    block: {
      block_id: { hash: `HASH${height}` },
      block: {
        header: {
          chain_id: opts.chainId ?? 'test-1',
          height: String(height),
          time: opts.time ?? '2026-01-01T00:00:00.123456789Z',
        },
        data: { txs },
      },
    },
    block_results: {
      height: String(height),
      txs_results: opts.txResults === undefined ? txs.map(() => ({ code: 0, events: [] })) : opts.txResults,
      finalize_block_events: opts.finalize === undefined ? null : opts.finalize,
    },
  }
}
