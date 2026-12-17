import { corporationOf } from '../../core/store/policy_map'
import type { Handler } from '../../core/types'
import { feePayerGrantee, sponsorBefore, sponsorPaid } from './fee_payer'
import { insertFeePayment } from './fee_payment'
import { tryCanonicalAccount } from './values'

const idOf = (v: string | null): number | null => (v === null ? null : Number(v))

// One fee payment row per transaction that names a fee granter, a failed one included
export const onFee: Handler = async (ctx) => {
  const { batch, block, event } = ctx
  const tx = block.txs.find((t) => t.index === batch.txIndex)
  if (!tx || tx.feeGranter === '') return
  const granter = tryCanonicalAccount(tx.feeGranter) ?? tx.feeGranter.toLowerCase()
  const payer = event.attrs.fee_payer ?? ''
  const feePayer = tryCanonicalAccount(payer) ?? payer.toLowerCase()
  const before = await sponsorBefore(ctx, granter, block.height, block.timeNs)
  await insertFeePayment(ctx.trx, {
    height: block.height,
    txIdx: tx.index,
    timeNs: block.timeNs,
    txHash: tx.hash,
    fee: tx.fee,
    feePayer,
    payerCorporationId: idOf(await corporationOf(ctx.trx, feePayer, block.height)),
    feeGranter: granter,
    granterCorporationId: idOf(await corporationOf(ctx.trx, granter, block.height)),
    sponsorCorporationId: idOf(before.sponsorCorporationId),
    sponsorPaid: sponsorPaid(feePayer, before.sponsorPolicy),
    grantee: feePayerGrantee(tx) ?? feePayer,
    failed: tx.code !== 0,
  })
}
