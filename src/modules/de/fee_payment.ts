import { encodeCoins, encodeInt64, encodeTimeNs } from '../../core/encode'
import type { ChainEvent, Coin, Handler, Json, Trx } from '../../core/types'

export const FEE_PAYMENT_TABLE = 'fee_payment'

// The SDK `tx` event comes in three shapes in the ante handler: the fee deduction, and the two the signature check emits
export type TxEventKind = 'FEE' | 'ACC_SEQ' | 'SIGNATURE'

// Null for a shape of the `tx` event nobody knows
export function txEventKind(ev: Pick<ChainEvent, 'attrs'>): TxEventKind | null {
  const a = ev.attrs
  if (a.fee !== undefined) return 'FEE'
  if (a.acc_seq !== undefined) return 'ACC_SEQ'
  if (a.signature !== undefined) return 'SIGNATURE'
  return null
}

// A fee payment as the table keeps it. Accounts are lower-case, ids numbers or null.
export interface FeePaymentInput {
  height: number
  txIdx: number
  timeNs: bigint
  txHash: string
  fee: Coin[]
  feePayer: string
  payerCorporationId: number | null
  feeGranter: string
  granterCorporationId: number | null
  sponsorCorporationId: number | null
  sponsorPaid: boolean
  grantee: string
  failed: boolean
}

// Inserts the row with the next id (one above the highest) and returns it; call in processing order
export async function insertFeePayment(trx: Trx, row: FeePaymentInput): Promise<number> {
  const { rows } = await trx.raw(
    `INSERT INTO ${FEE_PAYMENT_TABLE}
       (id, height, tx_idx, time_ns, tx_hash, fee, fee_payer, payer_corporation_id, fee_granter, granter_corporation_id,
        sponsor_corporation_id, sponsor_paid, grantee, failed)
     SELECT COALESCE(max(id), 0) + 1, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?, ?, ?, ? FROM ${FEE_PAYMENT_TABLE}
     RETURNING id`,
    [
      String(row.height),
      row.txIdx,
      row.timeNs.toString(),
      row.txHash,
      JSON.stringify(encodeCoins(row.fee)),
      row.feePayer,
      row.payerCorporationId === null ? null : String(row.payerCorporationId),
      row.feeGranter,
      row.granterCorporationId === null ? null : String(row.granterCorporationId),
      row.sponsorCorporationId === null ? null : String(row.sponsorCorporationId),
      row.sponsorPaid,
      row.grantee,
      row.failed,
    ]
  )
  return Number(rows[0].id)
}

const idOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : encodeInt64(v as string))

// DE-QRY-7 object of a `fee_payment` row as the database returns it
export function feePaymentJson(r: Record<string, unknown>): Json {
  return {
    id: encodeInt64(r.id as string),
    height: encodeInt64(r.height as string),
    time: encodeTimeNs(BigInt(r.time_ns as string), 'sub'),
    tx_hash: String(r.tx_hash).toUpperCase(),
    fee: encodeCoins((r.fee ?? []) as Coin[]).map((c) => ({ denom: c.denom, amount: c.amount })),
    fee_payer: String(r.fee_payer),
    payer_corporation_id: idOrNull(r.payer_corporation_id),
    fee_granter: String(r.fee_granter),
    granter_corporation_id: idOrNull(r.granter_corporation_id),
    sponsor_corporation_id: idOrNull(r.sponsor_corporation_id),
    sponsor_paid: r.sponsor_paid === true,
    grantee: String(r.grantee),
    failed: r.failed === true,
  }
}

// sdk/tx: the fee deduction goes to `onFee`; the signature variants and anything else change nothing
export const txEventHandler =
  (onFee: Handler | undefined): Handler =>
  (ctx) =>
    txEventKind(ctx.event) === 'FEE' && onFee ? onFee(ctx) : undefined
