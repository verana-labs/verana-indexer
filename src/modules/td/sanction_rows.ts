import type { Trx } from '../../core/types'

export const SANCTION_TABLE = 'td_sanction'

export const SANCTION_KINDS = [
  'ECOSYSTEM_SLASH',
  'PARTICIPATION_EXCLUSION',
  'NETWORK_SLASH',
  'CORPORATION_EXCLUSION',
  'REPAYMENT',
] as const
export type SanctionKind = (typeof SANCTION_KINDS)[number]

// The kind of a td or ac event: `<module>/<type>`, and for repay_slash both forms
export const SANCTION_KIND_OF_EVENT: Record<string, SanctionKind> = {
  'ac/slash_participation_trust_deposit': 'ECOSYSTEM_SLASH',
  'ac/set_participation_exclusion': 'PARTICIPATION_EXCLUSION',
  'td/slash_trust_deposit': 'NETWORK_SLASH',
  'td/set_corporation_exclusion': 'CORPORATION_EXCLUSION',
  'td/repay_slash': 'REPAYMENT',
}

// One sanction row: the fields of the event and of the batch that carried it. Fields that do not apply to the kind are
// null. `ptdEntryId` is the participation deposit row the event changed (hidden); it feeds the per-row sums.
export interface SanctionInput {
  kind: SanctionKind
  origin: string
  height: number
  timeNs: bigint
  txHash: string | null
  msgIndex: number | null
  proposalId: string | null
  msg: string | null
  msgTypeUrl: string | null
  msgType: string | null
  signer: string | null
  actingCorporationId: number | null
  corporationId: number
  vsId?: number | null
  schemaId?: number | null
  role?: string | null
  ecosystemId?: number | null
  ptdEntryId?: number | null
  percent?: string | null
  exclude?: boolean | null
  excluded?: boolean | null
  tuAmount?: string | null
  slashedFiat?: string | null
  debtTu?: string | null
  debtFiat?: string | null
  repayAmount?: string | null
  fundingAccount?: string | null
  barChange?: string | null
}

const id = (v: number | null | undefined): string | null => (v === undefined || v === null ? null : String(v))

// Inserts the row with the next id (one above the highest) and returns it; call in processing order
export async function insertSanction(trx: Trx, row: SanctionInput): Promise<number> {
  const { rows } = await trx.raw(
    `INSERT INTO ${SANCTION_TABLE}
       (id, kind, origin, height, time_ns, tx_hash, msg_index, proposal_id, msg, msg_type_url, msg_type, signer,
        acting_corporation_id, corporation_id, vs_id, schema_id, role, ecosystem_id, ptd_entry_id, percent, exclude,
        excluded, tu_amount, slashed_fiat, debt_tu, debt_fiat, repay_amount, funding_account, bar_change)
     SELECT COALESCE(max(id), 0) + 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
     FROM ${SANCTION_TABLE} RETURNING id`,
    [
      row.kind,
      row.origin,
      String(row.height),
      row.timeNs.toString(),
      row.txHash,
      row.msgIndex,
      row.proposalId,
      row.msg,
      row.msgTypeUrl,
      row.msgType,
      row.signer,
      id(row.actingCorporationId),
      String(row.corporationId),
      id(row.vsId),
      id(row.schemaId),
      row.role ?? null,
      id(row.ecosystemId),
      id(row.ptdEntryId),
      row.percent ?? null,
      row.exclude ?? null,
      row.excluded ?? null,
      row.tuAmount ?? null,
      row.slashedFiat ?? null,
      row.debtTu ?? null,
      row.debtFiat ?? null,
      row.repayAmount ?? null,
      row.fundingAccount ?? null,
      row.barChange ?? null,
    ]
  )
  return Number(rows[0].id)
}
