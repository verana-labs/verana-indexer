import type { ChainEvent, Trx } from '../../core/types'

export const MINT_TABLE = 'td_mint'

// A `mint_trust_units` event as TD-QRY-12 keeps it: values are the event's, amounts are bare integers or 18-digit
// decimals, `vid` is read from the service entry at `height`
export interface MintInput {
  height: number
  timeNs: bigint
  txHash: string | null
  msgIndex: number | null
  // short name of the message of the batch
  msg: string | null
  corporationId: number
  vsId: number
  schemaId: number
  role: string
  ecosystemId: number
  amount: string
  mintedTu: string
  mintedFiat: string
  tuPegValue: string
  accreditationId?: number | null
  exchangeId?: string | null
}

// Inserts the row with the next id (one above the highest) and returns it; call in processing order
export async function insertMint(trx: Trx, row: MintInput): Promise<number> {
  const { rows } = await trx.raw(
    `INSERT INTO ${MINT_TABLE}
       (id, height, time_ns, tx_hash, msg_index, msg, corporation_id, vs_id, schema_id, role, ecosystem_id, amount,
        minted_tu, minted_fiat, tu_peg_value, accreditation_id, exchange_id)
     SELECT COALESCE(max(id), 0) + 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM ${MINT_TABLE}
     RETURNING id`,
    [
      String(row.height),
      row.timeNs.toString(),
      row.txHash,
      row.msgIndex,
      row.msg,
      String(row.corporationId),
      String(row.vsId),
      String(row.schemaId),
      row.role,
      String(row.ecosystemId),
      row.amount,
      row.mintedTu,
      row.mintedFiat,
      row.tuPegValue,
      row.accreditationId === undefined || row.accreditationId === null ? null : String(row.accreditationId),
      row.exchangeId ?? null,
    ]
  )
  return Number(rows[0].id)
}

// What a mint takes from the closing event of its batch: the closing event follows the mints, so it is read at the end
// of the batch, never at read time. A validation names the validated entry; an exchange names its `exchange_id`.
export interface MintLinks {
  accreditationId: number | null
  exchangeId: string | null
}

export function mintLinksOfBatch(events: ChainEvent[]): MintLinks {
  const links: MintLinks = { accreditationId: null, exchangeId: null }
  for (const e of events) {
    if (e.module === 'ac' && e.type === 'validate_onboarding' && e.attrs.accreditation_id !== undefined) {
      links.accreditationId = Number(e.attrs.accreditation_id)
    } else if (
      e.module === 'ac' &&
      (e.type === 'credential_issuance' || e.type === 'credential_presentation') &&
      e.attrs.exchange_id !== undefined
    ) {
      links.exchangeId = e.attrs.exchange_id
    }
  }
  return links
}

export const isMintEvent = (e: ChainEvent): boolean => e.module === 'td' && e.type === 'mint_trust_units'

// Writes the links on the mints of one message batch, those inserted at `height` for the message. Only the columns the
// links give are set; a row that has a value keeps it.
export async function resolveMintLinks(
  trx: Trx,
  at: { height: number; txHash: string | null; msgIndex: number | null },
  links: MintLinks,
  // `last`: only the newest mints of the message, as inner messages of one execution share its index
  options: { exchange?: boolean; last?: number } = {}
): Promise<number> {
  const patch: Record<string, unknown> = {}
  if (links.accreditationId !== null) patch.accreditation_id = String(links.accreditationId)
  if (options.exchange && links.exchangeId !== null) patch.exchange_id = links.exchangeId
  if (Object.keys(patch).length === 0) return 0
  const query = trx(MINT_TABLE).where('height', String(at.height))
  if (at.txHash === null) query.whereNull('tx_hash')
  else query.where('tx_hash', at.txHash)
  if (at.msgIndex === null) query.whereNull('msg_index')
  else query.where('msg_index', at.msgIndex)
  if (options.last !== undefined) {
    query.whereIn('id', trx.select('id').from(query.clone().as('m')).orderBy('id', 'desc').limit(options.last))
  }
  return query.update(patch)
}
