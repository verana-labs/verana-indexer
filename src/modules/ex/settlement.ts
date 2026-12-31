import { emptyToNull, encodeDec18, encodeInt64, eventCoins, nativeCoin } from '../../core/encode'
import { corporationOf } from '../../core/store/policy_map'
import type { ChainEvent, Coin, Db } from '../../core/types'
import { dsPoolAccount } from '../ds/pool'
import { isMintEvent } from '../td/mints'

export interface SettlementTransfer {
  sender: string
  recipient: string
  amount: Coin[]
  // the corporation whose policy_address is the recipient
  recipient_corporation_id: string | null
  // `ds` for the distribution pool
  recipient_module: string | null
}

export interface SettlementMint {
  corporation_id: string
  vs_id: string
  schema_id: string
  role: string
  amount: Coin
  minted_tu: string
  minted_fiat: string
  tu_peg_value: string
}

// The Settlement parts of one exchange, in emission order. `sponsor_could_not_pay` is the event of the batch: the
// SponsorFailure row of the same (tx, msg_index) is joined at read time.
export interface SettlementParts {
  // the closing event's exchange id, as emitted; each mint of the batch belongs to it
  exchange_id: string | null
  // the sender of the first transfer of the batch: the payer's policy address, or its sponsor's
  funder: string | null
  funder_corporation_id: string | null
  transfers: SettlementTransfer[]
  mints: SettlementMint[]
  sponsor_could_not_pay: Record<string, string> | null
}

export interface SettlementDeps {
  // corporation whose policy_address is `address` at the block of the exchange
  corporationOf: (address: string) => Promise<string | null>
  // address of the distribution pool
  pool: string
}

export const settlementDeps = (db: Db, height: number): SettlementDeps => ({
  corporationOf: (address) => corporationOf(db, address, height),
  pool: dsPoolAccount(),
})

const isEvent = (module: string, type: string) => (e: ChainEvent) => e.type === type && (e.module ?? module) === module

const isTransfer = (e: ChainEvent): boolean => e.type === 'transfer' && (e.module === null || e.module === 'bank')
const isSponsorFailure = isEvent('de', 'sponsor_could_not_pay')

const need = (e: ChainEvent, name: string): string => {
  const v = e.attrs[name]
  if (v === undefined) throw new Error(`${e.type}: no ${name} attribute`)
  return v
}

// Reads the settlement of one exchange from the events of its batch: the transfers, the mints and the sponsor failure,
// as emitted. A batch with no transfer has no funder.
export async function readSettlement(
  events: ChainEvent[],
  closing: ChainEvent | null,
  deps: SettlementDeps
): Promise<SettlementParts> {
  const cache = new Map<string, string | null>()
  const corporation = async (address: string): Promise<string | null> => {
    const key = address.toLowerCase()
    if (!cache.has(key)) cache.set(key, await deps.corporationOf(key))
    return cache.get(key) ?? null
  }

  const transfers: SettlementTransfer[] = []
  for (const e of events.filter(isTransfer)) {
    const recipient = need(e, 'recipient')
    transfers.push({
      sender: need(e, 'sender'),
      recipient,
      amount: eventCoins(need(e, 'amount')),
      recipient_corporation_id: await corporation(recipient),
      recipient_module: recipient.toLowerCase() === deps.pool.toLowerCase() ? 'ds' : null,
    })
  }

  const mints: SettlementMint[] = events.filter(isMintEvent).map((e) => ({
    corporation_id: encodeInt64(need(e, 'corporation_id')),
    vs_id: encodeInt64(need(e, 'vs_id')),
    schema_id: encodeInt64(need(e, 'schema_id')),
    role: need(e, 'role'),
    amount: nativeCoin(need(e, 'amount')),
    minted_tu: encodeDec18(need(e, 'minted_tu')),
    minted_fiat: encodeDec18(need(e, 'minted_fiat')),
    tu_peg_value: encodeDec18(need(e, 'tu_peg_value')),
  }))

  const failure = events.find(isSponsorFailure)
  const funder = transfers.length > 0 ? transfers[0].sender : null
  return {
    exchange_id: emptyToNull(closing?.attrs.exchange_id),
    funder,
    funder_corporation_id: funder === null ? null : await corporation(funder),
    transfers,
    mints,
    sponsor_could_not_pay: failure ? { ...failure.attrs } : null,
  }
}

// The part of the parts the record stores: everything but the sponsor failure, which is a row of its own
export function storedSettlement(parts: SettlementParts): Record<string, unknown> {
  return {
    funder: parts.funder,
    funder_corporation_id: parts.funder_corporation_id,
    transfers: parts.transfers,
    mints: parts.mints,
  }
}
