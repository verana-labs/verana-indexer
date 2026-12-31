import { signerOf } from '../../core/batch/msg_fields'
import { policyAt } from '../../core/store/policy_map'
import { type DecodedMsg, type DecodedTx, type Store, type Trx, toNs } from '../../core/types'
import { asNumber } from '../_values'
import { CORPORATION } from '../co/entities'
import { SPONSORSHIP } from './entities'
import { compositeOf, sameAccount, tryCanonicalAccount } from './values'

// The first signer of a transaction: the signer of its first message
export const firstSignerOf = (messages: DecodedMsg[]): string | null =>
  messages.length === 0 ? null : signerOf(messages[0])

// The `grantee` of a FeePayment: `fee.payer` when set, else the first signer; null when neither is known
export function feePayerGrantee(tx: Pick<DecodedTx, 'declaredFeePayer' | 'messages'>): string | null {
  const declared = tx.declaredFeePayer !== '' ? tx.declaredFeePayer : firstSignerOf(tx.messages)
  if (declared === null) return null
  return tryCanonicalAccount(declared) ?? declared.toLowerCase()
}

export interface SponsorBefore {
  // corporation whose sponsorship pays the fees of the granter corporation, null when none
  sponsorCorporationId: string | null
  // its policy address
  sponsorPolicy: string | null
}

const NO_SPONSOR: SponsorBefore = { sponsorCorporationId: null, sponsorPolicy: null }

interface Reader {
  trx: Trx
  store: Store
}

// The active sponsor covering fees for the corporation of `granter`, as the state stood before the transaction
export async function sponsorBefore(
  reader: Reader,
  granter: string,
  height: number,
  timeNs: bigint
): Promise<SponsorBefore> {
  const { trx, store } = reader
  const policy = await policyAt(trx, granter, height)
  if (policy === null || policy.corporationId === null) return NO_SPONSOR
  const corporation = await store.get(trx, CORPORATION, policy.corporationId, height)
  const sponsor = asNumber(corporation?.fields.sponsor_corporation_id)
  if (sponsor === null || sponsor === 0) return NO_SPONSOR
  const entry = await store.liveKey(trx, SPONSORSHIP, compositeOf(sponsor, policy.corporationId))
  if (entry === null) return NO_SPONSOR
  const s = await store.get(trx, SPONSORSHIP, entry, height)
  if (s === null || s.fields.covers_fees !== true) return NO_SPONSOR
  const expiration =
    s.fields.expiration === null || s.fields.expiration === undefined ? null : toNs(s.fields.expiration as bigint)
  if (!(s.fields.period !== null || expiration === null || expiration > timeNs)) return NO_SPONSOR
  const owner = await store.get(trx, CORPORATION, sponsor, height)
  const sponsorPolicy = owner === null ? null : String(owner.fields.policy_address)
  return sponsorPolicy === null ? NO_SPONSOR : { sponsorCorporationId: String(sponsor), sponsorPolicy }
}

// The sponsor paid the fee: the final fee payer of the `tx` event is the sponsor's policy address
export const sponsorPaid = (feePayer: string | null, sponsorPolicy: string | null): boolean =>
  sponsorPolicy !== null && sameAccount(feePayer, sponsorPolicy)
