import type { Fields, SeedCtx, SeedRecord } from '../../core/types'
import { list, text, timeOf } from '../_values'
import { listIn } from '../co/seed'
import { FEE_GRANT_TYPE } from './entities'
import { termsFields } from './fee_terms'
import { canonicalAccount, coinsOf, compositeOf, periodOf } from './values'

const record = (key: string, fields: Fields): SeedRecord => ({ entityType: FEE_GRANT_TYPE, key, fields })

// Keys whose slot a fee-covering sponsorship holds: an ended entry may stay under one, and `sponsor.ts` seeds it
function sponsoredKeys(appState: unknown): Set<string> {
  const policies = new Map(
    listIn(appState, 'co', 'corporations').map((c) => [text(c.id), canonicalAccount(text(c.policy_address))])
  )
  const out = new Set<string>()
  for (const s of listIn(appState, 'de', 'sponsorships')) {
    const policy = policies.get(text(s.sponsored_corporation_id))
    if (s.covers_fees === true && policy !== undefined) out.add(compositeOf(Number(s.sponsor_corporation_id), policy))
  }
  return out
}

// Genesis `de.fee_grants[]`: the node imports every entry, an ended one included
export async function seedFeeGrants(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const { genesisTimeNs, initialHeight } = ctx.genesis
  const origin = { granted_at: genesisTimeNs, granted_height: initialHeight }
  const delegates = new Set(
    listIn(appState, 'de', 'delegate_authorizations').map(
      (d) => `${text(d.corporation_id)}/${canonicalAccount(text(d.delegate))}`
    )
  )
  const sponsored = sponsoredKeys(appState)
  const out = new Map<string, SeedRecord>()
  for (const e of listIn(appState, 'de', 'fee_grants')) {
    const grantor = Number(e.grantor_corporation_id)
    const grantee = canonicalAccount(text(e.grantee))
    const period = periodOf(e.period)
    const expiration = timeOf(e.expiration)
    const key = compositeOf(grantor, grantee)
    if (sponsored.has(key)) continue
    const fields = termsFields(grantor, grantee, {
      kind: delegates.has(key) ? 'DELEGATE' : 'VS_ACCOUNT',
      msgTypes: list(e.msg_types).map(String),
      spendLimit: coinsOf(e.spend_limit),
      expiration,
      period,
    })
    out.set(key, record(key, { ...fields, ...origin }))
  }
  return [...out.values()]
}
