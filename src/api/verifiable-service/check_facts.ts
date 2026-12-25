import { atHeight, type RouteCtx } from '../framework'
import { integerOf, scaledOf } from './check_calc'

// The indexed rows Check VS Account Message reads, at the response block

type Row = Record<string, unknown>

const big = (v: unknown): bigint | null => (v === null || v === undefined ? null : BigInt(String(v)))

export interface AccRow {
  id: number
  vsId: number
  schemaId: number
  role: string
  effectiveFrom: bigint | null
  effectiveUntil: bigint | null
  validatorId: number | null
  deleted: boolean
  pending: boolean
  issuanceFees: bigint
  verificationFees: bigint
  issuanceDiscount: bigint
  verificationDiscount: bigint
  vuaRate: bigint | null
  onboardingFees: bigint
  onboardingDeposit: bigint
}

// Entries at the response block, deleted ones included; an id with no row is absent
export async function accreditationsOf(ctx: RouteCtx, ids: number[]): Promise<Map<number, AccRow>> {
  const out = new Map<number, AccRow>()
  const wanted = [...new Set(ids)]
  if (wanted.length === 0) return out
  const rows = (await atHeight(ctx.db('accreditation_v as a'), ctx.view, { alias: 'a', current: true })
    .whereIn('a.entry_id', wanted.map(String))
    .select('a.*')) as Row[]
  for (const r of rows) {
    const id = Number(r.entry_id)
    out.set(id, {
      id,
      vsId: Number(r.vs_id),
      schemaId: Number(r.schema_id),
      role: String(r.role),
      effectiveFrom: big(r.effective_from),
      effectiveUntil: big(r.effective_until),
      validatorId: r.validator_accreditation_id === null ? null : Number(r.validator_accreditation_id),
      deleted: r.deleted === true,
      pending: r.onboarding_state === 'PENDING',
      issuanceFees: integerOf(r.issuance_fees),
      verificationFees: integerOf(r.verification_fees),
      issuanceDiscount: scaledOf(r.issuance_fee_discount),
      verificationDiscount: scaledOf(r.verification_fee_discount),
      vuaRate: r.vua_reward_rate === null ? null : scaledOf(r.vua_reward_rate),
      onboardingFees: integerOf(r.onboarding_fees),
      onboardingDeposit: integerOf(r.onboarding_deposit),
    })
  }
  return out
}

export interface SchemaFacts {
  id: number
  ecosystemId: number
  issuerMode: string
  verifierMode: string
  anchoring: string
  presentationValidity: bigint
  pricing: { type: string; asset: string }
}

export async function schemaOf(ctx: RouteCtx, id: number): Promise<SchemaFacts | null> {
  const r = (await atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
    .where('c.entry_id', String(id))
    .first('c.*')) as Row | undefined
  if (!r) return null
  return {
    id,
    ecosystemId: Number(r.ecosystem_id),
    issuerMode: String(r.issuer_onboarding_mode),
    verifierMode: String(r.verifier_onboarding_mode),
    anchoring: String(r.credential_anchoring),
    presentationValidity: BigInt(String(r.presentation_validity_period)),
    pricing: { type: String(r.pricing_asset_type), asset: String(r.pricing_asset) },
  }
}

export interface CorporationFacts {
  id: number
  policyAddress: string
  sponsorId: number | null
}

export async function corporationOf(ctx: RouteCtx, id: number): Promise<CorporationFacts | null> {
  const r = (await atHeight(ctx.db('corporation_v as c'), ctx.view, { alias: 'c', current: true })
    .where('c.entry_id', String(id))
    .first('c.entry_id', 'c.policy_address', 'c.sponsor_corporation_id')) as Row | undefined
  if (!r) return null
  const sponsor = r.sponsor_corporation_id === null ? null : Number(r.sponsor_corporation_id)
  return { id, policyAddress: String(r.policy_address), sponsorId: sponsor === 0 ? null : sponsor }
}
