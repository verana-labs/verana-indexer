import { encoders } from '../../core/encode'
import { type BlockCtx, type EntityDef, type FieldEncoder, type RouteHook, type Routing } from '../../core/types'
import { derived, proxied, stored } from '../_fields'
import { asNumber, unique } from '../_values'
import { tryCanonicalAccount } from './values'

export const DELEGATE_AUTHORIZATION_TYPE = 'DELEGATE_AUTHORIZATION'
export const FEE_GRANT_TYPE = 'FEE_GRANT'
export const SPONSORSHIP_TYPE = 'SPONSORSHIP'
export const SPONSOR_FAILURE_TYPE = 'SPONSOR_FAILURE'

export const FEE_GRANT_KINDS = ['DELEGATE', 'VS_ACCOUNT', 'SPONSORSHIP'] as const
export type FeeGrantKind = (typeof FEE_GRANT_KINDS)[number]

// A stored 0 is "not accepted yet" and renders null (DE-QRY-2)
const acceptedVersion: FieldEncoder = (v) => (v === null || v === undefined || Number(v) === 0 ? null : Number(v))

const corporationRouting = (
  corporations: (number | null)[],
  vsIds: number[] = [],
  accounts: string[] = []
): Routing => ({
  vsIds,
  corporationIds: unique(corporations),
  corpAll: true,
  vidRefs: [],
  accounts,
  exchangeId: null,
  network: false,
})

const accountOf = (v: unknown): string[] => {
  const a = typeof v === 'string' ? tryCanonicalAccount(v) : null
  return a === null ? [] : [a]
}

// Entries of the verifiable services whose `vs_account` is the account at a height
export async function vsEntriesOfAccount(
  ctx: Pick<BlockCtx, 'trx'>,
  account: string,
  height: number
): Promise<number[]> {
  const rows = (await ctx
    .trx('verifiable_service_v')
    .where('vs_account', account)
    .where('valid_from', '<=', height)
    .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', height))
    .select('entry_id')) as { entry_id: string }[]
  return unique(rows.map((r) => Number(r.entry_id)))
}

// Every entry of the granting corporation; the delegate is an account of the item
export const delegateAuthorizationRoute: RouteHook = (_ctx, entry) =>
  corporationRouting([asNumber(entry.fields.corporation_id)], [], accountOf(entry.fields.delegate))

// Every entry of the paying corporation and the entries whose `vs_account` is the grantee; the grantee is an account
export const feeGrantRoute: RouteHook = async (ctx, entry) => {
  const grantee = typeof entry.fields.grantee === 'string' ? entry.fields.grantee.toLowerCase() : null
  const vsIds = grantee === null ? [] : await vsEntriesOfAccount(ctx, grantee, entry.validFrom)
  return corporationRouting([asNumber(entry.fields.grantor_corporation_id)], vsIds, accountOf(grantee))
}

// Every entry of the sponsor and of the sponsored corporation
export const sponsorshipRoute: RouteHook = (_ctx, entry) =>
  corporationRouting([asNumber(entry.fields.sponsor_corporation_id), asNumber(entry.fields.sponsored_corporation_id)])

// Same corporations as the sponsorship
export const sponsorFailureRoute: RouteHook = sponsorshipRoute

// DE-QRY-1/-2 object; `remaining_spend` is proxied, every row has its own entry id
export const DELEGATE_AUTHORIZATION: EntityDef = {
  type: DELEGATE_AUTHORIZATION_TYPE,
  table: 'delegate_authorization',
  key: { kind: 'composite', parts: ['corporation_id', 'delegate'], reusable: true },
  deletable: true,
  seeded: true,
  hidden: ['granted_at', 'granted_height'],
  fields: [
    stored('corporation_id', 'int8', encoders.int64, { source: 'event corporation_id' }),
    stored('delegate', 'text', encoders.text, { source: 'event delegate, lower-case bech32' }),
    stored('msg_types', 'text[]', encoders.json, { source: 'decoded msg_types, MsgType names in message order' }),
    stored('spend_limit', 'jsonb', encoders.coins, { source: 'decoded authz_spend_limit, Coin[]' }),
    stored('expiration', 'int8', encoders.time('sub'), {
      nullable: true,
      source: 'decoded expiration, sub-second kept; proxied when period is set',
    }),
    stored('period', 'int8', encoders.duration, {
      nullable: true,
      source: 'decoded authz_spend_limit_period, seconds, only when spend_limit is set',
    }),
    stored('accepted_cgf_version', 'int4', acceptedVersion, {
      source: 'accept_corporation_governance_framework version; kept by a regrant; 0 until accepted',
    }),
    stored('granted_at', 'int8', encoders.time('sub'), { source: 'block time of the grant; genesis time' }),
    stored('granted_height', 'int8', encoders.int64, { source: 'block of the grant; initial height' }),
    derived('id', 'entry id of the row'),
    proxied('remaining_spend', 'GET /de/v1/authz/get?corporation_id&delegate at the response block'),
    derived('available_spend', 'spend_limit when period is set and expiration is reached, else remaining_spend'),
    derived('cgf_accepted', 'accepted_cgf_version against the corporation active_version at the response block'),
    derived('delegate_status', 'EXPIRED, USABLE, ACCEPTANCE_DUE or ACCEPTANCE_REQUIRED at the response block'),
    derived('fee_grant', 'a live DELEGATE fee grant of the same key'),
    derived('expired', 'expiration at or before the block time and period null'),
  ],
  route: delegateAuthorizationRoute,
}

// DE-QRY-3 object; the derived `kind`, urls and grant columns are kept for the list filters
export const FEE_GRANT: EntityDef = {
  type: FEE_GRANT_TYPE,
  table: 'fee_grant',
  key: { kind: 'composite', parts: ['grantor_corporation_id', 'grantee'], reusable: true },
  deletable: true,
  seeded: true,
  hidden: ['granted_at', 'granted_height'],
  fields: [
    stored('kind', 'text', encoders.text, { source: 'DELEGATE, VS_ACCOUNT or SPONSORSHIP, from the sibling event' }),
    stored('grantor_corporation_id', 'int8', encoders.int64, { source: 'event grantor_corporation_id' }),
    stored('grantee', 'text', encoders.text, { source: 'event grantee, lower-case bech32' }),
    stored('msg_types', 'text[]', encoders.json, { source: 'event msg_types; [] for a sponsorship' }),
    stored('allowed_msg_type_urls', 'text[]', encoders.json, {
      nullable: true,
      source: 'td max_gas_per_msg_type urls at the grant block, SPONSORSHIP only',
    }),
    stored('spend_limit', 'jsonb', encoders.coins, { source: 'terms of the kind, Coin[]' }),
    stored('expiration', 'int8', encoders.time('sub'), {
      nullable: true,
      source: 'terms of the kind, sub-second kept',
    }),
    stored('period', 'int8', encoders.duration, { nullable: true, source: 'terms of the kind, seconds' }),
    stored('granted_at', 'int8', encoders.time('sub'), { source: 'block time of the grant; genesis time' }),
    stored('granted_height', 'int8', encoders.int64, { source: 'block of the grant; initial height' }),
    derived('id', 'entry id of the row'),
    derived('granter', 'policy_address of the grantor corporation'),
    derived('vs_ids', 'VS_ACCOUNT: entries of the grantor whose vs_account is the grantee and fee_spend_limit is set'),
    derived('sponsored_corporation_id', 'SPONSORSHIP: the corporation whose policy_address is the grantee'),
    derived('allowance_present', 'the x/feegrant slot (granter, grantee) holds an allowance at the response block'),
    proxied('allowance', 'the x/feegrant allowance of (granter, grantee) as the node serves it at the response block'),
    derived('available_fee_spend', 'read from the proxied allowance by its type'),
    derived('expired', 'expiration at or before the block time and period null'),
  ],
  route: feeGrantRoute,
}

// DE-QRY-4/-5 object; a raise sets `last_raised_*` in place
export const SPONSORSHIP: EntityDef = {
  type: SPONSORSHIP_TYPE,
  table: 'sponsorship',
  key: { kind: 'composite', parts: ['sponsor_corporation_id', 'sponsored_corporation_id'], reusable: true },
  deletable: true,
  seeded: true,
  fields: [
    stored('sponsor_corporation_id', 'int8', encoders.int64, { source: 'event sponsor_corporation_id' }),
    stored('sponsored_corporation_id', 'int8', encoders.int64, { source: 'event sponsored_corporation_id' }),
    stored('msg_types', 'text[]', encoders.json, { source: 'decoded msg_types' }),
    stored('spend_limit', 'jsonb', encoders.coins, { source: 'decoded spend_limit, Coin[]' }),
    stored('expiration', 'int8', encoders.time('sub'), {
      nullable: true,
      source: 'decoded expiration; proxied when period is set',
    }),
    stored('period', 'int8', encoders.duration, { nullable: true, source: 'decoded period, seconds' }),
    stored('covers_fees', 'bool', encoders.bool, { source: 'decoded covers_fees' }),
    stored('fee_spend_limit', 'jsonb', encoders.coins, {
      source: 'decoded fee_spend_limit when covers_fees, else []',
    }),
    stored('created', 'int8', encoders.time('sub'), { source: 'block time of the first grant; kept by a raise' }),
    stored('last_raised_at', 'int8', encoders.time('sub'), { nullable: true, source: 'block time of the last raise' }),
    stored('last_raised_height', 'int8', encoders.int64, { nullable: true, source: 'block of the last raise' }),
    derived('id', 'entry id of the row'),
    proxied('remaining_spend', 'GET /de/v1/sponsorship/get?sponsor_corporation_id&sponsored_corporation_id'),
    derived('available_spend', 'spend_limit when period is set and expiration is reached, else remaining_spend'),
    derived('elected', 'the sponsored corporation sponsor_corporation_id is the sponsor at the response block'),
    derived('active', 'elected, live, and period set or expiration null or after the block time'),
    derived('expired', 'expiration at or before the block time and period null'),
    derived('fee_allowance_present', 'allowance_present of the SPONSORSHIP fee grant, null without covers_fees'),
  ],
  route: sponsorshipRoute,
}

// DE-QRY-6 object: one row per sponsor_could_not_pay event, never deleted
export const SPONSOR_FAILURE: EntityDef = {
  type: SPONSOR_FAILURE_TYPE,
  table: 'sponsor_failure',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: false,
  fields: [
    stored('id', 'int8', encoders.int64, { source: 'indexer row id, next after the highest' }),
    stored('sponsor_corporation_id', 'int8', encoders.int64, { source: 'event sponsor_corporation_id' }),
    stored('sponsored_corporation_id', 'int8', encoders.int64, { source: 'event sponsored_corporation_id' }),
    stored('msg_type', 'text', encoders.text, { source: 'event msg_type' }),
    stored('totals', 'jsonb', encoders.coins, { source: 'event totals, [] when absent' }),
    stored('origin', 'text', encoders.text, { source: 'TX or PROPOSAL' }),
    stored('height', 'int8', encoders.int64, { source: 'block of the event' }),
    stored('time', 'int8', encoders.time('sub'), { column: 'time_ns', source: 'block time of the event' }),
    stored('tx_hash', 'text', encoders.text, { nullable: true, source: 'transaction of the event' }),
    stored('msg_index', 'int4', encoders.int32, { nullable: true, source: 'message index of the event' }),
    stored('proposal_id', 'text', encoders.text, { nullable: true, source: 'proposal that ran the message' }),
    stored('msg', 'text', encoders.text, { nullable: true, source: 'short name of the message of the batch' }),
    stored('msg_type_url', 'text', encoders.text, { nullable: true, source: 'type URL of the message of the batch' }),
  ],
  route: sponsorFailureRoute,
}

export const DE_ENTITIES: EntityDef[] = [DELEGATE_AUTHORIZATION, FEE_GRANT, SPONSORSHIP, SPONSOR_FAILURE]

// Row id of a new sponsor failure: one above the highest
export async function nextSponsorFailureId(ctx: Pick<BlockCtx, 'trx'>): Promise<number> {
  const row = (await ctx.trx('sponsor_failure_v').max('entry_id as m').first()) as { m: string | null } | undefined
  return row?.m ? Number(row.m) + 1 : 1
}
