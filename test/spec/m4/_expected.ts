// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected response objects of the delegation methods at a height, built from the model and the fake node answers.

import type { DaRow, Del, FgRow, FgTerms, SfRow, SpRow, SpTerms, World } from './_model'
import { availableFeeSpend, availableSpend, type NodeAnswers } from './_proxy'
import { type Coin, parseNs } from './_recording'

export const str = (n: number): string => String(n)

// DeletedMarker fields of a row at a height
export function marker(del: Del | null, h: number): Record<string, any> {
  if (del === null || del.height > h) {
    return {
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      swept_height: null,
      end_reason: null,
      deleted_tx_hash: null,
    }
  }
  return {
    deleted: true,
    deleted_at: del.at,
    deleted_height: str(del.height),
    swept_height: null,
    end_reason: del.reason,
    deleted_tx_hash: del.tx_hash,
  }
}

// A key the response leaves undecided (the spec does not say) is `undefined` and is only checked for its type
export interface Ex {
  [k: string]: any
}

export function daJson(w: World, p: NodeAnswers, row: DaRow, h: number): Ex {
  const live = w.liveAt(row.del, h)
  const t = w.timeNs(h)
  const accepted = row.accepted.at(h) ?? 0
  const corp = w.corps.get(row.corporation_id)
  const active = corp?.active.at(h)
  const deadline = corp?.deadline.at(h) ?? null
  const box = live ? p.da(row.corporation_id, row.delegate, h) : null
  const remaining = box ? box.remaining_spend : null
  const expiration = row.period === null ? row.expiration : box ? box.expiration : null
  const expired = row.period === null && row.expiration !== null && parseNs(row.expiration) <= t
  const inGrace = accepted !== 0 && deadline !== null && t < parseNs(deadline)
  const cgf = accepted === active || inGrace
  let status: string | null = null
  if (live)
    status = expired ? 'EXPIRED' : accepted === active ? 'USABLE' : inGrace ? 'ACCEPTANCE_DUE' : 'ACCEPTANCE_REQUIRED'
  const fg = w.liveFg(row.corporation_id, row.delegate, h)
  return {
    corporation_id: row.corporation_id,
    delegate: row.delegate,
    msg_types: row.msg_types,
    spend_limit: row.spend_limit,
    remaining_spend: remaining,
    expiration,
    period: row.period,
    available_spend: live ? availableSpend(row.spend_limit, row.period, remaining, expiration, t) : null,
    accepted_cgf_version: accepted === 0 ? null : accepted,
    cgf_accepted: live ? cgf : undefined,
    delegate_status: status,
    fee_grant: fg !== undefined && fg.kind === 'DELEGATE',
    expired,
    granted_at: row.granted_at,
    granted_height: str(row.granted_height),
    ...marker(row.del, h),
  }
}

export function fgJson(w: World, p: NodeAnswers, row: FgRow, h: number, vsIds: string[] | null): Ex {
  const live = w.liveAt(row.del, h)
  const t = w.timeNs(h)
  const terms = row.terms.at(h) as FgTerms
  const granter = w.policyOf(row.grantor) as string
  const present = w.allowancePresent(row, h)
  const grant = live ? p.allowance(granter, row.grantee, h) : undefined
  const expired = terms.period === null && terms.expiration !== null && parseNs(terms.expiration) <= t
  return {
    kind: row.kind,
    grantor_corporation_id: row.grantor,
    grantee: row.grantee,
    granter,
    msg_types: row.msg_types,
    allowed_msg_type_urls: row.kind === 'SPONSORSHIP' ? terms.allowed : null,
    spend_limit: terms.spend_limit,
    expiration: terms.expiration,
    period: terms.period,
    vs_ids: row.kind === 'VS_ACCOUNT' ? (vsIds ?? undefined) : [],
    sponsored_corporation_id: row.kind === 'SPONSORSHIP' ? row.sponsored : null,
    allowance_present: present,
    allowance: live && present ? grant : undefined,
    available_fee_spend: present && grant ? availableFeeSpend(grant, t) : null,
    expired,
    granted_at: row.granted_at,
    granted_height: str(row.granted_height),
    ...marker(row.del, h),
  }
}

export function spJson(w: World, p: NodeAnswers, row: SpRow, h: number): Ex {
  const live = w.liveAt(row.del, h)
  const t = w.timeNs(h)
  const terms = row.terms.at(h) as SpTerms
  const box = live ? p.sp(row.sponsor, row.sponsored, h) : null
  const remaining = box ? box.remaining_spend : null
  const expiration = terms.period === null ? terms.expiration : box ? box.expiration : null
  const expired = terms.period === null && terms.expiration !== null && parseNs(terms.expiration) <= t
  const elected = w.sponsorOf(row.sponsored, h) === row.sponsor
  const policy = w.policyOf(row.sponsored) as string
  const fgRows = w.fgAt(h).filter((r) => r.kind === 'SPONSORSHIP' && r.grantor === row.sponsor && r.grantee === policy)
  const fg = fgRows.find((r) => w.liveAt(r.del, h)) ?? fgRows[fgRows.length - 1]
  const raised = row.raised.at(h) ?? null
  return {
    sponsor_corporation_id: row.sponsor,
    sponsored_corporation_id: row.sponsored,
    msg_types: terms.msg_types,
    spend_limit: terms.spend_limit,
    remaining_spend: remaining,
    expiration,
    period: terms.period,
    available_spend: live ? availableSpend(terms.spend_limit, terms.period, remaining, expiration, t) : null,
    covers_fees: terms.covers_fees,
    fee_spend_limit: terms.fee_spend_limit,
    created: row.created,
    elected,
    active: live && w.spActiveAt(row, h),
    expired,
    fee_allowance_present: terms.covers_fees ? (fg ? w.allowancePresent(fg, h) : false) : null,
    last_raised_at: raised ? raised.at : null,
    last_raised_height: raised ? str(raised.height) : null,
    ...marker(row.del, h),
  }
}

export function sfJson(r: SfRow): Ex {
  return {
    sponsor_corporation_id: r.sponsor,
    sponsored_corporation_id: r.sponsored,
    msg_type: r.msg_type,
    totals: r.totals,
    origin: r.origin,
    height: str(r.height),
    time: r.time,
    tx_hash: r.tx_hash,
    msg_index: r.msg_index,
    proposal_id: r.proposal_id,
    msg: r.msg,
    msg_type_url: r.msg_type_url,
  }
}

export function fpJson(r: import('./_model').FpRow): Ex {
  return {
    height: str(r.height),
    time: r.time,
    tx_hash: r.tx_hash,
    fee: r.fee,
    fee_payer: r.fee_payer,
    payer_corporation_id: r.payer_corporation_id,
    fee_granter: r.fee_granter,
    granter_corporation_id: r.granter_corporation_id,
    sponsor_corporation_id: r.sponsor_corporation_id,
    sponsor_paid: r.sponsor_paid,
    grantee: r.grantee,
    failed: r.failed,
  }
}

// The coins of a response are sorted by denom and hold no zero amount
export const coinsText = (c: Coin[]): string => c.map((x) => `${x.amount}${x.denom}`).join(',')

// An object against the expected one: `id` is not compared, a key whose expectation is undefined is only present
export function expectLike(actual: any, want: Ex, where = ''): void {
  const { id: _id, ...rest } = actual
  const exp: Ex = {}
  const got: Ex = {}
  for (const [k, v] of Object.entries(want)) {
    if (v === undefined) {
      expect({ k, present: k in rest }).toEqual({ k, present: true })
      continue
    }
    exp[k] = v
    got[k] = rest[k]
  }
  expect({ where, ...got }).toEqual({ where, ...exp })
  expect(Object.keys(rest).sort()).toEqual(Object.keys(want).sort())
}
