// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected response objects at a height, built from the model and the joins the responses read.

import { at, expectOk, type Fx, get, type Ids, vsAt } from './_fixture'
import { type DigestRow, durationSeconds, type EpochRow, type ExRec, type PayRow } from './_model'
import { DS_ADDRESS, NS, parseCoins, renderNs, uvna, valoperOf } from './_recording'

export interface Ex {
  [k: string]: any
}

export interface Joins {
  vid(vs: string): string
  owner(vs: string): string
  eco(schema: string): string
  // presentation_validity_period of a schema, in seconds
  pvp(schema: string): number
  corp(policy: string): string | null
}

const pvpCache = new Map<string, number>()

export async function joinsAt(fx: Fx, h: number, schemas: string[] = []): Promise<Joins> {
  const vs = await vsAt(fx, h)
  const pvp = new Map<string, number>()
  for (const s of new Set(schemas)) {
    const k = `${fx.db}|${s}|${h}`
    if (!pvpCache.has(k)) {
      const body = expectOk(await get(fx.api, `/v5/credential-schema/get/${s}`, at(h)))
      pvpCache.set(k, durationSeconds(body.schema.presentation_validity_period))
    }
    pvp.set(s, pvpCache.get(k) as number)
  }
  return {
    vid: (id) => vs.get(id)?.vid,
    owner: (id) => vs.get(id)?.corporation_id,
    eco: (s) => fx.schemas.get(s)?.ecosystem_id,
    pvp: (s) => pvp.get(s) ?? 0,
    corp: (p) => fx.byPolicy.get(p) ?? null,
  }
}

export const vidRef = (j: Joins, vs: string): Ex => ({ vs_id: vs, vid: j.vid(vs), corporation_id: j.owner(vs) })

export function digestJson(fx: Fx, r: DigestRow, h: number, j: Joins, ids: Ids): Ex {
  const m = fx.m
  const revoked = r.revokedHeight !== null && r.revokedHeight <= h
  return {
    id: ids.digest.get(r.seq),
    digest: r.digest,
    vs_id: r.vs,
    vid: j.vid(r.vs),
    corporation_id: j.owner(r.vs),
    schema_id: r.schema,
    ecosystem_id: r.schema === null ? null : j.eco(r.schema),
    created: r.created,
    revoked: revoked ? r.revoked : null,
    expires: r.expires,
    source: r.source,
    creation_fee: r.creationFee,
    created_height: String(r.createdHeight),
    anchoring_record_id: r.anchorSeq === null ? null : (ids.rec.get(r.anchorSeq) ?? null),
    revoked_height: revoked ? String(r.revokedHeight) : null,
    revoked_tx_hash: revoked ? r.revokedTx : null,
    revoked_by_corporation_id: revoked && r.revokedPolicy ? j.corp(r.revokedPolicy) : null,
    revoked_accreditation_id: revoked ? r.revokedAcc : null,
    ...m.marker(r, h),
  }
}

export function recJson(fx: Fx, r: ExRec, h: number, jr: Joins, ids: Ids, withSettlement = false): Ex {
  const m = fx.m
  const entry = r.digestEntrySeq === null ? null : m.digests[r.digestEntrySeq]
  const revoked = entry && entry.revokedHeight !== null && entry.revokedHeight <= h ? entry.revoked : null
  const pvp = r.kind === 'PRESENTATION' ? jr.pvp(r.schema) : 0
  const out: Ex = {
    id: ids.rec.get(r.seq),
    kind: r.kind,
    exchange_id: r.exchange_id,
    tx_hash: r.txHash,
    height: String(r.height),
    time: r.time,
    msg_index: r.msgIndex,
    schema_id: r.schema,
    ecosystem_id: jr.eco(r.schema),
    issuer_accreditation_id: r.issuerAcc,
    issuer_vs_id: r.issuerVs,
    verifier_accreditation_id: r.verifierAcc,
    verifier_vs_id: r.verifierVs,
    vua_issuer_accreditation_id: r.vuaAcc,
    credential_digest: r.credentialDigest,
    credential_valid_until: r.validUntil,
    presentation_digest: r.presentationDigest,
    presentation_valid_until: pvp > 0 ? renderNs(r.timeNs + BigInt(pvp) * NS) : null,
    payer_vs_id: r.payerVs,
    corporation_id: jr.owner(r.payerVs),
    signer: r.signer,
    issuer: r.issuerEntry === null ? null : vidRef(jr, r.issuerEntry),
    verifier: r.verifierEntry === null ? null : vidRef(jr, r.verifierEntry),
    vua_issuer: r.vuaEntry === null ? null : vidRef(jr, r.vuaEntry),
    stored_digest: r.storedDigest,
    duplicate: r.duplicate,
    digest_entry_id: entry ? (ids.digest.get(entry.seq) ?? null) : null,
    digest_revoked: revoked,
  }
  if (withSettlement) out.settlement = settlementJson(r, jr)
  return out
}

export function settlementJson(r: ExRec, j: Joins): Ex {
  const evs = [...r.batch, ...r.trailing]
  const transfers = evs
    .filter((e) => e.type === 'transfer' && e.module === null)
    .map((e) => ({
      sender: e.attrs.sender,
      recipient: e.attrs.recipient,
      amount: parseCoins(e.attrs.amount),
      recipient_corporation_id: j.corp(e.attrs.recipient),
      recipient_module: e.attrs.recipient === DS_ADDRESS ? 'ds' : null,
    }))
  const mints = evs
    .filter((e) => e.type === 'mint_trust_units' && e.module === 'td')
    .map((e) => ({
      corporation_id: e.attrs.corporation_id,
      vs_id: e.attrs.vs_id,
      schema_id: e.attrs.schema_id,
      role: e.attrs.role,
      amount: uvna(e.attrs.amount),
      minted_tu: e.attrs.minted_tu,
      minted_fiat: e.attrs.minted_fiat,
      tu_peg_value: e.attrs.tu_peg_value,
    }))
  const funder = transfers.length > 0 ? transfers[0].sender : null
  return {
    funder,
    funder_corporation_id: funder === null ? null : j.corp(funder),
    transfers,
    mints,
    sponsor_failure: evs.some((e) => e.type === 'sponsor_could_not_pay') ? undefined : null,
  }
}

export function anchoringJson(fx: Fx, r: ExRec, jr: Joins, ids: Ids): Ex {
  const entry = r.digestEntrySeq === null ? null : fx.m.digests[r.digestEntrySeq]
  return {
    exchange_record_id: ids.rec.get(r.seq),
    exchange_id: r.exchange_id,
    tx_hash: r.txHash,
    height: String(r.height),
    time: r.time,
    msg_index: r.msgIndex,
    schema_id: r.schema,
    credential_anchoring: r.anchoring,
    payer_vs_id: r.payerVs,
    vid: jr.vid(r.payerVs),
    corporation_id: jr.owner(r.payerVs),
    issuer_accreditation_id: r.issuerAcc,
    issuer_vs_id: r.issuerVs,
    credential_valid_until: r.validUntil,
    duplicate: r.duplicate,
    stored_digest: r.storedDigest,
    digest_entry_id: entry ? (ids.digest.get(entry.seq) ?? null) : null,
  }
}

export function epochJson(e: EpochRow): Ex {
  const paid = e.status === 'PAID'
  const sum = e.pays.reduce((a, p) => a + BigInt(p.validator_payout), 0n)
  return {
    epoch: e.epoch,
    closed_height: String(e.height),
    closed_at: e.closedAt,
    payout_status: e.status,
    payout_error: e.tdError,
    epoch_blocks: e.ds ? e.ds.epoch_blocks : null,
    council_payout: paid && e.ds?.council_payout !== undefined ? uvna(e.ds.council_payout) : null,
    foundation_payout: paid && e.ds?.foundation_payout !== undefined ? uvna(e.ds.foundation_payout) : null,
    burned: paid && e.ds?.burned !== undefined ? uvna(e.ds.burned) : null,
    council_payout_error: e.ds?.council_payout_error ?? null,
    foundation_payout_error: e.ds?.foundation_payout_error ?? null,
    burn_error: e.ds?.burn_error ?? null,
    validators: e.pays.length,
    validator_payout_total: paid ? uvna(sum) : null,
  }
}

export function payJson(p: PayRow, corp: (account: string) => string | null): Ex {
  return {
    id: undefined,
    epoch: p.epoch,
    height: String(p.height),
    time: p.time,
    validator: { account: p.account, valoper: valoperOf(p.account), corporation_id: corp(p.account) },
    signed_blocks: p.signed_blocks,
    member_blocks: p.member_blocks,
    seat_delay_blocks: p.seat_delay_blocks,
    validator_payout: uvna(p.validator_payout),
    payout_error: p.payout_error,
  }
}

// An object against the expected one: a key whose expectation is undefined is only present
export function expectLike(actual: any, want: Ex, where = '', skip: string[] = []): void {
  const exp: Ex = {}
  const got: Ex = {}
  for (const [k, v] of Object.entries(want)) {
    if (skip.includes(k)) continue
    if (v === undefined) {
      expect({ where, k, present: k in actual }).toEqual({ where, k, present: true })
      continue
    }
    exp[k] = v
    got[k] = actual[k]
  }
  expect({ where, ...got }).toEqual({ where, ...exp })
  expect(Object.keys(actual).sort()).toEqual(Object.keys(want).sort())
}
