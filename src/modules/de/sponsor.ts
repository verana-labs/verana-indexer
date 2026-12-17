import { shortMsgName } from '../../core/activity/msg_type'
import { writeEntity } from '../../core/activity/write_entity'
import { attrOf, msgField } from '../../core/batch/msg_fields'
import { eventCoins, fieldOf } from '../../core/encode'
import type { Fields, Handler, HandlerCtx, SeedCtx, SeedRecord } from '../../core/types'
import { messageOf, required } from '../_attrs'
import { list, text, timeOf } from '../_values'
import { CORPORATION, CORPORATION_TYPE } from '../co/entities'
import { listIn } from '../co/seed'
import {
  FEE_GRANT,
  FEE_GRANT_TYPE,
  nextSponsorFailureId,
  SPONSOR_FAILURE,
  SPONSORSHIP,
  SPONSORSHIP_TYPE,
} from './entities'
import { grantSponsorshipFeeGrant, revokeSponsorshipFeeGrant } from './sponsor_fg'
import {
  changedFields,
  feeGrantTerms,
  type SponsorTerms,
  termFields,
  termsOfExport,
  termsOfMessage,
} from './sponsor_terms'
import type { DeUnit } from './unit'
import { canonicalAccount, compositeOf, ended, tryCanonicalAccount } from './values'

// A creation carries `now`, a raise does not
const grantSponsorship: Handler = async (ctx) => {
  const sponsor = required(ctx.event, 'sponsor_corporation_id')
  const sponsored = required(ctx.event, 'sponsored_corporation_id')
  const key = compositeOf(sponsor, sponsored)
  const terms = termsOfMessage(messageOf(ctx.batch.msg, ctx.event))
  const live = await ctx.store.liveKey(ctx.trx, SPONSORSHIP, key)
  if (ctx.event.attrs.now !== undefined) {
    if (live !== null) throw new Error(`grant_sponsorship: sponsorship ${key} is live`)
    const entry = await ctx.store.newEntry(ctx.trx, SPONSORSHIP, key)
    await writeEntity(ctx, SPONSORSHIP, entry, key, {
      sponsor_corporation_id: sponsor,
      sponsored_corporation_id: sponsored,
      ...termFields(terms),
      created: ctx.block.timeNs,
    })
  } else {
    await raise(ctx, live, key, terms)
  }
  if (terms.covers_fees) await grantSponsorshipFeeGrant(ctx, sponsor, sponsored, terms)
}

// A raise rewrites the terms of the live row in place and keeps `created`
async function raise(ctx: HandlerCtx, live: number | null, key: string, terms: SponsorTerms): Promise<void> {
  if (live === null) throw new Error(`grant_sponsorship: raise of the unknown sponsorship ${key}`)
  const current = await ctx.store.get(ctx.trx, SPONSORSHIP, live, ctx.block.height)
  if (current === null) throw new Error(`grant_sponsorship: sponsorship ${key} is not indexed`)
  const changes: Fields = {
    ...changedFields(SPONSORSHIP, current.fields, termFields(terms)),
    last_raised_at: ctx.block.timeNs,
    last_raised_height: ctx.block.height,
  }
  await ctx.items.emit(ctx, SPONSORSHIP, live, key, changes)
  await ctx.store.write(ctx.trx, SPONSORSHIP, live, ctx.block.height, changes)
}

// A corporation the indexer does not hold is a bug: halt naming it
async function requireCorporation(ctx: HandlerCtx, id: string): Promise<void> {
  if ((await ctx.store.get(ctx.trx, CORPORATION, Number(id), ctx.block.height)) === null)
    throw new Error(`${ctx.event.type}: corporation ${id} is not indexed`)
}

// The sponsorship ends, with its fee grant; the sponsored corporation loses its election when the node cleared it
const revokeSponsorship: Handler = async (ctx) => {
  const sponsor = required(ctx.event, 'sponsor_corporation_id')
  const sponsored = required(ctx.event, 'sponsored_corporation_id')
  const key = compositeOf(sponsor, sponsored)
  const live = await ctx.store.liveKey(ctx.trx, SPONSORSHIP, key)
  if (live === null) throw new Error(`revoke_sponsorship: no live sponsorship ${key}`)
  await writeEntity(ctx, SPONSORSHIP, live, key, ended(ctx, 'REVOKED'))
  await revokeSponsorshipFeeGrant(ctx, sponsor, sponsored)
  if (attrOf(ctx.event, 'sponsor_cleared') === 'true') {
    await requireCorporation(ctx, sponsored)
    await writeEntity(ctx, CORPORATION, Number(sponsored), sponsored, {
      sponsor_corporation_id: null,
    })
  }
}

// co set_sponsor: the elected sponsor is the message's, 0 clears it
const setSponsor: Handler = async (ctx) => {
  const id = required(ctx.event, 'corporation_id')
  const sponsor = msgField(messageOf(ctx.batch.msg, ctx.event), 'sponsor_corporation_id')
  const next = sponsor === null || sponsor === '0' || sponsor === '' ? null : sponsor
  await requireCorporation(ctx, id)
  await writeEntity(ctx, CORPORATION, Number(id), id, {
    sponsor_corporation_id: next,
  })
}

// The active sponsor did not cover a message that its sponsored corporation then paid itself
const sponsorCouldNotPay: Handler = async (ctx) => {
  const id = await nextSponsorFailureId(ctx)
  const key = String(id)
  const { batch, block } = ctx
  const typeUrl = batch.msg?.typeUrl ?? null
  await ctx.store.newEntry(ctx.trx, SPONSOR_FAILURE, key)
  await writeEntity(ctx, SPONSOR_FAILURE, id, key, {
    id: key,
    sponsor_corporation_id: required(ctx.event, 'sponsor_corporation_id'),
    sponsored_corporation_id: required(ctx.event, 'sponsored_corporation_id'),
    msg_type: required(ctx.event, 'msg_type'),
    totals: eventCoins(ctx.event.attrs.totals ?? ''),
    origin: batch.origin,
    height: block.height,
    time: block.timeNs,
    tx_hash: batch.txHash,
    msg_index: batch.msgIndex,
    proposal_id: batch.proposalId,
    msg: typeUrl === null ? null : shortMsgName(typeUrl),
    msg_type_url: typeUrl,
  })
}

const MSG_URLS = (allowance: unknown): string[] | null => {
  const inner = fieldOf(allowance, 'allowed_messages')
  return Array.isArray(inner) ? inner.map(String) : null
}

// The urls of the message filter of a sponsorship's allowance
async function genesisUrls(
  appState: unknown,
  ctx: SeedCtx,
  key: string,
  granter: string,
  grantee: string
): Promise<string[]> {
  for (const a of listIn(appState, 'feegrant', 'allowances')) {
    if (tryCanonicalAccount(text(a.granter)) !== granter || tryCanonicalAccount(text(a.grantee)) !== grantee) continue
    const urls = MSG_URLS(a.allowance)
    if (urls !== null) return urls
  }
  const row = await ctx.store.liveKey(ctx.trx, FEE_GRANT, key)
  const current = row === null ? null : await ctx.store.get(ctx.trx, FEE_GRANT, row, ctx.genesis.initialHeight - 1)
  if (current?.fields.kind === 'SPONSORSHIP' && Array.isArray(current.fields.allowed_msg_type_urls))
    return current.fields.allowed_msg_type_urls as string[]
  const params = fieldOf(fieldOf(appState, 'td'), 'params')
  return list(fieldOf(params, 'max_gas_per_msg_type')).map((e) => text(fieldOf(e, 'msg_type_url')))
}

// A live row with the same period keeps its expiration, as the export holds the cycle end
async function keepCycleStart(ctx: SeedCtx, key: string, terms: SponsorTerms): Promise<void> {
  if (terms.period === null) return
  const live = await ctx.store.liveKey(ctx.trx, SPONSORSHIP, key)
  const current = live === null ? null : await ctx.store.get(ctx.trx, SPONSORSHIP, live, ctx.genesis.initialHeight - 1)
  if (current === null || current.fields.deleted === true) return
  if (String(current.fields.period) !== String(terms.period)) return
  const kept = current.fields.expiration
  terms.expiration = kept === null || kept === undefined ? null : BigInt(String(kept))
}

// Genesis `de.sponsorships[]`, each with its fee grant when it covers fees
export async function seedSponsorships(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const policies = new Map(ctx.seeded(CORPORATION_TYPE).map((r) => [text(r.key), text(r.fields.policy_address)]))
  const out: SeedRecord[] = []
  for (const e of listIn(appState, 'de', 'sponsorships')) {
    const sponsor = text(e.sponsor_corporation_id)
    const sponsored = text(e.sponsored_corporation_id)
    for (const id of [sponsor, sponsored])
      if (!policies.has(id))
        throw new Error(`genesis sponsorship ${sponsor}/${sponsored}: corporation ${id} is not in the genesis`)
    const created = timeOf(e.created)
    if (created === null) throw new Error(`genesis sponsorship ${sponsor}/${sponsored} has no created time`)
    const terms = termsOfExport(e)
    await keepCycleStart(ctx, compositeOf(sponsor, sponsored), terms)
    out.push({
      entityType: SPONSORSHIP_TYPE,
      key: compositeOf(sponsor, sponsored),
      fields: {
        sponsor_corporation_id: sponsor,
        sponsored_corporation_id: sponsored,
        ...termFields(terms),
        created,
      },
    })
    if (!terms.covers_fees) continue
    const granterPolicy = policies.get(sponsor) as string
    const grantee = canonicalAccount(policies.get(sponsored) as string)
    const key = compositeOf(sponsor, grantee)
    out.push({
      entityType: FEE_GRANT_TYPE,
      key,
      fields: {
        kind: 'SPONSORSHIP',
        grantor_corporation_id: sponsor,
        grantee,
        msg_types: [],
        allowed_msg_type_urls: await genesisUrls(appState, ctx, key, canonicalAccount(granterPolicy), grantee),
        ...feeGrantTerms(terms),
        granted_at: ctx.genesis.genesisTimeNs,
        granted_height: ctx.genesis.initialHeight,
      },
    })
  }
  return out
}

// Sponsorships, sponsor failures and the elected sponsor: grant, revoke, could-not-pay, set_sponsor, genesis
export const sponsorUnit: DeUnit = {
  handlers: {
    'de/grant_sponsorship': grantSponsorship,
    'de/revoke_sponsorship': revokeSponsorship,
    'de/sponsor_could_not_pay': sponsorCouldNotPay,
    'co/set_sponsor': setSponsor,
  },
  seed: seedSponsorships,
}
