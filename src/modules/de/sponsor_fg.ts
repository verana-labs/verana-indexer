import { writeEntity } from '../../core/activity/write_entity'
import type { BlockCtx, HandlerCtx } from '../../core/types'
import { CORPORATION } from '../co/entities'
import { TD_PARAMS_ENTITY } from '../td/params'
import { FEE_GRANT } from './entities'
import { changedFields, feeGrantTerms, type SponsorTerms } from './sponsor_terms'
import { compositeOf, ended, tryCanonicalAccount } from './values'

// `policy_address` of a corporation as of the block, lower case; a corporation the indexer lacks halts it
async function policyOf(ctx: HandlerCtx, id: string): Promise<string> {
  const corporation = await ctx.store.get(ctx.trx, CORPORATION, Number(id), ctx.block.height)
  const policy = corporation?.fields.policy_address
  if (typeof policy !== 'string') throw new Error(`${ctx.event.type}: corporation ${id} is not indexed`)
  return tryCanonicalAccount(policy) ?? policy.toLowerCase()
}

// td `max_gas_per_msg_type` urls in force at the block, in the order of the parameter
export async function networkUrls(ctx: BlockCtx): Promise<string[]> {
  const entry = await ctx.store.liveKey(ctx.trx, TD_PARAMS_ENTITY, 'td')
  const params = entry === null ? null : await ctx.store.get(ctx.trx, TD_PARAMS_ENTITY, entry, ctx.block.height)
  const list = params?.fields.max_gas_per_msg_type
  return Array.isArray(list) ? list.map((e) => String((e as { msg_type_url: string }).msg_type_url)) : []
}

// The fee grant of a sponsorship that covers fees: a new row, or the live one updated in place
export async function grantSponsorshipFeeGrant(
  ctx: HandlerCtx,
  sponsor: string,
  sponsored: string,
  terms: SponsorTerms
): Promise<void> {
  const grantee = await policyOf(ctx, sponsored)
  const key = compositeOf(sponsor, grantee)
  const urls = await networkUrls(ctx)
  const own = { allowed_msg_type_urls: urls, ...feeGrantTerms(terms) }
  const live = await ctx.store.liveKey(ctx.trx, FEE_GRANT, key)
  if (live !== null) {
    const current = await ctx.store.get(ctx.trx, FEE_GRANT, live, ctx.block.height)
    if (current?.fields.kind === 'SPONSORSHIP') {
      const changes = changedFields(FEE_GRANT, current.fields, own)
      await ctx.items.emit(ctx, FEE_GRANT, live, key, changes)
      await ctx.store.write(ctx.trx, FEE_GRANT, live, ctx.block.height, changes)
      return
    }
    await ctx.store.write(ctx.trx, FEE_GRANT, live, ctx.block.height, ended(ctx, 'REPLACED'))
  }
  const entry = await ctx.store.newEntry(ctx.trx, FEE_GRANT, key)
  await writeEntity(ctx, FEE_GRANT, entry, key, {
    kind: 'SPONSORSHIP',
    grantor_corporation_id: sponsor,
    grantee,
    msg_types: [],
    ...own,
    granted_at: ctx.block.timeNs,
    granted_height: ctx.block.height,
  })
}

// A revoked sponsorship ends its fee grant; a live row of another kind in the slot is not its own
export async function revokeSponsorshipFeeGrant(ctx: HandlerCtx, sponsor: string, sponsored: string): Promise<void> {
  const grantee = await policyOf(ctx, sponsored)
  const key = compositeOf(sponsor, grantee)
  const live = await ctx.store.liveKey(ctx.trx, FEE_GRANT, key)
  if (live === null) return
  const current = await ctx.store.get(ctx.trx, FEE_GRANT, live, ctx.block.height)
  if (current?.fields.kind !== 'SPONSORSHIP') return
  await writeEntity(ctx, FEE_GRANT, live, key, ended(ctx, 'REVOKED'))
}
