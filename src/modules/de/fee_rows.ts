import { writeEntity } from '../../core/activity/write_entity'
import { tableNames } from '../../core/store/entity_table'
import type { BlockCtx, HandlerCtx, Version } from '../../core/types'
import { messageOf, required, requiredId } from '../_attrs'
import { FEE_GRANT, type FeeGrantKind } from './entities'
import { closingOf, eventTerms, type FeeTerms, termsFields } from './fee_terms'
import { canonicalAccount, compositeOf, ended } from './values'

interface Live {
  entryId: number
  version: Version
}

async function liveRow(ctx: BlockCtx, key: string): Promise<Live | null> {
  const entryId = await ctx.store.liveKey(ctx.trx, FEE_GRANT, key)
  if (entryId === null) return null
  const version = await ctx.store.get(ctx.trx, FEE_GRANT, entryId, ctx.block.height)
  return version === null ? null : { entryId, version }
}

// A row replaced by a new one under its key: the old one ends without an item of its own
async function replace(ctx: HandlerCtx, live: Live): Promise<void> {
  await ctx.store.write(ctx.trx, FEE_GRANT, live.entryId, ctx.block.height, ended(ctx, 'REPLACED'))
}

async function start(ctx: HandlerCtx, grantor: number, grantee: string, terms: FeeTerms): Promise<void> {
  const key = compositeOf(grantor, grantee)
  const entryId = await ctx.store.newEntry(ctx.trx, FEE_GRANT, key)
  await writeEntity(ctx, FEE_GRANT, entryId, key, {
    ...termsFields(grantor, grantee, terms),
    granted_at: ctx.block.timeNs,
    granted_height: ctx.block.height,
  })
}

// grant_fee_allowance: a new row, replacing the live row of the key
export async function grantFeeAllowance(ctx: HandlerCtx): Promise<void> {
  const { event } = ctx
  const grantor = requiredId(event, 'grantor_corporation_id')
  const grantee = canonicalAccount(required(event, 'grantee'))
  const live = await liveRow(ctx, compositeOf(grantor, grantee))
  const closing = closingOf(ctx.batch.events, event)
  const kind: FeeGrantKind = (live?.version.fields.kind as FeeGrantKind | undefined) ?? closing.kind ?? 'VS_ACCOUNT'
  const delegateMsg =
    kind === 'DELEGATE' && closing.event?.type === 'grant_delegate_authorization'
      ? messageOf(ctx.batch.msg, closing.event)
      : null
  const terms = eventTerms(event, kind, ctx.block.timeNs, delegateMsg)
  if (live) await replace(ctx, live)
  await start(ctx, grantor, grantee, terms)
}

// The newest row of the key, live or ended
async function lastKind(ctx: HandlerCtx, key: string): Promise<unknown> {
  const row = (await ctx
    .trx(tableNames(FEE_GRANT).keys)
    .where({ key })
    .orderBy('entry_id', 'desc')
    .first('entry_id')) as { entry_id: string } | undefined
  if (!row) return null
  const version = await ctx.store.get(ctx.trx, FEE_GRANT, Number(row.entry_id), ctx.block.height)
  return version?.fields.kind ?? null
}

// The node also emits it for an expired entry that lost its slot to a sponsorship, which revoke_sponsorship ends
export async function revokeFeeAllowance(ctx: HandlerCtx): Promise<void> {
  const grantor = requiredId(ctx.event, 'grantor_corporation_id')
  const grantee = canonicalAccount(required(ctx.event, 'grantee'))
  const key = compositeOf(grantor, grantee)
  if ((await lastKind(ctx, key)) === 'SPONSORSHIP') return
  const live = await liveRow(ctx, key)
  if (live === null) throw new Error(`revoke_fee_allowance: no live fee grant ${key}`)
  await writeEntity(ctx, FEE_GRANT, live.entryId, key, ended(ctx, 'REVOKED'))
}
