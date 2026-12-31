import type { ActivityItem, BlockCtx, HandlerCtx } from '../../core/types'
import { asNumber } from '../_values'
import { CREDENTIAL_SCHEMA } from '../cs/entities'
import { VERIFIABLE_SERVICE } from '../vs/entities'
import type { ParticipationRef } from './participation'
import { insertSanction, SANCTION_KIND_OF_EVENT, type SanctionInput } from './sanction_rows'

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'block'>

// The ecosystem a schema belongs to
export async function ecosystemOfSchema(ctx: StoreCtx, schemaId: number): Promise<number> {
  const schema = await ctx.store.get(ctx.trx, CREDENTIAL_SCHEMA, schemaId, ctx.block.height)
  const id = asNumber(schema?.fields.ecosystem_id)
  if (id === null) throw new Error(`schema ${schemaId} is not indexed`)
  return id
}

// The corporation that owns a service entry
export async function ownerOfEntry(ctx: StoreCtx, vsId: number): Promise<number> {
  const entry = await ctx.store.get(ctx.trx, VERIFIABLE_SERVICE, vsId, ctx.block.height)
  const id = asNumber(entry?.fields.corporation_id)
  if (id === null) throw new Error(`service entry ${vsId} is not indexed`)
  return id
}

const percentOf = (item: ActivityItem): string | null => {
  const message = item.message as { percent?: unknown } | null
  return message && typeof message.percent === 'string' ? message.percent : null
}

export type SanctionExtra = Pick<
  SanctionInput,
  | 'corporationId'
  | 'ptdEntryId'
  | 'exclude'
  | 'excluded'
  | 'tuAmount'
  | 'slashedFiat'
  | 'debtTu'
  | 'debtFiat'
  | 'repayAmount'
  | 'fundingAccount'
> & { participation?: ParticipationRef }

// One row for the slash, exclusion or repay event: the batch fields come from the first item the event wrote, which is
// the message the batch carries. The ecosystem is that of the participation's schema.
export async function recordSanction(ctx: HandlerCtx, item: ActivityItem, extra: SanctionExtra): Promise<number> {
  const kind = SANCTION_KIND_OF_EVENT[`${ctx.event.module}/${ctx.event.type}`]
  if (!kind) throw new Error(`${ctx.event.type} is not a sanction event`)
  const { participation, ...rest } = extra
  const attrs = ctx.event.attrs
  return insertSanction(ctx.trx, {
    kind,
    origin: item.origin,
    height: ctx.block.height,
    timeNs: ctx.block.timeNs,
    txHash: item.txHash,
    msgIndex: item.msgIndex,
    proposalId: item.proposalId,
    msg: item.msg,
    msgTypeUrl: item.msgTypeUrl,
    msgType: item.msgType,
    signer: item.signer,
    actingCorporationId: item.corporationId === null ? null : Number(item.corporationId),
    vsId: participation?.vsId ?? null,
    schemaId: participation?.schemaId ?? null,
    role: participation?.role ?? null,
    ecosystemId: participation ? await ecosystemOfSchema(ctx, participation.schemaId) : null,
    percent: kind === 'NETWORK_SLASH' || kind === 'ECOSYSTEM_SLASH' ? percentOf(item) : null,
    barChange: attrs.bar_change ?? null,
    ...rest,
  })
}
