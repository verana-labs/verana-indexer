import { GROUP_MSG_TYPES } from '../../core/batch/group_types'
import { AUTHZ_EXEC, attrOf, msgField } from '../../core/batch/msg_fields'
import { encodeTimeNs } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import type { Batch, BlockCtx, ChainEvent, DecodedMsg, HandlerCtx } from '../../core/types'
import type { Env } from './data'

export const envOf = (ctx: BlockCtx): Env => ({
  trx: ctx.trx,
  store: ctx.store,
  height: ctx.block.height,
  timeNs: ctx.block.timeNs,
})

// Messages of a batch, authz wrappers opened
export function flatten(msg: DecodedMsg | null): DecodedMsg[] {
  if (msg === null) return []
  if (msg.typeUrl === AUTHZ_EXEC) return (msg.inner ?? []).flatMap(flatten)
  return [msg]
}

export const isType = (msg: DecodedMsg | null, typeUrl: string): msg is DecodedMsg => msg?.typeUrl === typeUrl

// The corporation id a create batch gives, from its closing event
export function createdCorporation(batch: Batch): number | null {
  const ev = batch.events.find((e) => e.type === 'create_corporation')
  const id = ev ? attrOf(ev, 'corporation_id') : null
  return id === null ? null : Number(id)
}

// A group or policy event of a batch that anchors a corporation; the others are not surfaced
export const anchors = (batch: Batch): boolean => createdCorporation(batch) !== null

export interface Member {
  address: string
  weight: string
  metadata: string
}

export function membersOf(msg: DecodedMsg | null, field: string): Member[] {
  const list = msg ? fieldOf(msg.value, field) : undefined
  if (!Array.isArray(list)) return []
  return list.map((m) => ({
    address: String(fieldOf(m, 'address') ?? '').toLowerCase(),
    weight: String(fieldOf(m, 'weight') ?? '0'),
    metadata: String(fieldOf(m, 'metadata') ?? ''),
  }))
}

export const proposalIdOf = (ev: ChainEvent): number | null => {
  const id = attrOf(ev, 'proposal_id')
  return id === null ? null : Number(id)
}

// The event's position among the events of its type for one proposal that precede it in the batch
export function precedingOfType(ctx: HandlerCtx, type: string, proposalId: number): number {
  return ctx.batch.events.filter((e) => e.type === type && e.seq < ctx.event.seq && proposalIdOf(e) === proposalId)
    .length
}

export const groupMsg = GROUP_MSG_TYPES

export const timeText = (ns: bigint): string => encodeTimeNs(ns, 'sub')

export const policyAddressOf = (msg: DecodedMsg): string => (msgField(msg, 'group_policy_address') ?? '').toLowerCase()

// Counts an event the module does not surface
export async function dropped(ctx: HandlerCtx): Promise<void> {
  const height = String(ctx.block.height)
  await ctx.trx.raw(
    `INSERT INTO event_skips (event_module, event_type, kind, count, first_height, last_height)
     VALUES ('group', ?, 'OTHER', 1, ?, ?)
     ON CONFLICT (event_module, event_type, kind) DO UPDATE SET
       count = event_skips.count + 1,
       first_height = LEAST(event_skips.first_height, EXCLUDED.first_height),
       last_height = GREATEST(event_skips.last_height, EXCLUDED.last_height)`,
    [ctx.event.type, height, height]
  )
}
