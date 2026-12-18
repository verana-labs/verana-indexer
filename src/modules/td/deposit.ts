import { dispatchKey } from '../../core/apply/event_key'
import { canonicalJson } from '../../core/encode'
import type { ActivityItem, Batch, BlockCtx, ChainEvent, Fields, HandlerCtx, Json, MsgHookCtx } from '../../core/types'
import { addParticipationTu } from '../_stats/walk'
import { addParticipationCount } from '../ac/derived/u2_counters'
import { roleName } from '../ac/roles'
import { ended } from '../de/values'
import { scaledOf } from './decimal'
import {
  emptyDepositFields,
  PARTICIPATION_TRUST_DEPOSIT,
  type ParticipationRef,
  participationKey,
} from './participation'

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'block'>

// The deposit row a change applies to; a `created` row has no version yet and `fields` is the zero state
export interface DepositSlot {
  entryId: number
  key: string
  fields: Fields
  created: boolean
}

// The participation an event of the batch changes, null when it changes none
export type ParticipationOf = (event: ChainEvent) => ParticipationRef | null

const ofAttrs =
  (role?: string): ParticipationOf =>
  (e) => {
    const vsId = Number(e.attrs.vs_id)
    const schemaId = Number(e.attrs.schema_id)
    const name = role ?? roleName(e.attrs.role)
    if (!Number.isSafeInteger(vsId) || !Number.isSafeInteger(schemaId) || vsId <= 0 || schemaId <= 0 || !name)
      return null
    return { vsId, schemaId, role: name }
  }

// Events that change a participation, by `<module>/<type>`
export const PARTICIPATION_EVENTS: Record<string, ParticipationOf> = {
  'ac/start_onboarding': ofAttrs(),
  'ac/create_root_accreditation': ofAttrs('ECOSYSTEM'),
  'ac/self_create_accreditation': ofAttrs(),
  'ac/revoke_accreditation': ofAttrs(),
  'ac/withdraw_onboarding_request': (e) => (e.attrs.outcome === 'deleted' ? ofAttrs()(e) : null),
  'ac/expire_accreditation': ofAttrs(),
  'td/mint_trust_units': ofAttrs(),
  'ac/set_participation_exclusion': ofAttrs(),
  'ac/slash_participation_trust_deposit': ofAttrs(),
  'td/repay_slash': ofAttrs(),
}

export function participationOfEvent(event: ChainEvent): ParticipationRef | null {
  return PARTICIPATION_EVENTS[dispatchKey(event)]?.(event) ?? null
}

interface BatchIndex {
  events: ChainEvent[]
  length: number
  // position of the first event with a sequence number
  at: Map<number, number>
  // position of the last event that changes a participation, by its key
  last: Map<string, number>
}

const indexes = new WeakMap<Batch, BatchIndex>()

function indexOf(batch: Batch): BatchIndex {
  const known = indexes.get(batch)
  if (known && known.events === batch.events && known.length === batch.events.length) return known
  const index: BatchIndex = { events: batch.events, length: batch.events.length, at: new Map(), last: new Map() }
  batch.events.forEach((e, i) => {
    if (!index.at.has(e.seq)) index.at.set(e.seq, i)
    const ref = participationOfEvent(e)
    if (ref !== null) index.last.set(participationKey(ref), i)
  })
  indexes.set(batch, index)
  return index
}

// The event is the last of its batch that changes the participation; a message hook runs after the events and is last
export function isLastChangingEvent(
  ctx: Pick<HandlerCtx | MsgHookCtx, 'batch' | 'event'>,
  ref: ParticipationRef
): boolean {
  if (ctx.event === null) return true
  const index = indexOf(ctx.batch)
  const at = index.at.get(ctx.event.seq)
  return at === undefined || at >= (index.last.get(participationKey(ref)) ?? -1)
}

const ZERO = /^-?0*(\.0*)?$/

export const isZeroDecimal = (value: unknown): boolean =>
  value === null || value === undefined || ZERO.test(String(value))

// No entries, units, cost, unrepaid slash, slash or exclusion; `unrepaid_fiat` is not part of it
export function isEmptyDeposit(fields: Fields): boolean {
  const ids = fields.accreditation_ids
  return (
    Array.isArray(ids) &&
    ids.length === 0 &&
    isZeroDecimal(fields.tu) &&
    isZeroDecimal(fields.fiat_cost) &&
    isZeroDecimal(fields.unrepaid_slash) &&
    Number(fields.slash_count ?? 0) === 0 &&
    fields.excluded !== true
  )
}

// The EMPTIED marker when the event is the last of its batch that changes the participation and the state is empty
export function testEmptinessAfterBatch(
  ctx: Pick<HandlerCtx | MsgHookCtx, 'block' | 'batch' | 'event'>,
  ref: ParticipationRef,
  state: Fields
): Fields | null {
  return isLastChangingEvent(ctx, ref) && isEmptyDeposit(state) ? ended(ctx, 'EMPTIED') : null
}

// The live deposit of a participation at the block, null when it has none
export async function liveDeposit(ctx: StoreCtx, ref: ParticipationRef): Promise<DepositSlot | null> {
  const key = participationKey(ref)
  const entryId = await ctx.store.liveKey(ctx.trx, PARTICIPATION_TRUST_DEPOSIT, key)
  if (entryId === null) return null
  const version = await ctx.store.get(ctx.trx, PARTICIPATION_TRUST_DEPOSIT, entryId, ctx.block.height)
  return version ? { entryId, key, fields: version.fields, created: false } : null
}

// The live deposit of a participation, or a new row for it; asking twice before the first change gives the same row
export async function ensureLiveDeposit(ctx: StoreCtx, ref: ParticipationRef): Promise<DepositSlot> {
  const live = await liveDeposit(ctx, ref)
  if (live) return live
  const key = participationKey(ref)
  const allocated = await ctx.store.liveKey(ctx.trx, PARTICIPATION_TRUST_DEPOSIT, key)
  const entryId = allocated ?? (await ctx.store.newEntry(ctx.trx, PARTICIPATION_TRUST_DEPOSIT, key))
  return { entryId, key, fields: emptyDepositFields(ref), created: true }
}

export interface DepositChangeOptions {
  // write the item (default true)
  item?: boolean
}

export interface DepositChange {
  entryId: number
  key: string
  // the state after the change, the marker included when it emptied the deposit
  fields: Fields
  created: boolean
  emptied: boolean
  item: ActivityItem | null
}

const encoded = (name: string, value: unknown): string => {
  const field = PARTICIPATION_TRUST_DEPOSIT.fields.find((f) => f.name === name)
  return canonicalJson((value === null || value === undefined ? null : (field?.encode(value) ?? value)) as Json)
}

// The item first (it reads `previous`), then the version; the item has the changed fields, all of a new row, and the
// marker of an emptied deposit
export async function applyDepositChange(
  ctx: HandlerCtx | MsgHookCtx,
  slot: DepositSlot,
  patch: Fields,
  options: DepositChangeOptions = {}
): Promise<DepositChange> {
  const after: Fields = { ...slot.fields, ...patch }
  const ref = { vsId: Number(after.vs_id), schemaId: Number(after.schema_id), role: String(after.role) }
  const marker = testEmptinessAfterBatch(ctx, ref, after)
  const changes: Fields = {}
  const names = slot.created ? Object.keys(after) : Object.keys(patch)
  for (const name of names) {
    if (slot.created || encoded(name, patch[name]) !== encoded(name, slot.fields[name])) changes[name] = after[name]
  }
  if (marker) Object.assign(changes, marker)
  const item =
    options.item === false
      ? null
      : await ctx.items.emit(ctx, PARTICIPATION_TRUST_DEPOSIT, slot.entryId, slot.key, changes)
  await ctx.store.write(ctx.trx, PARTICIPATION_TRUST_DEPOSIT, slot.entryId, ctx.block.height, {
    ...(slot.created ? after : patch),
    ...(marker ?? {}),
  })
  await addParticipationTu(ctx, ref, scaledOf(after.tu) - scaledOf(slot.fields.tu))
  if (slot.created) await addParticipationCount(ctx, ref, 1)
  if (marker) await addParticipationCount(ctx, ref, -1)
  return {
    entryId: slot.entryId,
    key: slot.key,
    fields: { ...after, ...(marker ?? {}) },
    created: slot.created,
    emptied: marker !== null,
    item,
  }
}
