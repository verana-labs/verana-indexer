import { writeEntity } from '../../core/activity/write_entity'
import { canonicalJson, eventCoin, fieldOf } from '../../core/encode'
import type { ActivityItem, Fields, HandlerCtx, Json, Version } from '../../core/types'
import { messageOf, required, requiredId, requiredTime } from '../_attrs'
import { timeOf, unsetTime, wholeSecondsNs } from '../_values'
import { touchAccreditationJoin } from '../stats/touch'
import { insertEntryClosure } from './closure'
import { addChildOf } from './derived/u2_counters'
import { endMarker, isDue } from './end'
import { ACCREDITATION } from './entities'
import { armAccreditationExpiry } from './expiry'
import { roleName } from './roles'

const key = (id: number): string => String(id)

const validatorOf = (fields: Fields): number | null =>
  fields.validator_accreditation_id === null || fields.validator_accreditation_id === undefined
    ? null
    : Number(fields.validator_accreditation_id)

// Event time of the node, in whole seconds
export const nowOf = (ctx: HandlerCtx): bigint => wholeSecondsNs(requiredTime(ctx.event, 'now'))

export const eventTime = (ctx: HandlerCtx, name: string): bigint => wholeSecondsNs(requiredTime(ctx.event, name))

export const optionalEventTime = (ctx: HandlerCtx, name: string): bigint | null =>
  ctx.event.attrs[name] === undefined ? null : eventTime(ctx, name)

// A time of a decoded message, in whole seconds; unset is null
export function messageTime(value: unknown): bigint | null {
  if (unsetTime(value)) return null
  const at = timeOf(value)
  return at === null ? null : wholeSecondsNs(at)
}

export const msgValue = (ctx: HandlerCtx): unknown => messageOf(ctx.batch.msg, ctx.event).value

export const msgFees = (value: unknown, name: string): string => {
  const raw = fieldOf(value, name)
  return raw === undefined || raw === null || raw === '' ? '0' : String(raw)
}

export const msgDecimal = (value: unknown, name: string): string | null => {
  const raw = fieldOf(value, name)
  return raw === undefined || raw === null || raw === '' ? null : String(raw)
}

// The amount of a coin attribute, 0 when the event has none
export const coinAmount = (ctx: HandlerCtx, name: string): string => {
  const text = ctx.event.attrs[name]
  return text === undefined || text === '' ? '0' : eventCoin(text).amount
}

export const roleOfEvent = (ctx: HandlerCtx): string => {
  const role = roleName(required(ctx.event, 'role'))
  if (role === null) throw new RangeError(`${ctx.event.type}: role is not a role`)
  return role
}

export async function currentOf(ctx: HandlerCtx, id: number): Promise<Version> {
  const version = await ctx.store.get(ctx.trx, ACCREDITATION, id, ctx.block.height)
  if (!version) throw new Error(`${ctx.event.type}: accreditation ${id} is not indexed`)
  return version
}

export async function liveOf(ctx: HandlerCtx, id: number): Promise<Version> {
  const version = await currentOf(ctx, id)
  if (version.fields.deleted === true) throw new Error(`${ctx.event.type}: accreditation ${id} is already ended`)
  return version
}

export const idOfEvent = (ctx: HandlerCtx): number => requiredId(ctx.event, 'accreditation_id')

const encoded = (name: string, value: unknown): string => {
  const field = ACCREDITATION.fields.find((f) => f.name === name)
  return canonicalJson((value === null || value === undefined ? null : (field?.encode(value) ?? value)) as Json)
}

// Marker of an end the message itself brings about: `effective_until` already reached at the message's block
export function endInThePast(ctx: HandlerCtx, fields: Fields): Fields | null {
  if (!isDue(fields, ctx.block.timeNs)) return null
  return endMarker('EXPIRED', {
    height: ctx.block.height,
    deletedAtNs: BigInt(fields.effective_until as bigint),
    txHash: ctx.batch.txHash,
  })
}

// `swept_height` is the sweep's, never a message's
export function withoutSweep(marker: Fields): Fields {
  const { swept_height: _sweep, ...rest } = marker
  return rest
}

// Creates the entry: the item first, then the version; a VALIDATED entry with an end is armed for the expiry tick, and an
// end already reached ends it with the item
export async function createAccreditation(ctx: HandlerCtx, fields: Fields): Promise<void> {
  const id = Number(fields.id)
  await ctx.store.newEntry(ctx.trx, ACCREDITATION, key(id))
  await insertEntryClosure(ctx.trx, id, validatorOf(fields))
  touchAccreditationJoin(ctx.metrics, id)
  const marker = endInThePast(ctx, fields)
  const all = marker ? { ...fields, ...withoutSweep(marker) } : fields
  await writeEntity(ctx, ACCREDITATION, id, key(id), all)
  if (!marker) addChildOf(ctx, fields, 1)
  armAccreditationExpiry(ctx, all)
}

// Applies a change to an entry: only the fields that differ go to the item and the version, with the marker of an end set
// in the past and the hidden `adjusted`
export async function changeAccreditation(
  ctx: HandlerCtx,
  current: Version,
  patch: Fields,
  extra: Fields = {}
): Promise<ActivityItem> {
  const next: Fields = { ...current.fields, ...patch }
  const changes: Fields = {}
  for (const [name, value] of Object.entries(patch)) {
    if (encoded(name, value) !== encoded(name, current.fields[name])) changes[name] = value
  }
  const marker = endInThePast(ctx, next)
  if (marker) Object.assign(changes, withoutSweep(marker))
  Object.assign(changes, extra)
  const { item } = await writeEntity(ctx, ACCREDITATION, current.entryId, key(current.entryId), changes)
  if (marker) addChildOf(ctx, current.fields, -1)
  armAccreditationExpiry(ctx, { ...next, ...(marker ?? {}) })
  return item
}

// The entry ends at the block of a message: the item carries the whole marker
export async function endAccreditationByMessage(
  ctx: HandlerCtx,
  current: Version,
  reason: 'REVOKED' | 'SLASHED' | 'WITHDRAWN' | 'EXPIRED',
  deletedAtNs: bigint
): Promise<void> {
  const marker = withoutSweep(endMarker(reason, { height: ctx.block.height, deletedAtNs, txHash: ctx.batch.txHash }))
  await writeEntity(ctx, ACCREDITATION, current.entryId, key(current.entryId), marker)
  addChildOf(ctx, current.fields, -1)
}
