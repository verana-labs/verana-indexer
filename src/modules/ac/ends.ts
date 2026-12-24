import { writeEntity } from '../../core/activity/write_entity'
import { dispatchKey } from '../../core/apply/event_key'
import type { ActivityItem, Fields, Handler, HandlerCtx, Version } from '../../core/types'
import { requiredId } from '../_attrs'
import { storedNs } from '../_values'
import { syncRootAccreditations } from '../cs/roots'
import { applyEntryEvent } from '../td/entries'
import { addChildOf } from './derived/u2_counters'
import { expiredMarker, isDue } from './end'
import { ACCREDITATION } from './entities'
import { roleName } from './roles'
import {
  changeAccreditation,
  currentOf,
  endAccreditationByMessage,
  idOfEvent,
  liveOf,
  optionalEventTime,
  withoutSweep,
} from './values'

const MARKER_NAMES = ['deleted', 'deleted_at', 'deleted_height', 'end_reason', 'deleted_tx_hash']

const SLASH = 'ac/slash_participation_trust_deposit'

export const setEffectiveUntil: Handler = async (ctx) => {
  const current = await liveOf(ctx, idOfEvent(ctx))
  const until = optionalEventTime(ctx, 'effective_until')
  if (until === null) throw new Error('set_accreditation_effective_until: no effective_until attribute')
  await changeAccreditation(ctx, current, { effective_until: until }, { adjusted: ctx.block.timeNs })
}

// A revoke that follows the slash of its own participation in the batch ends the entry as SLASHED
function slashedInBatch(ctx: HandlerCtx, fields: Fields): boolean {
  return ctx.batch.events.some(
    (e) =>
      e.seq < ctx.event.seq &&
      dispatchKey(e) === SLASH &&
      Number(e.attrs.vs_id) === Number(fields.vs_id) &&
      Number(e.attrs.schema_id) === Number(fields.schema_id) &&
      roleName(e.attrs.role) === fields.role
  )
}

export const revokeAccreditation: Handler = async (ctx) => {
  const current = await liveOf(ctx, idOfEvent(ctx))
  await endAccreditationByMessage(
    ctx,
    current,
    slashedInBatch(ctx, current.fields) ? 'SLASHED' : 'REVOKED',
    ctx.block.timeNs
  )
  await applyEntryEvent(ctx)
  await syncRootAccreditations(ctx)
}

// The item shows the end as a change from a live entry, whatever wrote the marker before
function asChangeFromLive(item: ActivityItem): void {
  for (const name of Object.keys(item.changes)) {
    if (name === 'deleted') item.previous[name] = false
    else if (name === 'swept_height' || MARKER_NAMES.includes(name)) item.previous[name] = null
  }
}

// A later sweep event after a skipped sweep leaves the marker alone
async function wasSkipped(ctx: HandlerCtx, id: number): Promise<boolean> {
  const row = await ctx
    .trx('activity_items')
    .where({ entity_type: 'ACCREDITATION', entity_key: String(id), event_type: 'expire_accreditation_skipped' })
    .first('id')
  return row !== undefined
}

function dueOrThrow(ctx: HandlerCtx, current: Version): bigint {
  if (!isDue(current.fields, ctx.block.timeNs))
    throw new Error(`${ctx.event.type}: accreditation ${current.entryId} is not due`)
  return storedNs(current.fields.effective_until) as bigint
}

// The marker of an entry the sweep ends, or the one the tick or a message wrote earlier
function markerOf(ctx: HandlerCtx, current: Version): Fields {
  if (current.fields.deleted !== true) return withoutSweep(expiredMarker(dueOrThrow(ctx, current), ctx.block.height))
  const marker: Fields = {}
  for (const name of MARKER_NAMES) marker[name] = current.fields[name]
  return marker
}

// The sweep took the entry: writes the end if the tick has not yet, else the item adds `swept_height`
export const expireAccreditation: Handler = async (ctx) => {
  const id = idOfEvent(ctx)
  const current = await currentOf(ctx, id)
  const ended = current.fields.deleted === true
  const byMessage = ended && current.fields.deleted_tx_hash !== null
  let changes: Fields
  if (byMessage) changes = { swept_height: ctx.block.height }
  else if (ended && current.fields.swept_height === null && (await wasSkipped(ctx, id))) changes = {}
  else changes = { ...markerOf(ctx, current), swept_height: ctx.block.height }
  const { item } = await writeEntity(ctx, ACCREDITATION, id, String(id), changes)
  if (!ended) addChildOf(ctx, current.fields, -1)
  if (!byMessage && 'end_reason' in changes) asChangeFromLive(item)
  await applyEntryEvent(ctx)
  await syncRootAccreditations(ctx)
}

// The skipped sweep leaves the entry stored and ended, `swept_height` null for good
export const expireAccreditationSkipped: Handler = async (ctx) => {
  const id = requiredId(ctx.event, 'accreditation_id')
  const current = await currentOf(ctx, id)
  const changes: Fields = { ...markerOf(ctx, current), swept_height: null }
  const { item } = await writeEntity(ctx, ACCREDITATION, id, String(id), changes)
  if (current.fields.deleted !== true) addChildOf(ctx, current.fields, -1)
  asChangeFromLive(item)
}
