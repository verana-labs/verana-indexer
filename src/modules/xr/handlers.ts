import { writeEntity } from '../../core/activity/write_entity'
import { msgField } from '../../core/batch/msg_fields'
import { parseTimeNs } from '../../core/decode/time'
import { fieldOf } from '../../core/encode'
import type { BlockCtx, DecodedMsg, Fields, Handler, HandlerCtx } from '../../core/types'
import { messageOf, required } from '../_attrs'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from './entities'
import { registerExpiry } from './expiry'
import { assetTypeOf, authKey, flagsOf, secondsOf, timeOfSeconds } from './values'

function rateOf(msg: DecodedMsg, ctx: HandlerCtx): string {
  const rate = msgField(msg, 'rate')
  if (rate === null) throw new Error(`${ctx.event.type}: the message has no rate`)
  return rate
}

// Creation by a council proposal; the pair, rate, scale and duration are in the message only
export const createExchangeRate: Handler = async (ctx) => {
  const msg = messageOf(ctx.batch.msg, ctx.event)
  const id = required(ctx.event, 'xr_id')
  const expires = parseTimeNs(required(ctx.event, 'expires'))
  const fields: Fields = {
    id,
    base_asset_type: assetTypeOf(fieldOf(msg.value, 'base_asset_type')),
    base_asset: msgField(msg, 'base_asset') ?? '',
    quote_asset_type: assetTypeOf(fieldOf(msg.value, 'quote_asset_type')),
    quote_asset: msgField(msg, 'quote_asset') ?? '',
    rate: rateOf(msg, ctx),
    rate_scale: Number(msgField(msg, 'rate_scale') ?? 0),
    anchor_rate: rateOf(msg, ctx),
    anchor_epoch: required(ctx.event, 'anchor_epoch'),
    validity_duration: secondsOf(fieldOf(msg.value, 'validity_duration')),
    expires,
    state: false,
    updated: parseTimeNs(required(ctx.event, 'updated')),
    last_feeder: null,
    created_at: ctx.block.timeNs,
    created_height: ctx.block.height,
    expired_marked_for: null,
  }
  await ctx.store.newEntry(ctx.trx, EXCHANGE_RATE, id)
  await writeEntity(ctx, EXCHANGE_RATE, Number(id), id, fields)
  registerExpiry(ctx, expires)
}

async function currentRate(ctx: HandlerCtx, id: string) {
  const current = await ctx.store.get(ctx.trx, EXCHANGE_RATE, Number(id), ctx.block.height)
  if (!current) throw new Error(`${ctx.event.type}: exchange rate ${id} is not indexed`)
  return current.fields as {
    state: boolean
    expires: bigint
    rate: string
    rate_scale: number
    anchor_rate: string | null
    anchor_epoch: string | null
  }
}

// The feeder's update: the rate and the feeder from the message, `updated` and `expires` from the event
export const updateExchangeRate: Handler = async (ctx) => {
  const msg = messageOf(ctx.batch.msg, ctx.event)
  const id = required(ctx.event, 'xr_id')
  const signer = msgField(msg, 'signer')
  if (signer === null) throw new Error('update_exchange_rate: the message has no signer')
  const feeder = signer.toLowerCase()
  const before = await currentRate(ctx, id)
  const expires = parseTimeNs(required(ctx.event, 'expires'))
  const fields: Fields = {
    rate: rateOf(msg, ctx),
    updated: parseTimeNs(required(ctx.event, 'updated')),
    expires,
    last_feeder: feeder,
  }
  // the anchor is in the item only when it moves
  const anchor: Fields = {}
  for (const name of ['anchor_rate', 'anchor_epoch'] as const) {
    const value = required(ctx.event, name)
    if (value !== before[name]) anchor[name] = value
  }
  const flags = flagsOf(before, { state: before.state, expires }, ctx.block.timeNs)
  const item = await ctx.items.emit(ctx, EXCHANGE_RATE, Number(id), id, {
    ...fields,
    ...anchor,
    ...flags.changes,
  })
  Object.assign(item.previous, flags.previous)
  await ctx.store.write(ctx.trx, EXCHANGE_RATE, Number(id), ctx.block.height, { ...fields, ...anchor })
  registerExpiry(ctx, expires)

  const row = await ctx.store.liveKey(ctx.trx, EXCHANGE_RATE_AUTHORIZATION, authKey(id, feeder))
  if (row !== null) {
    await ctx.store.write(ctx.trx, EXCHANGE_RATE_AUTHORIZATION, row, ctx.block.height, {
      last_update_at: ctx.block.timeNs,
      last_update_height: ctx.block.height,
    })
  }
}

// A new scale for the rate and its anchor, all from the event; `updated` and `expires` stay
export const rescaleExchangeRate: Handler = async (ctx) => {
  const id = required(ctx.event, 'xr_id')
  const before = await currentRate(ctx, id)
  const next = {
    rate_scale: Number(required(ctx.event, 'rate_scale')),
    rate: required(ctx.event, 'rate'),
    anchor_rate: required(ctx.event, 'anchor_rate'),
  }
  const changes: Fields = {}
  for (const [name, value] of Object.entries(next)) {
    if (value !== before[name as keyof typeof next]) changes[name] = value
  }
  await writeEntity(ctx, EXCHANGE_RATE, Number(id), id, changes)
}

export const setExchangeRateState: Handler = async (ctx) => {
  const msg = messageOf(ctx.batch.msg, ctx.event)
  const id = required(ctx.event, 'xr_id')
  const before = await currentRate(ctx, id)
  const state = fieldOf(msg.value, 'state') === true
  const flags = flagsOf(before, { state, expires: before.expires }, ctx.block.timeNs)
  const usable = flags.changes.usable === undefined ? {} : { usable: flags.changes.usable }
  const item = await ctx.items.emit(ctx, EXCHANGE_RATE, Number(id), id, { state, ...usable })
  if (flags.previous.usable !== undefined) item.previous.usable = flags.previous.usable as boolean
  await ctx.store.write(ctx.trx, EXCHANGE_RATE, Number(id), ctx.block.height, { state })
}

// The fields that end a row
const ended = (ctx: BlockCtx, reason: string, txHash: string | null): Fields => ({
  deleted: true,
  deleted_at: ctx.block.timeNs,
  deleted_height: ctx.block.height,
  end_reason: reason,
  deleted_tx_hash: txHash,
})

// A grant over a live row ends it (REPLACED) and starts a new row under the key
export const grantExchangeRateAuthorization: Handler = async (ctx) => {
  const msg = messageOf(ctx.batch.msg, ctx.event)
  const xrId = required(ctx.event, 'xr_id')
  const feeder = required(ctx.event, 'feeder').toLowerCase()
  const key = authKey(xrId, feeder)
  const live = await ctx.store.liveKey(ctx.trx, EXCHANGE_RATE_AUTHORIZATION, key)
  if (live !== null) {
    await ctx.store.write(
      ctx.trx,
      EXCHANGE_RATE_AUTHORIZATION,
      live,
      ctx.block.height,
      ended(ctx, 'REPLACED', ctx.batch.txHash)
    )
  }
  const row = await ctx.store.newEntry(ctx.trx, EXCHANGE_RATE_AUTHORIZATION, key)
  const fields: Fields = {
    xr_id: xrId,
    feeder,
    expiration: timeOfSeconds(msgField(msg, 'expiration')),
    min_interval: secondsOf(fieldOf(msg.value, 'min_interval')),
    max_deviation_bps: Number(msgField(msg, 'max_deviation_bps') ?? 0),
    granted_at: ctx.block.timeNs,
    granted_height: ctx.block.height,
    last_update_at: null,
    last_update_height: null,
  }
  await writeEntity(ctx, EXCHANGE_RATE_AUTHORIZATION, row, key, fields)
}

export const revokeExchangeRateAuthorization: Handler = async (ctx) => {
  const xrId = required(ctx.event, 'xr_id')
  const feeder = required(ctx.event, 'feeder').toLowerCase()
  const key = authKey(xrId, feeder)
  const live = await ctx.store.liveKey(ctx.trx, EXCHANGE_RATE_AUTHORIZATION, key)
  if (live === null) throw new Error(`revoke_exchange_rate_authorization: no live authorization ${key}`)
  await writeEntity(ctx, EXCHANGE_RATE_AUTHORIZATION, live, key, ended(ctx, 'REVOKED', ctx.batch.txHash))
}
