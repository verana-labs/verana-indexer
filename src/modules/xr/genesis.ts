import { sameState } from '../../core/genesis/seed'
import { type Fields, type SeedCtx, type SeedRecord, toNs, toRowNumber, type Version } from '../../core/types'
import { type Json, text } from '../_values'
import { listIn } from '../co/seed'
import {
  EXCHANGE_RATE,
  EXCHANGE_RATE_AUTHORIZATION,
  EXCHANGE_RATE_AUTHORIZATION_TYPE,
  EXCHANGE_RATE_TYPE,
} from './entities'
import { markAtSeed } from './expiry'
import { seedXrParams } from './params'
import { assetTypeOf, authKey, secondsOf, timeOfSeconds } from './values'

const CHUNK = 2000

// An authorization as the genesis states it; `min_interval` absent is 0
function authFields(a: Json, ctx: SeedCtx): Fields {
  return {
    xr_id: text(a.xr_id),
    feeder: text(a.feeder).toLowerCase(),
    expiration: timeOfSeconds(a.expiration),
    min_interval: secondsOf(a.min_interval),
    max_deviation_bps: Number(a.max_deviation_bps ?? 0),
    granted_at: ctx.genesis.genesisTimeNs,
    granted_height: ctx.genesis.initialHeight,
    last_update_at: null,
    last_update_height: null,
  }
}

// Rates keep their feeder, creation and what the indexer already knows of them across a restart; `expires` and
// `updated` are cut to whole seconds, as the node stores them
function rateFields(r: Json, before: Version | null, ctx: SeedCtx): Fields {
  const expires = timeOfSeconds(r.expires)
  return {
    id: text(r.id),
    base_asset_type: assetTypeOf(r.base_asset_type),
    base_asset: text(r.base_asset),
    quote_asset_type: assetTypeOf(r.quote_asset_type),
    quote_asset: text(r.quote_asset),
    rate: text(r.rate),
    rate_scale: Number(r.rate_scale ?? 0),
    anchor_rate: r.anchor_rate === undefined ? null : text(r.anchor_rate),
    anchor_epoch: r.anchor_epoch === undefined ? null : text(r.anchor_epoch),
    validity_duration: secondsOf(r.validity_duration),
    expires,
    state: r.state === true,
    updated: timeOfSeconds(r.updated),
    last_feeder: (before?.fields.last_feeder as string | null | undefined) ?? null,
    created_at: (before?.fields.created_at as bigint | undefined) ?? ctx.genesis.genesisTimeNs,
    created_height: (before?.fields.created_height as bigint | undefined) ?? ctx.genesis.initialHeight,
    expired_marked_for: markAtSeed(expires, ctx.genesis.genesisTimeNs),
  }
}

// Genesis `xr`: the params, `exchange_rates[]` and `exchange_rate_authorizations[]`
export async function seedXr(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const rates: SeedRecord[] = []
  const exported = listIn(appState, 'xr', 'exchange_rates')
  for (let at = 0; at < exported.length; at += CHUNK) {
    const chunk = exported.slice(at, at + CHUNK)
    const held =
      ctx.genesis.initialHeight <= 1
        ? new Map<number, Version>()
        : await ctx.store.getMany(
            ctx.trx,
            EXCHANGE_RATE,
            chunk.map((r) => Number(r.id)),
            ctx.genesis.initialHeight - 1
          )
    for (const r of chunk)
      rates.push({
        entityType: EXCHANGE_RATE_TYPE,
        key: text(r.id),
        fields: rateFields(r, held.get(Number(r.id)) ?? null, ctx),
      })
  }
  const auths = listIn(appState, 'xr', 'exchange_rate_authorizations').map((a) => ({
    entityType: EXCHANGE_RATE_AUTHORIZATION_TYPE,
    key: authKey(text(a.xr_id), text(a.feeder).toLowerCase()),
    fields: authFields(a, ctx),
  }))
  return [...seedXrParams(appState), ...rates, ...auths]
}

// Before the GENESIS items. A restart ends a live authorization the export changes (REPLACED), so that the compare
// starts a new row, refuses an export that lacks a rate the indexer holds (rates are never deleted) and marks every
// live rate already expired at the genesis time, changed or not, so that none gets an expiry item.
export async function seedXrRows(appState: unknown, ctx: SeedCtx): Promise<void> {
  const { trx, genesis, store } = ctx
  const exported = new Set(listIn(appState, 'xr', 'exchange_rates').map((r) => text(r.id)))
  const missing = (await trx('exchange_rate_v').whereNull('valid_to').select('entry_id')) as { entry_id: string }[]
  const lost = missing.map((r) => String(r.entry_id)).filter((id) => !exported.has(id))
  if (lost.length > 0) throw new Error(`the genesis lacks exchange rates the index holds: ${lost.join(', ')}`)

  const reached = (await trx('exchange_rate_v')
    .whereNull('valid_to')
    .where('expires', '<=', genesis.genesisTimeNs.toString())
    .whereRaw('(expired_marked_for IS NULL OR expired_marked_for <> expires)')
    .select('entry_id', 'expires')) as { entry_id: string; expires: string }[]
  for (const r of reached)
    await store.write(trx, EXCHANGE_RATE, toRowNumber(r.entry_id), genesis.initialHeight, {
      expired_marked_for: toNs(r.expires),
    })

  for (const a of listIn(appState, 'xr', 'exchange_rate_authorizations')) {
    const key = authKey(text(a.xr_id), text(a.feeder).toLowerCase())
    const row = await store.liveKey(trx, EXCHANGE_RATE_AUTHORIZATION, key)
    if (row === null) continue
    const current = await store.get(trx, EXCHANGE_RATE_AUTHORIZATION, row, genesis.initialHeight - 1)
    if (current === null || sameState(EXCHANGE_RATE_AUTHORIZATION, current.fields, authFields(a, ctx))) continue
    await store.write(trx, EXCHANGE_RATE_AUTHORIZATION, row, genesis.initialHeight, {
      deleted: true,
      deleted_at: genesis.genesisTimeNs,
      deleted_height: genesis.initialHeight,
      end_reason: 'REPLACED',
      deleted_tx_hash: null,
    })
  }
}
