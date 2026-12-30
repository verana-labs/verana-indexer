import { optionalNativeCoin } from '../../core/encode/event_values'
import { sameState } from '../../core/genesis/seed'
import { tableNames } from '../../core/store/entity_table'
import type { Fields, Handler, HandlerCtx, SeedCtx, SeedRecord, Version } from '../../core/types'
import { optionalId, required, requiredId, requiredTime } from '../_attrs'
import type { ModuleUnit } from '../_unit'
import { type Json, text, timeOf, wholeSecondsNs } from '../_values'
import { anchorDigest } from './anchor'
import { endedAtGenesis, isDue, liveDigest, locateDue, locateExpired, sweepDigest } from './end'
import { DIGEST, DIGEST_TYPE } from './entities'

const CHUNK = 2000

const nowOf = (ctx: HandlerCtx): bigint => wholeSecondsNs(requiredTime(ctx.event, 'now'))

const optionalTime = (ctx: HandlerCtx, name: string): bigint | null =>
  ctx.event.attrs[name] === undefined ? null : wholeSecondsNs(requiredTime(ctx.event, name))

// The event omits `schema_id` for a notarization
const schemaOf = (ctx: HandlerCtx): number | null => optionalId(ctx.event.attrs.schema_id)

// A store that creates nothing means the index and the node disagree about the live entry
export const storeDigest: Handler = async (ctx) => {
  const created = await anchorDigest(ctx, {
    digest: required(ctx.event, 'digest'),
    vsId: requiredId(ctx.event, 'vs_id'),
    schemaId: null,
    createdNs: nowOf(ctx),
    expiresNs: optionalTime(ctx, 'expires'),
    source: 'STORE_DIGEST',
    anchoringRecordId: null,
    creationFee: optionalNativeCoin(ctx.event.attrs.creation_fee),
  })
  if (!created.created) throw new Error('store_digest: a live entry holds the digest')
}

export const revokeDigest: Handler = async (ctx) => {
  const digest = required(ctx.event, 'digest')
  const row = await liveDigest(ctx, digest, ctx.block.height)
  if (row === null) throw new Error('revoke_digest: no live entry for the digest')
  if (isDue(row.fields, nowOf(ctx))) throw new Error('revoke_digest: the entry is due')
  if (row.fields.revoked !== null && row.fields.revoked !== undefined)
    throw new Error('revoke_digest: the entry is revoked')
  const heldSchema =
    row.fields.schema_id === null || row.fields.schema_id === undefined ? null : Number(row.fields.schema_id)
  if (Number(row.fields.vs_id) !== requiredId(ctx.event, 'vs_id') || heldSchema !== schemaOf(ctx))
    throw new Error('revoke_digest: the entry is another one')
  const accreditationId = optionalId(ctx.event.attrs.accreditation_id)
  const changes: Fields = { revoked: nowOf(ctx) }
  if (accreditationId !== null) changes.revoked_accreditation_id = accreditationId
  const item = await ctx.items.emit(ctx, DIGEST, row.entryId, digest, changes)
  await ctx.store.write(ctx.trx, DIGEST, row.entryId, ctx.block.height, {
    ...changes,
    revoked_height: ctx.block.height,
    revoked_tx_hash: ctx.batch.txHash,
    revoked_by_corporation_id: item.corporationId === null ? null : Number(item.corporationId),
  })
}

export const expireDigest: Handler = async (ctx) => {
  const digest = required(ctx.event, 'digest')
  const row = await locateExpired(
    ctx,
    {
      digest,
      vsId: requiredId(ctx.event, 'vs_id'),
      schemaId: schemaOf(ctx),
      expiresNs: requiredTime(ctx.event, 'expires'),
    },
    ctx.block.height
  )
  if (row === null) throw new Error('expire_digest: no such entry')
  await sweepDigest(ctx, row, { skipped: false })
}

// The event names the digest only; the entry stays stored and `swept_height` stays null
export const expireDigestSkipped: Handler = async (ctx) => {
  const row = await locateDue(ctx, required(ctx.event, 'digest'), ctx.block)
  if (row === null) throw new Error('expire_digest_skipped: no due entry')
  await sweepDigest(ctx, row, { skipped: true })
}

// An export names a notarization with schema "0"
const schemaIdOf = (value: unknown): number | null => {
  const s = text(value)
  return s === '' || s === '0' ? null : Number(s)
}

function genesisFields(e: Json, initialHeight: number): Fields {
  const created = timeOf(e.created)
  if (created === null) throw new Error(`genesis digest ${text(e.digest)}: no created time`)
  const revoked = timeOf(e.revoked)
  return {
    digest: text(e.digest),
    vs_id: Number(e.vs_id),
    schema_id: schemaIdOf(e.schema_id),
    created,
    revoked,
    expires: timeOf(e.expires),
    source: 'GENESIS',
    created_height: initialHeight,
    anchoring_record_id: null,
    revoked_height: revoked === null ? null : initialHeight,
    revoked_tx_hash: null,
    revoked_by_corporation_id: null,
  }
}

// The live entry of each digest at the block before the genesis
async function heldOf(ctx: SeedCtx, digests: string[], height: number): Promise<Map<string, Version>> {
  const held = new Map<string, Version>()
  if (digests.length === 0 || height < 1) return held
  const rows = (await ctx
    .trx(tableNames(DIGEST).keys)
    .whereIn('key', digests)
    .where('live', true)
    .select('key', 'entry_id')) as { key: string; entry_id: string }[]
  const versions = await ctx.store.getMany(
    ctx.trx,
    DIGEST,
    rows.map((r) => Number(r.entry_id)),
    height
  )
  for (const r of rows) {
    const version = versions.get(Number(r.entry_id))
    if (version) held.set(r.key, version)
  }
  return held
}

// Genesis `di.digests[]`. An entry due at the genesis time is seeded ended at the initial height, unless the index holds
// it live and unchanged: the tick ends that one. The node sweeps the due ones in its first block.
export async function seedDigests(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const exported = ((appState as { di?: { digests?: Json[] } } | null)?.di?.digests ?? []) as Json[]
  const { initialHeight, genesisTimeNs } = ctx.genesis
  const records: SeedRecord[] = []
  for (let at = 0; at < exported.length; at += CHUNK) {
    const chunk = exported.slice(at, at + CHUNK)
    const held = await heldOf(
      ctx,
      chunk.map((e) => text(e.digest)),
      initialHeight - 1
    )
    for (const e of chunk) {
      const fields = genesisFields(e, initialHeight)
      const previous = held.get(text(e.digest))
      // the export carries no fee: a held entry keeps its own
      if (!previous) fields.creation_fee = null
      if (!previous || !sameState(DIGEST, previous.fields, fields))
        Object.assign(fields, endedAtGenesis(fields, genesisTimeNs, initialHeight) ?? {})
      records.push({ entityType: DIGEST_TYPE, key: text(e.digest), fields })
    }
  }
  return records
}

export const digestUnit: ModuleUnit = {
  handlers: {
    'di/store_digest': storeDigest,
    'di/revoke_digest': revokeDigest,
    'di/expire_digest': expireDigest,
    'di/expire_digest_skipped': expireDigestSkipped,
  },
  seed: seedDigests,
}
