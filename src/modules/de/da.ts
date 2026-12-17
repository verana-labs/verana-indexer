import { writeEntity } from '../../core/activity/write_entity'
import { fieldOf } from '../../core/encode'
import type { Handler, HandlerCtx, SeedCtx, SeedRecord } from '../../core/types'
import { msgTypeToJSON } from '../../gen/verana/de/v1/msg_type'
import { messageOf, required, requiredId } from '../_attrs'
import { text, timeOf } from '../_values'
import { listIn } from '../co/seed'
import { DELEGATE_AUTHORIZATION, DELEGATE_AUTHORIZATION_TYPE } from './entities'
import type { DeUnit } from './unit'
import { canonicalAccount, coinsOf, compositeOf, ended, periodOf } from './values'

const GRANT = 'de/grant_delegate_authorization'
const REVOKE = 'de/revoke_delegate_authorization'
const ACCEPT = 'gf/accept_corporation_governance_framework'

// MsgType values arrive as names or numbers
const msgTypeName = (v: unknown): string => (typeof v === 'number' ? msgTypeToJSON(v) : String(v))

// The key of the event: the corporation and the delegate account, lower-case
const keyOf = (corporation: number | string, delegate: string): string =>
  compositeOf(corporation, canonicalAccount(delegate))

// A grant starts a new row; one over a live row ends it (REPLACED) and the new row keeps the accepted version
const grant: Handler = async (ctx) => {
  const { event, store, trx, block } = ctx
  const corporation = requiredId(event, 'corporation_id')
  const delegate = canonicalAccount(required(event, 'delegate'))
  const key = keyOf(corporation, delegate)
  const msg = messageOf(ctx.batch.msg, event)
  const spend = coinsOf(fieldOf(msg.value, 'authz_spend_limit'))
  const expiration = fieldOf(msg.value, 'expiration')
  const types = fieldOf(msg.value, 'msg_types')

  let accepted = 0
  const live = await store.liveKey(trx, DELEGATE_AUTHORIZATION, key)
  if (live !== null) {
    const current = await store.get(trx, DELEGATE_AUTHORIZATION, live, block.height)
    accepted = Number(current?.fields.accepted_cgf_version ?? 0)
    await store.write(trx, DELEGATE_AUTHORIZATION, live, block.height, ended(ctx, 'REPLACED'))
  }
  const entry = await store.newEntry(trx, DELEGATE_AUTHORIZATION, key)
  await writeEntity(ctx, DELEGATE_AUTHORIZATION, entry, key, {
    corporation_id: corporation,
    delegate,
    msg_types: (Array.isArray(types) ? types : []).map(msgTypeName),
    spend_limit: spend,
    expiration: timeOf(expiration),
    // a period without a spend limit is ignored by the node
    period: spend.length === 0 ? null : periodOf(fieldOf(msg.value, 'authz_spend_limit_period')),
    accepted_cgf_version: accepted,
    granted_at: block.timeNs,
    granted_height: block.height,
  })
}

async function liveEntry(ctx: HandlerCtx, key: string): Promise<number> {
  const live = await ctx.store.liveKey(ctx.trx, DELEGATE_AUTHORIZATION, key)
  if (live === null) throw new Error(`${ctx.event.type}: no live delegate authorization ${key}`)
  return live
}

const revoke: Handler = async (ctx) => {
  const key = keyOf(requiredId(ctx.event, 'corporation_id'), required(ctx.event, 'delegate'))
  await writeEntity(ctx, DELEGATE_AUTHORIZATION, await liveEntry(ctx, key), key, ended(ctx, 'REVOKED'))
}

// The signer of the acceptance is the delegate, as signed: matched by its bytes
const accept: Handler = async (ctx) => {
  const key = keyOf(requiredId(ctx.event, 'corporation_id'), required(ctx.event, 'signer'))
  await writeEntity(ctx, DELEGATE_AUTHORIZATION, await liveEntry(ctx, key), key, {
    accepted_cgf_version: Number(required(ctx.event, 'version')),
  })
}

// Genesis `de.delegate_authorizations[]`; a restart keeps the stored `expiration` of a periodic entry
async function seed(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const { genesisTimeNs, initialHeight } = ctx.genesis
  const out: SeedRecord[] = []
  for (const a of listIn(appState, 'de', 'delegate_authorizations')) {
    const spend = coinsOf(a.spend_limit)
    const delegate = canonicalAccount(text(a.delegate))
    const key = keyOf(text(a.corporation_id), delegate)
    const period = spend.length === 0 ? null : periodOf(a.period)
    let expiration = timeOf(a.expiration)
    if (period !== null && initialHeight > 1) {
      const live = await ctx.store.liveKey(ctx.trx, DELEGATE_AUTHORIZATION, key)
      const held = live === null ? null : await ctx.store.get(ctx.trx, DELEGATE_AUTHORIZATION, live, initialHeight - 1)
      if (held && held.fields.period !== null && BigInt(held.fields.period as bigint) === period)
        expiration = (held.fields.expiration as bigint | null) ?? expiration
    }
    out.push({
      entityType: DELEGATE_AUTHORIZATION_TYPE,
      key,
      fields: {
        corporation_id: text(a.corporation_id),
        delegate,
        msg_types: (Array.isArray(a.msg_types) ? a.msg_types : []).map(msgTypeName),
        spend_limit: spend,
        expiration,
        period,
        accepted_cgf_version: Number(a.accepted_cgf_version ?? 0),
        granted_at: genesisTimeNs,
        granted_height: initialHeight,
      },
    })
  }
  return out
}

export const delegateUnit: DeUnit = {
  handlers: { [GRANT]: grant, [REVOKE]: revoke, [ACCEPT]: accept },
  seed,
}
