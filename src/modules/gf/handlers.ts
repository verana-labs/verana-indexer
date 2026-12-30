import { writeEntity } from '../../core/activity/write_entity'
import { attrOf, msgField } from '../../core/batch/msg_fields'
import { optionalNativeCoin } from '../../core/encode/event_values'
import type { Fields, Handler, HandlerCtx } from '../../core/types'
import { messageOf, required, requiredId, requiredTime } from '../_attrs'
import { wholeSecondsNs } from '../_values'
import { CORPORATION } from '../co/entities'
import { ECOSYSTEM } from '../ec/entities'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
  NETWORK_KEY,
} from './entities'

const message = (ctx: HandlerCtx) => messageOf(ctx.batch.msg, ctx.event)

const optionalTime = (ctx: HandlerCtx, name: string): bigint | null =>
  attrOf(ctx.event, name) === null ? null : requiredTime(ctx.event, name)

async function networkEntry(ctx: HandlerCtx): Promise<number> {
  return (
    (await ctx.store.liveKey(ctx.trx, NETWORK_GOVERNANCE, NETWORK_KEY)) ??
    (await ctx.store.newEntry(ctx.trx, NETWORK_GOVERNANCE, NETWORK_KEY))
  )
}

// A document goes to its version, which an add creates as a draft; the network when the message says so
export const addDocument: Handler = async (ctx) => {
  const { event, block, trx, store } = ctx
  const msg = message(ctx)
  const gfvId = requiredId(event, 'gfv_id')
  const gfdId = requiredId(event, 'gfd_id')
  const corporation = attrOf(event, 'corporation_id')
  const network = msgField(msg, 'network') === 'true' || corporation === null
  const at = wholeSecondsNs(block.timeNs)
  const language = msgField(msg, 'doc_language') ?? ''
  const url = msgField(msg, 'doc_url') ?? ''
  const digest = msgField(msg, 'doc_digest_sri') ?? ''

  let listed = false
  if (!(await store.get(trx, GOVERNANCE_FRAMEWORK_VERSION, gfvId, block.height))) {
    const ecosystem = msgField(msg, 'ecosystem_id')
    const owned = !network && ecosystem !== null && ecosystem !== '0'
    await writeEntity(ctx, GOVERNANCE_FRAMEWORK_VERSION, gfvId, String(gfvId), {
      id: gfvId,
      ecosystem_id: owned ? ecosystem : null,
      corporation_id: network || owned ? null : corporation,
      created: at,
      version: Number(msgField(msg, 'version') ?? 0),
      active_since: null,
      acceptance_deadline: null,
    })
    listed = true
  }

  const known = await store.get(trx, GOVERNANCE_FRAMEWORK_DOCUMENT, gfdId, block.height)
  const fields: Fields = known
    ? { url, digest_sri: digest, modified: block.timeNs }
    : {
        id: gfdId,
        gfv_id: gfvId,
        created: at,
        language,
        url,
        digest_sri: digest,
        modified: block.timeNs,
        creation_fee: optionalNativeCoin(event.attrs.creation_fee),
      }
  await writeEntity(ctx, GOVERNANCE_FRAMEWORK_DOCUMENT, gfdId, String(gfdId), fields)

  if (!network) return
  const entry = await networkEntry(ctx)
  if (!listed) {
    await ctx.items.emit(ctx, NETWORK_GOVERNANCE, entry, NETWORK_KEY, {})
    return
  }
  const current = await store.get(trx, NETWORK_GOVERNANCE, entry, block.height)
  const ids = (current?.fields.network_governance_framework_versions ?? []) as bigint[]
  await writeEntity(ctx, NETWORK_GOVERNANCE, entry, NETWORK_KEY, {
    network_governance_framework_versions: [...ids, BigInt(gfvId)],
  })
}

// The version takes its activation time and deadline, then its subject takes the version and the deadline
export const increaseVersion: Handler = async (ctx) => {
  const { event, store, trx, block } = ctx
  const gfvId = requiredId(event, 'gfv_id')
  const version = Number(required(event, 'version'))
  const activeSince = requiredTime(event, 'active_since')
  const deadline = optionalTime(ctx, 'acceptance_deadline')
  if (!(await store.get(trx, GOVERNANCE_FRAMEWORK_VERSION, gfvId, block.height)))
    throw new Error(`gf/${event.type}: version ${gfvId} is not indexed`)
  await writeEntity(ctx, GOVERNANCE_FRAMEWORK_VERSION, gfvId, String(gfvId), {
    active_since: activeSince,
    acceptance_deadline: deadline,
  })

  if (attrOf(event, 'network') === 'true') {
    await writeEntity(ctx, NETWORK_GOVERNANCE, await networkEntry(ctx), NETWORK_KEY, {
      ngf_acceptance_deadline: deadline,
    })
    return
  }
  const subject: Fields = { active_version: version, acceptance_deadline: deadline }
  const ecosystem = attrOf(event, 'ecosystem_id')
  if (ecosystem !== null) {
    const id = requiredId(event, 'ecosystem_id')
    if (!(await store.get(trx, ECOSYSTEM, id, block.height)))
      throw new Error(`gf/${event.type}: ecosystem ${id} is not indexed`)
    await writeEntity(ctx, ECOSYSTEM, id, String(id), subject)
    return
  }
  const id = requiredId(event, 'corporation_id')
  if (!(await store.get(trx, CORPORATION, id, block.height)))
    throw new Error(`gf/${event.type}: corporation ${id} is not indexed`)
  await writeEntity(ctx, CORPORATION, id, String(id), subject)
}

// An acceptance of the network framework sets the corporation's version; one of an ecosystem's upserts the pair's row
export const acceptVersion: Handler = async (ctx) => {
  const { event, store, trx, block } = ctx
  const corporation = requiredId(event, 'corporation_id')
  const version = Number(required(event, 'version'))
  if (attrOf(event, 'network') === 'true') {
    if (!(await store.get(trx, CORPORATION, corporation, block.height)))
      throw new Error(`gf/${event.type}: corporation ${corporation} is not indexed`)
    await writeEntity(ctx, CORPORATION, corporation, String(corporation), { accepted_ngf_version: version })
    return
  }
  const ecosystem = requiredId(event, 'ecosystem_id')
  const accepted = requiredTime(event, 'now')
  const key = `${ecosystem}/${corporation}`
  const live = await store.liveKey(trx, ECOSYSTEM_ACCEPTANCE, key)
  if (live !== null) {
    await writeEntity(ctx, ECOSYSTEM_ACCEPTANCE, live, key, { version, accepted })
    return
  }
  const entry = await store.newEntry(trx, ECOSYSTEM_ACCEPTANCE, key)
  await writeEntity(ctx, ECOSYSTEM_ACCEPTANCE, entry, key, {
    ecosystem_id: ecosystem,
    corporation_id: corporation,
    version,
    accepted,
  })
}
