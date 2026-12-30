import { writeEntity } from '../../core/activity/write_entity'
import { attrOf, msgField } from '../../core/batch/msg_fields'
import { parseTimeNs } from '../../core/decode/time'
import { optionalNativeCoin } from '../../core/encode/event_values'
import { setPolicy } from '../../core/store/policy_map'
import type { Handler, HandlerCtx } from '../../core/types'
import { wholeSecondsNs } from '../_values'
import { addCorporationCreated } from '../stats/m7_metrics'
import { createVerifiableService } from '../vs/handlers'
import { CORPORATION, GOVERNANCE_FRAMEWORK_DOCUMENT, GOVERNANCE_FRAMEWORK_VERSION } from './entities'

const CREATE_GROUP = 'cosmos.group.v1.EventCreateGroup'

function required(ctx: HandlerCtx, name: string): string {
  const value = attrOf(ctx.event, name)
  if (value === null || value === '') throw new Error(`create_corporation: no ${name} attribute`)
  return value
}

// The group the batch created: the last EventCreateGroup before the closing event
function createdGroup(ctx: HandlerCtx): string {
  let found: string | null = null
  for (const ev of ctx.batch.events) {
    if (ev.seq >= ctx.event.seq) break
    if (ev.type === CREATE_GROUP) found = attrOf(ev, 'group_id')
  }
  if (found === null) throw new Error('create_corporation: no EventCreateGroup before the event')
  return found
}

// The corporation, its own entry and identifier row, and version 1 of its framework with its document
export const createCorporation: Handler = async (ctx) => {
  const { batch, trx, block } = ctx
  const msg = batch.msg
  if (!msg) throw new Error('create_corporation: the batch has no message')
  const id = required(ctx, 'corporation_id')
  const policy = required(ctx, 'policy_address').toLowerCase()
  // a corporation created without an identifier has no entry
  const vsId = attrOf(ctx.event, 'vs_id')
  const gfvId = required(ctx, 'gfv_id')
  const gfdId = required(ctx, 'gfd_id')
  const now = parseTimeNs(required(ctx, 'now'))
  const language = msgField(msg, 'language') ?? ''

  await setPolicy(trx, {
    policyAddress: policy,
    groupId: Number(createdGroup(ctx)),
    corporationId: Number(id),
    height: block.height,
  })

  await writeEntity(ctx, CORPORATION, Number(id), id, {
    id,
    policy_address: policy,
    created: now,
    language,
    vs_id: vsId,
    active_version: 1,
    sponsor_corporation_id: null,
    accepted_ngf_version: Number(required(ctx, 'accepted_ngf_version')),
    acceptance_deadline: null,
    creation_fee: optionalNativeCoin(ctx.event.attrs.creation_fee),
  })

  // its own entry and identifier row, as a registration writes them
  if (vsId !== null) await createVerifiableService(ctx)
  addCorporationCreated(ctx, vsId !== null)

  await writeEntity(ctx, GOVERNANCE_FRAMEWORK_VERSION, Number(gfvId), gfvId, {
    id: gfvId,
    ecosystem_id: null,
    corporation_id: id,
    created: now,
    version: 1,
    active_since: wholeSecondsNs(block.timeNs),
    acceptance_deadline: null,
  })
  await writeEntity(ctx, GOVERNANCE_FRAMEWORK_DOCUMENT, Number(gfdId), gfdId, {
    id: gfdId,
    gfv_id: gfvId,
    created: now,
    language,
    url: msgField(msg, 'doc_url') ?? '',
    digest_sri: msgField(msg, 'doc_digest_sri') ?? '',
    creation_fee: null,
  })
}
