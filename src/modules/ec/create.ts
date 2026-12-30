import { writeEntity } from '../../core/activity/write_entity'
import { msgField } from '../../core/batch/msg_fields'
import { optionalNativeCoin } from '../../core/encode/event_values'
import type { Handler } from '../../core/types'
import { messageOf, required, requiredId, requiredTime } from '../_attrs'
import { wholeSecondsNs } from '../_values'
import { GOVERNANCE_FRAMEWORK_DOCUMENT, GOVERNANCE_FRAMEWORK_VERSION } from '../co/entities'
import { addEcosystemCreated } from '../stats/m7_metrics'
import { ECOSYSTEM } from './entities'
import { openVsRow } from './vs_history'

// The ecosystem, its first identifier row, and version 1 of its framework with its document. The ecosystem comes
// first: the items of its version and document link its entry.
export const createEcosystem: Handler = async (ctx) => {
  const { batch, trx, block, event } = ctx
  const msg = messageOf(batch.msg, event)
  const id = requiredId(event, 'ecosystem_id')
  const gfvId = required(event, 'gfv_id')
  const gfdId = required(event, 'gfd_id')
  const now = requiredTime(event, 'now')
  const vsId = msgField(msg, 'vs_id')
  if (vsId === null) throw new Error('create_ecosystem: the message has no vs_id')
  const language = msgField(msg, 'language') ?? ''

  await openVsRow(trx, { ecosystemId: id, vsId: Number(vsId), at: now, height: block.height })
  await writeEntity(ctx, ECOSYSTEM, id, String(id), {
    id,
    vs_id: vsId,
    created: now,
    archived: false,
    language,
    active_version: 1,
    acceptance_deadline: null,
    archived_at: null,
    creation_fee: optionalNativeCoin(event.attrs.creation_fee),
  })
  addEcosystemCreated(ctx, id)
  await writeEntity(ctx, GOVERNANCE_FRAMEWORK_VERSION, Number(gfvId), gfvId, {
    id: gfvId,
    ecosystem_id: id,
    corporation_id: null,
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
