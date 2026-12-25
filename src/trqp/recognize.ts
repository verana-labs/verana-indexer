import type { MessageKey } from './messages'
import { parseRequest } from './request'
import { checkResource } from './resource'
import { emptyBreadcrumb, respond, seconds, type TrqpResponse } from './response'
import { trqpSchemas } from './schemas'
import { selectPoint } from './time'
import type { TrqpReader } from './types'

const FIELDS = [
  'schema_id',
  'ecosystem_id',
  'ecosystem_vs_id',
  'corporation_id',
  'authority_vs_id',
  'ecosystem_active_egf_version',
  'controlling_since',
  'identifier_since',
  'ecosystem_archived',
  'schema_archived',
]

// IDX-TRQP-QRY-2: does the corporation of the service authority_id recognize the ecosystem entity_id identifies, for the
// schema of `resource`. The action never changes the answer.
export async function recognize(
  reader: TrqpReader,
  body: unknown,
  header: string[] | undefined
): Promise<TrqpResponse> {
  const req = parseRequest('recognition', body)
  const point = await selectPoint(reader.blocks, req.time?.ns ?? null, header)
  const supported = trqpSchemas().profile.actions.recognition.includes(req.action)
  const out = (value: boolean, message?: MessageKey, verana: Record<string, unknown> = {}): TrqpResponse =>
    respond(
      req,
      point,
      { key: 'recognized', value: supported && value, message: supported ? message : 'unsupported_action' },
      { ...emptyBreadcrumb(FIELDS, point.height), ...verana }
    )

  const resource = checkResource(req.resource, reader.blocks.vprId)
  if (resource.kind === 'unsupported') return out(false, 'unsupported_resource')
  if (resource.kind === 'other_network') return out(false, 'resource_other_network')
  if (resource.kind === 'not_found') return out(false, 'resource_not_found')

  const reads = reader.at(point)
  const cs = await reads.schema(resource.schemaId)
  const e = cs && (await reads.ecosystem(cs.ecosystemId))
  if (!cs || !e) return out(false, 'resource_not_found')

  const controller = (await reads.entry(e.vsId))?.corporationId ?? null
  const authority = await reads.entryOfDid(req.authorityId)
  const verana = {
    schema_id: cs.id,
    ecosystem_id: e.id,
    ecosystem_vs_id: e.vsId,
    corporation_id: controller,
    authority_vs_id: authority?.id ?? null,
    ecosystem_active_egf_version: e.activeVersion,
    controlling_since: seconds(e.created),
    identifier_since: seconds(e.identifierSince),
    ecosystem_archived: e.archived,
    schema_archived: cs.archived,
  }
  if ((await reads.entryOfDid(req.entityId))?.id !== e.vsId) return out(false, 'out_of_scope_recognition', verana)
  if (!authority) return out(false, 'authority_not_service', verana)
  return out(authority.corporationId === controller, undefined, verana)
}
