import { encodeTimeNs } from '../core/encode'
import { type MessageKey, messageOf } from './messages'
import type { TrqpRequest } from './request'
import type { TrqpPoint } from './types'

export interface TrqpResponse {
  status: 200
  body: Record<string, unknown>
}

export const seconds = (ns: bigint | null): string | null => (ns === null ? null : encodeTimeNs(ns, 'seconds'))

// The upstream response fields in order, then the breadcrumb
export function respond(
  req: TrqpRequest,
  point: TrqpPoint,
  verdict: { key: 'authorized' | 'recognized'; value: boolean; message?: MessageKey },
  verana: Record<string, unknown>
): TrqpResponse {
  const body: Record<string, unknown> = {
    entity_id: req.entityId,
    authority_id: req.authorityId,
    action: req.action,
    resource: req.resource,
    [verdict.key]: verdict.value,
  }
  if (req.time) body.time_requested = req.time.text
  body.time_evaluated = encodeTimeNs(point.timeNs, 'sub')
  if (verdict.message) body.message = messageOf(verdict.message)
  body.verana = verana
  return { status: 200, body }
}

// Every field null but the evaluated block
export const emptyBreadcrumb = (fields: string[], height: number): Record<string, unknown> => ({
  evaluated_block: String(height),
  ...Object.fromEntries(fields.map((f) => [f, null])),
})
