import { parseTimestamp } from '../api/framework/params'
import { TrqpBadRequest } from './errors'
import { trqpSchemas } from './schemas'

export type Method = 'authorization' | 'recognition'

export interface TrqpRequest {
  authorityId: string
  entityId: string
  action: string
  resource: string
  // context.time as sent and in ns
  time: { text: string; ns: bigint } | null
}

export function parseBody(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    throw new TrqpBadRequest('the body is not valid JSON')
  }
}

// The body against the upstream request schema, then the profile rules of context.time
export function parseRequest(method: Method, body: unknown): TrqpRequest {
  const validate = trqpSchemas().validator(method === 'authorization' ? 'authorizationRequest' : 'recognitionRequest')
  if (!validate(body)) {
    const first = validate.errors?.[0]
    throw new TrqpBadRequest(`the body is not valid: ${first?.instancePath ?? ''} ${first?.message ?? ''}`.trim())
  }
  const b = body as Record<string, unknown>
  const context = b.context as Record<string, string> | undefined
  let time: TrqpRequest['time'] = null
  if (context?.time !== undefined) {
    try {
      time = { text: context.time, ns: parseTimestamp(context.time) }
    } catch {
      throw new TrqpBadRequest('context.time must be an RFC 3339 UTC time ending in Z')
    }
  }
  return {
    authorityId: b.authority_id as string,
    entityId: b.entity_id as string,
    action: b.action as string,
    resource: b.resource as string,
    time,
  }
}
