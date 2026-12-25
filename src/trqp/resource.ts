import { trqpSchemas } from './schemas'

export type ResourceCheck =
  | { kind: 'ok'; schemaId: string }
  | { kind: 'unsupported' }
  | { kind: 'other_network' }
  | { kind: 'not_found' }

const MAX_INT64 = BigInt('9223372036854775807')
const CANONICAL = /^(0|[1-9][0-9]*)$/

// The resource of a request: grammar, network, and the schema reference as a canonical id
export function checkResource(resource: string, vprId: string): ResourceCheck {
  if (!new RegExp(trqpSchemas().profile.resource_grammar.pattern).test(resource)) return { kind: 'unsupported' }
  const [, , vpr, , n] = resource.split(':')
  if (vpr !== vprId) return { kind: 'other_network' }
  if (!CANONICAL.test(n) || BigInt(n) > MAX_INT64) return { kind: 'not_found' }
  return { kind: 'ok', schemaId: n }
}
