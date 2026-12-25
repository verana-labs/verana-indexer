import { createHash } from 'node:crypto'
import { jcs, parseJsonObject } from '../../core/encode/jcs'

export const schemaRef = (vprId: string, id: number | string | bigint): string => `vpr:verana:${vprId}:cs:${id}`

// What the node stores for a schema: `$id` set to the reference, then JCS (genesis import, and creation with the
// chain id as the VPR id); throws JsonError on what the node refuses
export function genesisJsonSchema(text: string, vprId: string, id: number | string | bigint): string {
  const doc = parseJsonObject(text)
  doc.set('$id', schemaRef(vprId, id))
  return jcs(doc)
}

// The exported schema canonicalized with the `$id` of the string the index holds for it
export function keepStoredId(text: string, held: string): string {
  const doc = parseJsonObject(text)
  const id = parseJsonObject(held).get('$id')
  if (typeof id !== 'string') throw new Error('the stored json schema has no $id')
  doc.set('$id', id)
  return jcs(doc)
}

// `sha384-<base64>` of the schema with its top-level `$id` removed and the rest canonicalized
export function jsonSchemaDigestSri(text: string): string {
  const doc = parseJsonObject(text)
  doc.delete('$id')
  return `sha384-${createHash('sha384').update(jcs(doc), 'utf8').digest('base64')}`
}

// Reference digests of the five essential schemas of the verifiable trust spec (ECS-EC)
export const ECS_DIGESTS = {
  SERVICE: 'sha384-XkqZT8arIWoMps2FXZXc1kRdpkRQu0qJk7XQIFyuqK5q0IM0LYPPZ5pow3o0Ml+4',
  ORGANIZATION: 'sha384-2JBA971kAIN6wiTFx/fENgsXjiQPyPiB7ASW4vE4+DAAkzmOSUGH8duLFMmYR76+',
  PERSONA: 'sha384-fY8Gyw31Hoj2buHf1/Lcoyb3yiUpbcqq4Za9utCrrbkkqQh1TuOjUJdAKhpvLibN',
  USER_AGENT: 'sha384-rIWkh3zBD1Ak7CNGpAwZ/ONSmf+ywOYSF3H60ULc9/a1ZYKv6EqiQMJ2dm8dOfjm',
  BADGE: 'sha384-r0nMakkDsSQ/BWKTVxiNFdw9ewPZ5gWjGqruVqfGE+u1pzOVSmARuDpBRjQI37ao',
} as const

export type EcsKind = keyof typeof ECS_DIGESTS

export const ECS_KINDS = Object.keys(ECS_DIGESTS) as EcsKind[]

const KIND_OF = new Map<string, EcsKind>(ECS_KINDS.map((kind) => [ECS_DIGESTS[kind], kind]))

export const ecsKindOf = (digest: string): EcsKind | null => KIND_OF.get(digest) ?? null

// Top-level `title` and `description` of a stored schema (the node requires both as strings)
export function titleAndDescription(text: string): { title: string; description: string } {
  const doc = parseJsonObject(text)
  const title = doc.get('title')
  const description = doc.get('description')
  if (typeof title !== 'string' || typeof description !== 'string') {
    throw new Error('json schema has no title or description string')
  }
  return { title, description }
}
