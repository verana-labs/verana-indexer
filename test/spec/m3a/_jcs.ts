// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON
// JCS (RFC 8785) and the ECS-EC digest, computed here from the spec's rules; no src/ import.
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import path from 'node:path'

// Keys sorted by UTF-16 code units, numbers as ES6 doubles, minimal string escapes: what JSON.stringify gives for
// a parsed value whose keys are visited in sorted order
export function jcs(value: any): string {
  if (Array.isArray(value)) return `[${value.map(jcs).join(',')}]`
  if (value !== null && typeof value === 'object') {
    const keys = Object.keys(value).sort()
    return `{${keys.map((k) => `${JSON.stringify(k)}:${jcs(value[k])}`).join(',')}}`
  }
  return JSON.stringify(value)
}

export const jcsOfText = (text: string): string => jcs(JSON.parse(text))

// S10: `$id` set to vpr:verana:<vpr_id>:cs:<id>, then JCS
export function withId(text: string, vprId: string, id: string): string {
  const doc = JSON.parse(text)
  doc.$id = `vpr:verana:${vprId}:cs:${id}`
  return jcs(doc)
}

// The text with the `$id` of the held text, canonicalized
export function keepId(text: string, held: string): string {
  const doc = JSON.parse(text)
  doc.$id = JSON.parse(held).$id
  return jcs(doc)
}

export const jsonSchemaId = (vprId: string, id: string): string => `vpr:verana:${vprId}:cs:${id}`

// S14: the `$id` property removed, the rest canonicalized, SHA-384, sha384-<base64>
export function digestSri(text: string): string {
  const doc = JSON.parse(text)
  const { $id: _id, ...rest } = doc
  return `sha384-${createHash('sha384').update(jcs(rest), 'utf8').digest('base64')}`
}

export const ECS_FILES = {
  SERVICE: 'service.json',
  ORGANIZATION: 'org.json',
  PERSONA: 'persona.json',
  USER_AGENT: 'ua.json',
  BADGE: 'badge.json',
} as const

export type EcsKind = keyof typeof ECS_FILES

const ECS_DIR = path.join(__dirname, '..', '..', 'fixtures', 'v5', 'ecs')

export const ecsText = (kind: EcsKind): string => readFileSync(path.join(ECS_DIR, ECS_FILES[kind]), 'utf8')

// The digest of each essential schema of the VT spec, computed from the reference files
export const ECS_DIGESTS: Record<EcsKind, string> = Object.fromEntries(
  (Object.keys(ECS_FILES) as EcsKind[]).map((k) => [k, digestSri(ecsText(k))])
) as Record<EcsKind, string>

export function ecsKindOf(digest: string): EcsKind | null {
  for (const [kind, d] of Object.entries(ECS_DIGESTS)) if (d === digest) return kind as EcsKind
  return null
}

export const SRI_RE = /^sha384-[A-Za-z0-9+/]{64}$/
