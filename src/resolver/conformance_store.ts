// The results of check 3, kept apart from the evaluations. One depends on the credential and the `json_schema` alone, so
// it is kept under the digests of the two: it never changes, and a check that can take long is made in a block and not
// in a request.
import { pgArray } from '../core/pg_array'
import type { Db } from '../core/types'
import { conformsApart } from './eval/conformance_thread'
import { sha256Hex } from './material/canonical'
import type { CredentialRecord } from './material/evaluate'

type Row = Record<string, unknown>
export type CarriedCredential = Pick<CredentialRecord, 'identity' | 'document'>

export const conformanceKey = (identity: string, jsonSchema: string): string => `${identity}/${sha256Hex(jsonSchema)}`

// The results kept under the keys
export async function conformancesOf(db: Db, keys: readonly string[]): Promise<Map<string, boolean>> {
  const pairs = keys.map((key) => key.split('/'))
  const { rows } = await db.raw(
    `SELECT r.identity_sha256, r.json_schema_sha256, r.ok FROM resolver_conformance r
     JOIN unnest(?::text[], ?::text[]) AS k (identity, json_schema)
       ON k.identity = r.identity_sha256 AND k.json_schema = r.json_schema_sha256`,
    [pgArray(pairs.map(([identity]) => identity)), pgArray(pairs.map(([, jsonSchema]) => jsonSchema))]
  )
  return new Map((rows as Row[]).map((r) => [`${r.identity_sha256}/${r.json_schema_sha256}`, r.ok as boolean]))
}

// Makes check 3 of a credential and keeps the result, unless one is kept already
export async function keepConformance(
  db: Db,
  jsonSchema: string,
  { identity, document }: CarriedCredential
): Promise<void> {
  // another container than a W3C VTC
  if (document === null) return
  const key = conformanceKey(identity, jsonSchema)
  if ((await conformancesOf(db, [key])).size > 0) return
  const { ok, undecided } = await conformsApart(jsonSchema, document, identity)
  if (undecided) return
  await db('resolver_conformance')
    .insert({ identity_sha256: identity, json_schema_sha256: sha256Hex(jsonSchema), ok })
    .onConflict(['identity_sha256', 'json_schema_sha256'])
    .ignore()
}
