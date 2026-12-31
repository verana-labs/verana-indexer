import { cleanText } from '../../core/encode'
import { type Db, type Trx, toRowNumber } from '../../core/types'

export const CREDENTIAL_SCHEMA_JSON = 'credential_schema_json'

// The bytes of `json_schema`, written once when the schema is created or seeded; never rewritten
export async function putJsonSchema(
  trx: Trx,
  row: { schemaId: number; jsonSchema: string; height: number }
): Promise<void> {
  await trx(CREDENTIAL_SCHEMA_JSON).insert({
    schema_id: String(row.schemaId),
    json_schema: cleanText(row.jsonSchema),
    created_height: String(row.height),
  })
}

// The stored strings of the schemas that exist at a height; absent schemas are not in the map
export async function jsonSchemasOf(db: Db, schemaIds: number[], height: number): Promise<Map<number, string>> {
  const out = new Map<number, string>()
  if (schemaIds.length === 0) return out
  const rows = (await db(CREDENTIAL_SCHEMA_JSON)
    .whereIn('schema_id', schemaIds.map(String))
    .where('created_height', '<=', String(height))
    .select('schema_id', 'json_schema')) as { schema_id: string; json_schema: string }[]
  for (const r of rows) out.set(toRowNumber(r.schema_id), r.json_schema)
  return out
}

// The stored string at a height; null when the schema did not exist yet
export async function jsonSchemaOf(db: Db, schemaId: number, height: number): Promise<string | null> {
  return (await jsonSchemasOf(db, [schemaId], height)).get(schemaId) ?? null
}

// The bytes of seeded schemas: absent ones are inserted, a different one replaces its row (a restart seeds again)
export async function seedJsonSchemas(
  trx: Trx,
  rows: { schemaId: number; jsonSchema: string }[],
  height: number
): Promise<void> {
  const CHUNK = 500
  for (let at = 0; at < rows.length; at += CHUNK) {
    const chunk = rows.slice(at, at + CHUNK)
    await trx(CREDENTIAL_SCHEMA_JSON)
      .insert(
        chunk.map((r) => ({
          schema_id: String(r.schemaId),
          json_schema: cleanText(r.jsonSchema),
          created_height: String(height),
        }))
      )
      .onConflict('schema_id')
      .merge(['json_schema'])
  }
}
