import { parseTimeNs } from '../../core/decode/time'
import { type Fields, type SeedCtx, type SeedRecord } from '../../core/types'
import type { Json } from '../_values'
import { listIn } from '../co/seed'
import { CREDENTIAL_SCHEMA, CREDENTIAL_SCHEMA_TYPE } from './entities'
import { genesisJsonSchema, keepStoredId } from './json_schema'
import { jsonSchemasOf, seedJsonSchemas } from './json_store'
import { seedCsParams } from './params'
import { computedOnce, fieldsOfExport } from './values'

const exportedOf = (appState: unknown): Json[] => listIn(appState, 'cs', 'credential_schemas')

// The strings of one seeding: the seeder and the effects run on the same state
const transformed = new WeakMap<object, { vprId: string; texts: Map<string, string> }>()

const CHUNK = 2000

const heldTexts = (ctx: SeedCtx, ids: number[]): Promise<Map<number, string>> =>
  ctx.genesis.initialHeight <= 1
    ? Promise.resolve(new Map())
    : jsonSchemasOf(ctx.trx, ids, ctx.genesis.initialHeight - 1)

// What the node stores for each exported schema: `$id` of this VPR, then JCS (a schema the node cannot canonicalize
// cannot be in a genesis, so a failure stops the seeding). A schema the index holds keeps its stored `$id`: a restart
// changes no `$id` (the node builds it from the chain id, so an export of a later chain carries another one)
async function textsOf(appState: unknown, ctx: SeedCtx): Promise<Map<string, string>> {
  const vprId = ctx.genesis.vprId
  const cached = typeof appState === 'object' && appState !== null ? transformed.get(appState) : undefined
  if (cached && cached.vprId === vprId) return cached.texts
  const texts = new Map<string, string>()
  const exported = exportedOf(appState)
  for (let at = 0; at < exported.length; at += CHUNK) {
    const chunk = exported.slice(at, at + CHUNK)
    const held = await heldTexts(
      ctx,
      chunk.map((e) => Number(e.id))
    )
    for (const e of chunk) {
      const id = String(e.id)
      const stored = held.get(Number(id))
      try {
        texts.set(
          id,
          stored === undefined
            ? genesisJsonSchema(String(e.json_schema), vprId, id)
            : keepStoredId(String(e.json_schema), stored)
        )
      } catch (error) {
        throw new Error(`genesis credential schema ${id}: ${error instanceof Error ? error.message : String(error)}`)
      }
    }
  }
  if (typeof appState === 'object' && appState !== null) transformed.set(appState, { vprId, texts })
  return texts
}

function schemaRecord(e: Json, jsonSchema: string): SeedRecord {
  const id = String(e.id)
  const fields: Fields = {
    ...fieldsOfExport(e),
    id: BigInt(id),
    created: parseTimeNs(String(e.created)),
    json_schema: jsonSchema,
    ...computedOnce(jsonSchema),
  }
  return { entityType: CREDENTIAL_SCHEMA_TYPE, key: id, fields }
}

// Schemas are never deleted: one the indexer holds and the export lacks means the indexed history is incomplete
async function assertNoneMissing(appState: unknown, ctx: SeedCtx): Promise<void> {
  const before = ctx.genesis.initialHeight - 1
  if (before < 1) return
  const exported = new Set(exportedOf(appState).map((e) => String(e.id)))
  let after: number | undefined
  for (;;) {
    const page = await ctx.store.list(ctx.trx, CREDENTIAL_SCHEMA, {}, before, { limit: 500, after })
    for (const v of page) {
      if (!exported.has(v.key)) {
        throw new Error(
          `credential schema ${v.key} is indexed but absent from the genesis at ${ctx.genesis.initialHeight}: the indexed history is incomplete`
        )
      }
    }
    if (page.length < 500) return
    after = page[page.length - 1].entryId
  }
}

// The root accreditations follow the ac events, which a later module handles: a restart keeps the stored ones
async function keepRoots(records: SeedRecord[], ctx: SeedCtx): Promise<void> {
  if (ctx.genesis.initialHeight <= 1) return
  for (let at = 0; at < records.length; at += CHUNK) {
    const chunk = records.slice(at, at + CHUNK)
    const held = await ctx.store.getMany(
      ctx.trx,
      CREDENTIAL_SCHEMA,
      chunk.map((r) => Number(r.key)),
      ctx.genesis.initialHeight - 1
    )
    for (const record of chunk) {
      const current = held.get(Number(record.key))
      if (current) record.fields.root_accreditation_ids = current.fields.root_accreditation_ids
    }
  }
}

// Genesis `cs`: the params and `credential_schemas[]`
export async function seedCs(appState: unknown, ctx: SeedCtx): Promise<SeedRecord[]> {
  const texts = await textsOf(appState, ctx)
  await assertNoneMissing(appState, ctx)
  const records = exportedOf(appState).map((e) => schemaRecord(e, texts.get(String(e.id)) as string))
  await keepRoots(records, ctx)
  return [...seedCsParams(appState), ...records]
}

// The bytes of the schemas, before the GENESIS items; a restart rewrites only a schema whose string changed
export async function seedCsRows(appState: unknown, ctx: SeedCtx): Promise<void> {
  const texts = await textsOf(appState, ctx)
  const rows = [...texts].map(([id, jsonSchema]) => ({ schemaId: Number(id), jsonSchema }))
  await seedJsonSchemas(ctx.trx, rows, ctx.genesis.initialHeight)
}
