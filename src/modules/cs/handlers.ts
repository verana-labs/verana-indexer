import { writeEntity } from '../../core/activity/write_entity'
import { parseTimeNs } from '../../core/decode/time'
import { optionalNativeCoin } from '../../core/encode/event_values'
import { persistedFields } from '../../core/store/entity_table'
import type { Fields, Handler, HandlerCtx } from '../../core/types'
import { messageOf, required, requiredId } from '../_attrs'
import { addSchemaCreated, moveSchema } from '../stats/m7_metrics'
import { CREDENTIAL_SCHEMA } from './entities'
import { putJsonSchema } from './json_store'
import { computedOnce, fieldsOfMessage, PERIOD_FIELDS } from './values'

// The item first, then the version: `json_schema` is in the item only, its bytes have their own table
async function createEntry(ctx: HandlerCtx, id: number, fields: Fields): Promise<void> {
  const all = { ...fields, modified: ctx.block.timeNs }
  await ctx.items.emit(ctx, CREDENTIAL_SCHEMA, id, String(id), all)
  const persisted = new Set(persistedFields(CREDENTIAL_SCHEMA).map((f) => f.name))
  const stored: Fields = {}
  for (const [name, value] of Object.entries(all)) if (persisted.has(name)) stored[name] = value
  await ctx.store.write(ctx.trx, CREDENTIAL_SCHEMA, id, ctx.block.height, stored)
}

// The schema string is the one the node stored and emitted; the rest comes from the message
export const createCredentialSchema: Handler = async (ctx) => {
  const { event } = ctx
  const id = requiredId(event, 'schema_id')
  const jsonSchema = required(event, 'json_schema')
  const message = fieldsOfMessage(messageOf(ctx.batch.msg, event).value, event.attrs.credential_anchoring)
  await ctx.store.newEntry(ctx.trx, CREDENTIAL_SCHEMA, String(id))
  await createEntry(ctx, id, {
    ...message,
    id,
    created: parseTimeNs(required(event, 'now')),
    archived: false,
    json_schema: jsonSchema,
    root_accreditation_ids: [],
    creation_fee: optionalNativeCoin(event.attrs.creation_fee),
    ...computedOnce(jsonSchema),
  })
  await putJsonSchema(ctx.trx, { schemaId: id, jsonSchema, height: ctx.block.height })
  addSchemaCreated(ctx, id, Number(message.ecosystem_id))
}

const encoded = (name: string, value: unknown): string => {
  const field = CREDENTIAL_SCHEMA.fields.find((f) => f.name === name)
  return JSON.stringify((field as NonNullable<typeof field>).encode(value))
}

// The values come from the event, which carries the full state after the update; the item holds what changed
export const updateCredentialSchema: Handler = async (ctx) => {
  const { event } = ctx
  const id = requiredId(event, 'schema_id')
  const current = await ctx.store.get(ctx.trx, CREDENTIAL_SCHEMA, id, ctx.block.height)
  if (!current) throw new Error(`cs/update_credential_schema: schema ${id} is not indexed`)
  const next: Fields = {}
  for (const name of PERIOD_FIELDS) next[name] = Number(required(event, name))
  next.presentation_validity_period = BigInt(required(event, 'presentation_validity_period'))
  const ids = event.attrs.verifier_credential_schema_ids
  next.verifier_credential_schema_ids = ids === undefined || ids === '' ? [] : ids.split(',')
  const changes: Fields = {}
  for (const [name, value] of Object.entries(next)) {
    if (encoded(name, value) !== encoded(name, current.fields[name])) changes[name] = value
  }
  await writeEntity(ctx, CREDENTIAL_SCHEMA, id, String(id), changes)
}

export const archiveCredentialSchema: Handler = async (ctx) => {
  const { event } = ctx
  const id = requiredId(event, 'schema_id')
  const archive = (messageOf(ctx.batch.msg, event).value as { archive?: unknown }).archive === true
  const current = await ctx.store.get(ctx.trx, CREDENTIAL_SCHEMA, id, ctx.block.height)
  if (!current) throw new Error(`cs/archive_credential_schema: schema ${id} is not indexed`)
  await writeEntity(ctx, CREDENTIAL_SCHEMA, id, String(id), {
    archived: archive,
    archived_at: archive ? ctx.block.timeNs : null,
  })
  moveSchema(ctx, id, Number(current.fields.ecosystem_id), archive)
}
