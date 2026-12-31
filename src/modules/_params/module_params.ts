import { encoders } from '../../core/encode'
import {
  type EntityDef,
  type FieldDef,
  type FieldEncoder,
  type Fields,
  type Handler,
  type HandlerCtx,
  networkRouting,
  type SeedRecord,
} from '../../core/types'
import { type ParamDef, type ParamType, paramValue, readField } from './param_values'

export const MODULE_PARAMS = 'MODULE_PARAMS'

const SQL: Record<ParamType, FieldDef['sql']> = {
  dec: 'text',
  uint64: 'text',
  number: 'jsonb',
  uint32: 'int4',
  duration: 'text',
  bool: 'bool',
  string: 'text',
  max_gas: 'jsonb',
}

const duration: FieldEncoder = (v) => {
  const text = String(v)
  if (!/^\d+s$/.test(text)) throw new RangeError(`not a duration: ${text}`)
  return text
}

const ENCODER: Record<ParamType, FieldEncoder> = {
  dec: encoders.dec18,
  uint64: encoders.int64,
  number: encoders.json,
  uint32: encoders.int32,
  duration,
  bool: encoders.bool,
  string: encoders.text,
  max_gas: encoders.json,
}

export const paramField = (p: ParamDef, source: string): FieldDef => ({
  name: p.name,
  ...(p.column ? { column: p.column } : {}),
  kind: 'stored',
  sql: SQL[p.type],
  nullable: p.type === 'number',
  encode: ENCODER[p.type],
  source,
})

// The singleton MODULE_PARAMS entity of a module
export function paramsEntity(module: string, params: ParamDef[], extra: FieldDef[] = []): EntityDef {
  const source = `genesis ${module}.params, then the decoded MsgUpdateParams`
  return {
    type: MODULE_PARAMS,
    table: `module_params_${module}`,
    key: { kind: 'singleton', parts: [], reusable: false, singleton: module },
    fields: [...params.map((p) => paramField(p, source)), ...extra],
    deletable: false,
    route: () => networkRouting(),
  }
}

// The seed record of a module from genesis app_state.<module>.params
export function seedParams(appState: unknown, module: string, params: ParamDef[], extra: Fields = {}): SeedRecord[] {
  const state = (appState as Record<string, unknown> | null | undefined)?.[module] as
    | Record<string, unknown>
    | undefined
  const raw = state?.params
  if (raw === undefined || raw === null || typeof raw !== 'object') {
    throw new Error(`genesis app_state.${module}.params is missing`)
  }
  const fields: Fields = {}
  for (const p of params) fields[p.name] = paramValue(p.type, readField(raw, p.name), 'json')
  return [{ entityType: MODULE_PARAMS, key: module, fields: { ...fields, ...extra } }]
}

// Parameters of a decoded MsgUpdateParams: the named keys (all when none), in declaration order
export function messageChanges(
  ctx: HandlerCtx,
  module: string,
  params: ParamDef[]
): { changes: Fields; keys: string[] | null } {
  const msg = ctx.batch.msg
  if (!msg) throw new Error(`${module} update_module_parameters: no decoded message`)
  const value = msg.value as Record<string, unknown> | null
  if (value === null || typeof value !== 'object') throw new Error(`${module} MsgUpdateParams did not decode`)
  const list = value.keys
  const keys = Array.isArray(list) && list.length > 0 ? list.map(String) : null
  const known = new Set(params.map((p) => p.name))
  for (const key of keys ?? [])
    if (!known.has(key)) throw new Error(`${module} MsgUpdateParams names unknown key ${key}`)
  const named = keys ? new Set(keys) : null
  const raw = value.params
  const changes: Fields = {}
  for (const p of params) {
    if (named && !named.has(p.name)) continue
    changes[p.name] = paramValue(p.type, readField(raw, p.name), 'wire')
  }
  return { changes, keys }
}

// Item first (previous is the version in force), then the write
export async function writeParams(ctx: HandlerCtx, def: EntityDef, module: string, changes: Fields): Promise<void> {
  const entryId = (await ctx.store.liveKey(ctx.trx, def, module)) ?? (await ctx.store.newEntry(ctx.trx, def, module))
  await ctx.items.emit(ctx, def, entryId, module, changes)
  await ctx.store.write(ctx.trx, def, entryId, ctx.block.height, changes)
}

export function updateParamsHandler(def: EntityDef, module: string, params: ParamDef[]): Handler {
  return async (ctx) => {
    const { changes } = messageChanges(ctx, module, params)
    await writeParams(ctx, def, module, changes)
  }
}
