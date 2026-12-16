import { encoders } from '../../src/core/encode'
import { type EntityDef, emptyRouting, type FieldDef, type RouteHook } from '../../src/core/types'

const field = (name: string, sql: FieldDef['sql'], encode: FieldDef['encode'], nullable = true): FieldDef => ({
  name,
  kind: 'stored',
  sql,
  nullable,
  encode,
})

const route: RouteHook = (_ctx, entry) => ({
  ...emptyRouting(),
  vsIds: entry.fields.vs_id == null ? [] : [Number(entry.fields.vs_id)],
})

// (a) numeric on-chain id, live then deleted
export const NUMERIC_ENTITY: EntityDef = {
  type: 'FX_NUMERIC',
  table: 'fx_numeric',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: true,
  fields: [
    field('vs_id', 'int8', encoders.int64),
    field('name', 'text', encoders.text),
    field('amount', 'numeric', encoders.int64),
    field('modified', 'int8', encoders.time('sub')),
    field('config', 'jsonb', encoders.json),
  ],
  route,
}

// (b) composite reusable key, replaced and then recreated under the same key
export const COMPOSITE_ENTITY: EntityDef = {
  type: 'FX_COMPOSITE',
  table: 'fx_composite',
  key: { kind: 'composite', parts: ['corporation_id', 'delegate'], reusable: true },
  deletable: true,
  fields: [
    field('vs_id', 'int8', encoders.int64),
    field('expiration', 'int8', encoders.time('sub')),
    field('msg_types', 'text[]', encoders.json),
    field('limit', 'numeric', encoders.int64),
  ],
  route: (_ctx, entry, source) =>
    ({ ...route(_ctx, entry, source), accounts: [entry.key.split('/')[1] ?? ''] }) as ReturnType<RouteHook>,
}

// (c) ended by time: deleted_at is the end time, the sweep sets swept_height later
export const TIME_ENDED_ENTITY: EntityDef = {
  type: 'FX_TIME',
  table: 'fx_time',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: true,
  fields: [
    field('effective_until', 'int8', encoders.time('seconds')),
    field('state', 'text', encoders.text, false),
    {
      name: 'deleted_at',
      kind: 'stored',
      sql: 'int8',
      nullable: true,
      encode: encoders.time('seconds'),
    },
  ],
  route,
}

// Never deleted, singleton key
export const SINGLETON_ENTITY: EntityDef = {
  type: 'FX_SINGLETON',
  table: 'fx_singleton',
  key: { kind: 'singleton', parts: [], reusable: false },
  deletable: false,
  fields: [field('value', 'text', encoders.text)],
  route: () => emptyRouting(),
}

export const ALL_FIXTURE_ENTITIES = [NUMERIC_ENTITY, COMPOSITE_ENTITY, TIME_ENDED_ENTITY, SINGLETON_ENTITY]
