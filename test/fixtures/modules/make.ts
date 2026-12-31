import { type EntityDef, emptyRouting, type Handler, type ModuleDef } from '../../../src/core/types'

export const noop: Handler = () => undefined

export const entity = (type: string, table: string): EntityDef => ({
  type,
  table,
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  fields: [],
  deletable: false,
  route: () => emptyRouting(),
})

export const mod = (name: string, patch: Partial<ModuleDef> = {}): ModuleDef => ({
  name,
  entities: [],
  handlers: {},
  skips: [],
  seedAfter: [],
  ticks: [],
  ...patch,
})
