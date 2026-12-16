import { atHeight, type Body, defineRoute, notFound, type Route } from '../../api/framework'
import { columnOf, tableNames } from '../../core/store/entity_table'
import type { EntityDef } from '../../core/types'
import { MODULE_PARAMS } from './module_params'
import type { ParamDef } from './param_values'

export interface ParamsRouteOptions {
  path: string
  // registry object of the params
  response: string
  entity: EntityDef
  params: ParamDef[]
  // stored fields that sit beside `params` in the response
  beside?: string[]
}

// The MODULE_PARAMS version in force at the response block, in its stored (response) encoding
export function paramsRoute(options: ParamsRouteOptions): Route {
  const { entity, params, beside = [] } = options
  if (entity.type !== MODULE_PARAMS) throw new Error(`${options.path}: not a params entity`)
  const table = tableNames(entity).versions
  const columns = new Map(entity.fields.map((f) => [f.name, columnOf(f)]))
  const names = [...params.map((p) => p.name), ...beside]
  // short aliases: Postgres cuts a name at 63 bytes and a few param names are longer
  const select = names.map((name, i) => `v.${columns.get(name) ?? name} as c${i}`)
  return defineRoute({
    path: options.path,
    response: options.response,
    handler: async (ctx): Promise<Body> => {
      const rows = await atHeight(ctx.db(`${table} as v`), ctx.view, { alias: 'v', current: true }).select(select)
      const row = rows[0] as Record<string, unknown> | undefined
      if (!row) throw notFound('no parameters at this block')
      const value = (name: string) => row[`c${names.indexOf(name)}`]
      const body: Body = { params: Object.fromEntries(params.map((p) => [p.name, value(p.name)])) }
      for (const name of beside) body[name] = value(name)
      return body
    },
  })
}
