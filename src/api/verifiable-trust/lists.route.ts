// The stream and list routes of the resolver: List Changes, List Indexed DIDs, List Presented Credentials
import type { Db } from '../../core/types'
import type { ParamDef } from '../framework/params'
import type { HttpMethod, Route, RouteCtx } from '../framework/route'
import { changesHandler, changesParams } from './changes'
import { didsHandler, didsParams } from './dids'
import { MAX_GET_QUERY_BYTES } from './params'
import { presentedHandler, presentedParams } from './presented'
import { sqlPorts } from './sql_ports'
import type { VtPorts } from './types'

export const CHANGES_PATH = '/v5/verifiable-trust/changes'
export const DIDS_PATH = '/v5/verifiable-trust/dids'
export const PRESENTED_PATH = '/v5/verifiable-trust/presented-credentials'

// camelCase parameter names: the route is built directly, not through defineRoute (snake_case only)
function route(
  path: string,
  methods: HttpMethod[],
  response: string,
  params: ParamDef[],
  handler: Route['handler'],
  maxQueryBytes?: number
): Route {
  return {
    path,
    methods,
    segments: path.split('/'),
    pathParams: [],
    later: [],
    atBlockHeight: true,
    maxQueryBytes: maxQueryBytes ?? null,
    echoBlockHeight: false,
    pagination: 'none',
    page: {},
    response,
    whenStopped: false,
    handler,
    params,
    exclusive: [],
    requires: {},
    rawBody: false,
  }
}

export function vtListRoutes(portsFor: (ctx: RouteCtx) => VtPorts): Route[] {
  return [
    route(
      CHANGES_PATH,
      ['GET', 'POST'],
      'VtListChangesResponse',
      changesParams(),
      changesHandler(portsFor),
      MAX_GET_QUERY_BYTES
    ),
    route(
      DIDS_PATH,
      ['GET', 'POST'],
      'VtListIndexedDidsResponse',
      didsParams(),
      didsHandler(portsFor),
      MAX_GET_QUERY_BYTES
    ),
    route(
      PRESENTED_PATH,
      ['GET'],
      'VtListPresentedCredentialsResponse',
      presentedParams(),
      presentedHandler(portsFor),
      MAX_GET_QUERY_BYTES
    ),
  ]
}

// Over the request's own read-only snapshot
export const sqlPortsFor = (ctx: RouteCtx): VtPorts => sqlPorts(ctx.db as Db)

export default vtListRoutes(sqlPortsFor)
