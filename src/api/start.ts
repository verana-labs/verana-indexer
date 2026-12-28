import type { ChainProxy } from '../core/proxy'
import type { Db, Logger } from '../core/types'
import { type ApiConfig, apiConfig } from './config'
import { loadRoutes } from './framework/registry'
import { createChainProxy, warmEarliest } from './proxy'
import { type ApiServer, createApiServer } from './server'

export interface StartedApi {
  api: ApiServer
  port: number
}

// The API as the service runs it: routes by glob, the chain proxy from the environment, the earliest-height search started
export async function startApi(opts: {
  db: Db
  port: number
  host?: string
  env?: NodeJS.ProcessEnv
  config?: Partial<ApiConfig>
  log?: Logger
}): Promise<StartedApi> {
  const env = opts.env ?? process.env
  const api = createApiServer({
    db: opts.db,
    routes: await loadRoutes(),
    proxyFor: (state) => createChainProxy(state, env),
    config: apiConfig(env, opts.config),
    log: opts.log,
  })
  const port = await api.listen(opts.port, opts.host)
  void warmEarliest(api.proxy as ChainProxy, api.state, api.onProcessed)
  return { api, port }
}
