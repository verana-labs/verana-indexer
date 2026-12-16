import { Action, Service } from '@ourparentcenter/moleculer-decorators-extended'
import type { IncomingMessage, ServerResponse } from 'http'
import { ServiceBroker } from 'moleculer'
import ApiGateway from 'moleculer-web'
import BaseService from '../../base/base.service'
import { buildCorsSettings } from './cors_settings'

const DEFAULT_ROUTE_CONFIG = {
  mappingPolicy: 'restrict' as const,
  bodyParsers: {
    json: true,
    urlencoded: { extended: true },
  },
}

function createOnError() {
  return (_req: IncomingMessage, res: ServerResponse, err: any) => {
    const rawStatus = err?.code ?? 500
    const status = Number.isInteger(rawStatus) && rawStatus >= 100 && rawStatus <= 599 ? rawStatus : 500
    if (!res.headersSent) {
      res.writeHead(status, { 'Content-Type': 'application/json' })
    }
    res.end(JSON.stringify({ error: err?.message || 'Internal Server Error', code: status }))
  }
}

export function createRoute(path: string, aliases: Record<string, string>) {
  return { path, aliases, ...DEFAULT_ROUTE_CONFIG, onError: createOnError() }
}

@Service({
  name: 'api',
  mixins: [ApiGateway],
  settings: {
    port: process.env.PORT || 3001,
    cors: buildCorsSettings(),
    routes: [createRoute('/', { 'GET health': 'api.health' })],
  },
})
export default class ApiService extends BaseService {
  public constructor(public broker: ServiceBroker) {
    super(broker)
  }

  @Action()
  health() {
    return { status: 'ok' }
  }
}
