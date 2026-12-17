import type http from 'node:http'
import { Event, Service } from '@ourparentcenter/moleculer-decorators-extended'
import Knex from 'knex'
import type { Context, ServiceBroker } from 'moleculer'
import { apiConfig } from '../../api/config'
import type { ApiServer } from '../../api/server'
import { startApi } from '../../api/start'
import BaseService from '../../base/base.service'
import type { Logger } from '../../core/types'
import { getConfigForEnv } from '../../knexfile'

@Service({ name: 'api' })
export default class ApiService extends BaseService {
  public server: http.Server | null = null
  private api: ApiServer | null = null
  private db: ReturnType<typeof Knex> | null = null

  public constructor(public broker: ServiceBroker) {
    super(broker)
  }

  async started() {
    const config = apiConfig()
    const base = getConfigForEnv()
    this.db = Knex({ ...base, pool: { ...base.pool, min: 0, max: config.readPoolMax } })
    const log: Logger = {
      debug: (m, d) => this.logger.debug(m, d),
      info: (m, d) => this.logger.info(m, d),
      warn: (m, d) => this.logger.warn(m, d),
      error: (m, d) => this.logger.error(m, d),
    }
    const started = await startApi({ db: this.db, port: Number(process.env.PORT ?? 3001), log })
    this.api = started.api
    this.server = started.api.server
    this.logger.info(`API listening on ${started.port}`)
  }

  @Event({ name: 'indexer.block.processed' })
  onBlockProcessed(ctx: Context<{ height?: number }>) {
    this.api?.notifyProcessed(ctx.params?.height)
  }

  async stopped() {
    await this.api?.close()
    await this.db?.destroy()
    await super.stopped()
  }
}
