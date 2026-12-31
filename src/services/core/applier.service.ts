import { Service } from '@ourparentcenter/moleculer-decorators-extended'
import type { ServiceBroker } from 'moleculer'
import BaseService from '../../base/base.service'
import knex, { closeDb } from '../../common/utils/db_connection'
import { Applier, type RunResult } from '../../core/apply/applier'
import { applierSettings } from '../../core/apply/settings'
import { RpcSource } from '../../core/fetch/rpc_source'
import { defaultLayout, LAYOUT_HINT, loadRegistry } from '../../core/registry'
import type { Logger } from '../../core/types'
import { materialHooks, materialSettings } from '../../resolver/hooks'
import { ResolverRunner } from '../../resolver/runner'
import { resolverSettings } from '../../resolver/settings'

@Service({ name: 'applier' })
export default class ApplierService extends BaseService {
  private applier: Applier | null = null
  private done: Promise<unknown> | null = null
  // replaced by a test, which must not end its own process
  exit: (code: number) => void = (code) => process.exit(code)

  public constructor(public broker: ServiceBroker) {
    super(broker)
  }

  async started() {
    const settings = applierSettings()
    const resolver = resolverSettings()
    if (!settings.chainRpc && !settings.genesisFile) {
      this.logger.warn('CHAIN_RPC is not set: the applier does not start')
      return
    }
    const registry = await loadRegistry()
    if (registry.modules.length === 0) {
      throw new Error(`no modules in ${defaultLayout().dir}: ${LAYOUT_HINT}`)
    }
    const log: Logger = {
      debug: (m, d) => this.logger.debug(m, d),
      info: (m, d) => this.logger.info(m, d),
      warn: (m, d) => this.logger.warn(m, d),
      error: (m, d) => this.logger.error(m, d),
    }
    this.applier = new Applier({
      db: knex,
      registry,
      source: new RpcSource(settings.chainRpc),
      previousSource: settings.previousChainRpc ? new RpcSource(settings.previousChainRpc) : undefined,
      genesisFile: settings.genesisFile || undefined,
      commitBlocks: settings.commitBlocks,
      commitMs: settings.commitMs,
      partitionStep: settings.partitionStep,
      prefetch: { maxBytes: settings.prefetchBytes },
      blockIntervalMs: settings.pollIntervalMs,
      follow: true,
      phase2: new ResolverRunner(knex, materialHooks(materialSettings(resolver))),
      resolverWork: true,
      ecsWhitelist: resolver.ecsWhitelist,
      onProcessed: (height) => {
        void this.broker.emit('indexer.block.processed', { height })
      },
      log,
    })
    this.done = this.follow(this.applier.run())
  }

  // A run that ends is logged. One that rejects has lost the database or hit a bug: the process ends so that the
  // orchestrator starts it again. A recorded stop is a result, not a rejection, and replays on every restart.
  follow(run: Promise<RunResult>): Promise<void> {
    return run.then(
      (result) => {
        this.logger.info('applier ended', { status: result.status, processed: result.processedHeight })
      },
      (error: unknown) => {
        this.logger.error('applier failed, the process ends', {
          error: error instanceof Error ? error.message : String(error),
        })
        this.exit(1)
      }
    )
  }

  async stopped() {
    this.applier?.stop()
    await this.done
    await closeDb()
    await super.stopped()
  }
}
