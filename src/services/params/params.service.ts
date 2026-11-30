import { fromBase64, fromUtf8 } from '@cosmjs/encoding'
import { createJsonRpcRequest } from '@cosmjs/tendermint-rpc/build/jsonrpc'
import { Action, Service } from '@ourparentcenter/moleculer-decorators-extended'
import { Context, ServiceBroker } from 'moleculer'
import BullableService from '../../base/bullable.service'
import { getHttpBatchClient, ModulesParamsNamesTypes, SERVICE } from '../../common'
import knex from '../../common/utils/db_connection'
import { clearParamsCache } from '../../common/utils/params_service'
import { hasMeaningfulChanges, recordModuleParamsHistorySafe } from '../../common/utils/params_utils'
import {
  VeranaCorporationMessageTypes,
  VeranaCredentialSchemaMessageTypes,
  VeranaDelegationMessageTypes,
  VeranaDiMessageTypes,
  VeranaEcosystemMessageTypes,
  VeranaExchangeRateMessageTypes,
  VeranaGovernanceFrameworkMessageTypes,
  VeranaParticipantMessageTypes,
  VeranaTrustDepositMessageTypes,
} from '../../common/verana-message-types'
import { Network } from '../../network'

const RPC_INTERNAL_ERROR_CODE = -32603

interface ChainGenesis {
  app_state?: Record<string, unknown>
  initial_height?: string
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function rpcErrorCode(error: unknown): number {
  try {
    return JSON.parse(errorMessage(error)).code
  } catch {
    return 0
  }
}

@Service({
  name: SERVICE.V1.GenesisParamsService.key,
  version: 1,
})
export default class GenesisParamsService extends BullableService {
  private seedRetryTimer?: NodeJS.Timeout
  private seedRetrySeconds = 30

  public constructor(public broker: ServiceBroker) {
    super(broker)
  }

  @Action({
    name: SERVICE.V1.GenesisParamsService.key,
    description: 'Manually trigger Genesis params sync',
  })
  public async syncParams(_ctx: Context<unknown>) {
    return this.seedParamsFromChain()
  }

  @Action({
    name: 'handleUpdateParams',
    params: {
      message: { type: 'object' },
      height: { type: 'number' },
      txHash: { type: 'string', optional: true },
    },
  })
  public async handleUpdateParams(
    ctx: Context<{
      message: any
      height: number
      txHash?: string
    }>
  ) {
    const { message, height, txHash } = ctx.params

    try {
      const result = await this.processUpdateParams(message, height, txHash)
      return result
    } catch (err) {
      this.logger.error(`[UpdateParams] Failed to process UpdateParams message`, err)
      return { success: false, message: 'Failed to process UpdateParams', error: err }
    }
  }

  public async started() {
    this.logger.info('GenesisParamsService started. Seeding params from the chain genesis...')
    const result = await this.seedParamsFromChain()
    if (!result.success) this.scheduleSeedRetry()
  }

  public async stopped() {
    if (this.seedRetryTimer) {
      clearTimeout(this.seedRetryTimer)
      this.logger.info('Stopped genesis params seed retry')
    }
  }

  private scheduleSeedRetry() {
    this.logger.info(`Retrying genesis params seed in ${this.seedRetrySeconds}s`)
    this.seedRetryTimer = setTimeout(async () => {
      const result = await this.seedParamsFromChain()
      if (!result.success) this.scheduleSeedRetry()
    }, this.seedRetrySeconds * 1000)
  }

  private async fetchGenesisFromChain(): Promise<ChainGenesis> {
    if (!Network?.RPC) {
      throw new Error('RPC endpoint not configured')
    }

    const httpBatchClient = getHttpBatchClient()

    try {
      const genesisResponse = await httpBatchClient.execute(createJsonRpcRequest('genesis'))
      return genesisResponse.result.genesis
    } catch (error) {
      if (rpcErrorCode(error) !== RPC_INTERNAL_ERROR_CODE) throw error
    }

    this.logger.warn('Falling back to chunked genesis fetch...')
    const chunks: string[] = []
    for (;;) {
      try {
        const resultChunk = await httpBatchClient.execute(
          createJsonRpcRequest('genesis_chunked', { chunk: chunks.length.toString() })
        )
        chunks.push(fromUtf8(fromBase64(resultChunk.result.data)))
      } catch (chunkError) {
        if (rpcErrorCode(chunkError) !== RPC_INTERNAL_ERROR_CODE) throw chunkError
        break
      }
    }

    this.logger.info(`Retrieved ${chunks.length} genesis chunks. Combining...`)
    return JSON.parse(chunks.join(''))
  }

  private async seedParamsFromChain() {
    let genesis: ChainGenesis
    try {
      genesis = await this.fetchGenesisFromChain()
    } catch (err) {
      this.logger.warn(`Cannot fetch genesis from the chain. Params not seeded: ${errorMessage(err)}`)
      return { success: false, message: 'Genesis not available from the chain' }
    }

    const appState = genesis.app_state ?? {}
    const genesisHeight = genesis.initial_height ? Number(genesis.initial_height) : 0
    let updatedModules = 0
    const trx = await knex.transaction()

    try {
      for (const [module, data] of Object.entries(appState)) {
        if (data && typeof data === 'object' && 'params' in data) {
          // Genesis seeds only a module that has no params. Do not revert the later changes from the chain.
          const existing = await trx('module_params').where({ module }).first()
          if (!existing) {
            await trx('module_params').insert({
              module,
              params: JSON.stringify(data),
              updated_at: trx.fn.now(),
            })

            await recordModuleParamsHistorySafe(trx, module, data, 'CREATE_PARAMS', genesisHeight, null)

            clearParamsCache(module)
            updatedModules++
          }
        }
      }

      await trx.commit()
      this.logger.info(`Genesis params seeded from the chain. Modules updated: ${updatedModules}`)
      return { success: true, updatedModules }
    } catch (err) {
      await trx.rollback()
      this.logger.error('DB transaction failed during genesis params seed', err)
      return { success: false, message: 'DB transaction failed', error: err }
    }
  }

  private async processUpdateParams(message: any, height: number, txHash?: string): Promise<any> {
    const { type, authority, params } = message

    if (!type || !params) {
      return { success: false, message: 'Invalid UpdateParams message structure' }
    }

    let module: string
    if (type === VeranaCredentialSchemaMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.CS
    } else if (type === VeranaParticipantMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.PP
    } else if (type === VeranaTrustDepositMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.TD
    } else if (type === VeranaEcosystemMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.EC
    } else if (type === VeranaCorporationMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.CO
    } else if (type === VeranaGovernanceFrameworkMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.GF
    } else if (type === VeranaDiMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.DI
    } else if (type === VeranaDelegationMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.DE
    } else if (type === VeranaExchangeRateMessageTypes.UpdateParams) {
      module = ModulesParamsNamesTypes.XR
    } else {
      return { success: false, message: `Unknown UpdateParams message type: ${type}` }
    }

    this.logger.info(`[UpdateParams] Processing ${module} module params update at height ${height}`)

    try {
      const result = await this.updateModuleParams(module, params, height, authority, txHash)

      this.logger.info(`[UpdateParams] Successfully updated ${module} params at height ${height}`)
      return result
    } catch (err) {
      this.logger.error(`[UpdateParams] Failed to update ${module} params`, err)
      return { success: false, message: `Failed to update ${module} params`, error: err }
    }
  }

  private async updateModuleParams(
    module: string,
    params: any,
    height: number,
    authority?: string,
    txHash?: string
  ): Promise<any> {
    const trx = await knex.transaction()

    try {
      const existing = await trx('module_params').where({ module }).first()
      const storedParams = existing?.params
        ? typeof existing.params === 'string'
          ? JSON.parse(existing.params)
          : existing.params
        : null
      const previousParams = storedParams?.params ?? storedParams

      const hasChanges = !existing || hasMeaningfulChanges(previousParams, params)

      if (!hasChanges) {
        await trx.rollback()
        this.logger.info(`[UpdateParams] No meaningful changes for ${module} params`)
        return { success: true, message: 'No changes detected', module }
      }

      const paramsJson = JSON.stringify(params)
      await trx('module_params')
        .insert({
          module,
          params: paramsJson,
          updated_at: trx.fn.now(),
        })
        .onConflict('module')
        .merge()

      await recordModuleParamsHistorySafe(trx, module, params, 'UPDATE_PARAMS', height, previousParams)

      await trx.commit()
      clearParamsCache(module)

      this.logger.info(`[UpdateParams] Updated ${module} params:`, params)

      return {
        success: true,
        message: `Successfully updated ${module} parameters`,
        module,
        params,
        height,
        authority,
        txHash,
        previousParams,
      }
    } catch (err) {
      await trx.rollback()
      throw err
    }
  }
}
