/* eslint-disable import/no-extraneous-dependencies */
import { fromBase64, fromUtf8 } from '@cosmjs/encoding'
import { HttpBatchClient } from '@cosmjs/tendermint-rpc'
import { createJsonRpcRequest } from '@cosmjs/tendermint-rpc/build/jsonrpc'
import config from '../../config.json' with { type: 'json' }
import { Network } from '../../network'

export default class CosmjsClient {
  public httpBatchClient: HttpBatchClient

  public constructor() {
    const rpc = Network?.RPC || ''
    this.httpBatchClient = new HttpBatchClient(rpc as any, {
      batchSizeLimit: config.httpBatchRequest.batchSizeLimit ?? 20,
      dispatchInterval: config.httpBatchRequest.dispatchMilisecond ?? 20,
    })
  }
}

const client = new CosmjsClient()

export function getHttpBatchClient(): HttpBatchClient {
  return client.httpBatchClient
}

const RPC_INTERNAL_ERROR_CODE = -32603

function rpcErrorCode(error: unknown): number {
  try {
    return JSON.parse(error instanceof Error ? error.message : String(error)).code
  } catch {
    return 0
  }
}

export async function fetchChainGenesis(httpBatchClient: HttpBatchClient): Promise<unknown> {
  try {
    const genesisResponse = await httpBatchClient.execute(createJsonRpcRequest('genesis'))
    return genesisResponse.result.genesis
  } catch (error) {
    if (rpcErrorCode(error) !== RPC_INTERNAL_ERROR_CODE) throw error
  }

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

  return JSON.parse(chunks.join(''))
}
