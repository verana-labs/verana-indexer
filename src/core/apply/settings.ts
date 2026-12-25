export interface ApplierSettings {
  chainRpc: string
  previousChainRpc: string
  genesisFile: string
  vprId: string
  partitionStep: number
  commitBlocks: number
  commitMs: number
  prefetchBytes: number
  // how often the node is read for a new block
  pollIntervalMs: number
}

const int = (value: string | undefined, fallback: number): number => {
  const n = value === undefined || value === '' ? fallback : Number(value)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error(`not a positive integer: ${value}`)
  return n
}

// Applier settings from the environment; CHAIN_RPC falls back to RPC_ENDPOINT
export function applierSettings(env: NodeJS.ProcessEnv = process.env): ApplierSettings {
  return {
    chainRpc: env.CHAIN_RPC || env.RPC_ENDPOINT || '',
    previousChainRpc: env.PREVIOUS_CHAIN_RPC || '',
    genesisFile: env.GENESIS_FILE || '',
    vprId: env.VPR_ID || '',
    partitionStep: int(env.PARTITION_STEP, 1_000_000),
    commitBlocks: int(env.APPLY_COMMIT_BLOCKS, 500),
    commitMs: int(env.APPLY_COMMIT_MS, 2000),
    prefetchBytes: int(env.PREFETCH_BYTES, 64 * 1024 * 1024),
    pollIntervalMs: int(env.NODE_POLL_INTERVAL_MS, 1000),
  }
}
