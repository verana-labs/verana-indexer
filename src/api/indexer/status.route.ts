import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import { ecsInForce } from '../../resolver/whitelist'
import { defineRoute } from '../framework'

// Node calls inside a status response are given this long
const NODE_WAIT_MS = 1000

const within = <T>(promise: Promise<T>, ms: number): Promise<T | null> =>
  new Promise((resolve) => {
    const timer = setTimeout(() => resolve(null), ms)
    promise.then(
      (value) => {
        clearTimeout(timer)
        resolve(value)
      },
      () => {
        clearTimeout(timer)
        resolve(null)
      }
    )
  })

const height = (value: number | null): string | null => (value === null ? null : encodeInt64(value))

// A wall-clock time stored as ISO text, in the 0/3/6/9 digit form
function wallClock(text: string): string {
  const ms = Date.parse(text)
  return Number.isNaN(ms) ? text : encodeTimeNs(BigInt(ms) * BigInt(1_000_000), 'sub')
}

export default defineRoute({
  path: '/v5/indexer/status',
  response: 'IndexerStatus',
  atBlockHeight: false,
  echoBlockHeight: false,
  whenStopped: true,
  handler: async (ctx) => {
    const { state } = ctx
    if (state.processedTimeNs === null) throw new Error('the last block has no stored time')
    const current = state.segments[state.segments.length - 1]
    const proxy = asChainProxy(ctx.proxy)

    const [latest, earliest] = proxy
      ? await Promise.all([
          within(proxy.node.nodeLatestHeight(state.processedHeight), NODE_WAIT_MS),
          within(
            proxy.client.earliestProxyHeight(current.initialHeight, () => proxy.node.nodeLatestHeight()),
            NODE_WAIT_MS
          ),
        ])
      : [null, null]
    // the applier's own read of the node, valid while it is crawling, never below what it has processed
    const stored =
      state.isCrawling && state.nodeLatestHeight !== null
        ? Math.max(state.nodeLatestHeight, state.processedHeight)
        : null
    const nodeHeight = latest ?? stored
    const error = state.lastError
    const vprId = state.vprId ?? current.vprId ?? ''
    const ecs = await ecsInForce(ctx.db, state.processedHeight)

    return {
      is_running: state.isRunning,
      is_crawling: state.isCrawling,
      chain_id: current.chainId,
      vpr_id: vprId,
      last_processed_height: encodeInt64(state.processedHeight),
      last_processed_time: encodeTimeNs(state.processedTimeNs, 'sub'),
      node_latest_height: height(nodeHeight),
      catching_up: nodeHeight !== null && state.processedHeight < nodeHeight,
      block_interval_ms: ctx.config.blockIntervalMs,
      earliest_proxy_height: height(earliest),
      history_complete: state.historyComplete,
      material_from_height: height(state.materialFromHeight),
      segments: state.segments.map((s) => ({
        chain_id: s.chainId,
        genesis: s.kind,
        initial_height: encodeInt64(s.initialHeight),
        genesis_time: encodeTimeNs(s.genesisTimeNs, 'sub'),
        last_height: height(s.lastHeight),
      })),
      vpr_whitelist: [`vpr:verana:${vprId}`],
      ecs_whitelist: ecs.ids,
      ecs_whitelist_from_height: encodeInt64(ecs.fromHeight ?? state.segments[0].initialHeight),
      stopped_at: state.stoppedAtNs === null ? null : encodeTimeNs(state.stoppedAtNs, 'sub'),
      stopped_reason: state.stoppedReason,
      last_error: error
        ? {
            message: error.message,
            timestamp: wallClock(error.timestamp),
            service: error.service,
          }
        : null,
    }
  },
})
