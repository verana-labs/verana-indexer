import { isTransient } from '../../../../src/core/apply/status'
import { RpcSource } from '../../../../src/core/fetch/rpc_source'
import { collect } from './helpers'

// RV1-H2: CometBFT saves block H before it saves the results of H (consensus finalizeCommit: SaveBlock, then
// ApplyVerifiedBlock), and `status` reports the stored block: at the tip `block_results` of the latest height
// is briefly missing. That is a wait, not a fail-stop.
describe('RV1 tip race: block stored, results not yet', () => {
  it('a missing block_results at the latest height is transient', async () => {
    const fn = (async (_url: string, init: { body: string }) => {
      const reqs = JSON.parse(init.body) as { id: number; method: string; params: Record<string, string> }[]
      const replies = reqs.map((r) =>
        r.method === 'block'
          ? { jsonrpc: '2.0', id: r.id, result: { block: { header: { height: r.params.height } } } }
          : {
              jsonrpc: '2.0',
              id: r.id,
              error: { code: -32603, message: 'Internal error', data: 'could not find results for height #5' },
            }
      )
      return { ok: true, status: 200, json: async () => replies }
    }) as unknown as typeof fetch
    const source = new RpcSource('http://x', { fetch: fn, sleep: async () => {}, batchSize: 1, retries: 1 })
    const error = await collect(source.blocks(5, 5)).then(
      () => null,
      (e: unknown) => e
    )
    expect(error).not.toBeNull()
    expect(isTransient(error)).toBe(true)
  })
})
