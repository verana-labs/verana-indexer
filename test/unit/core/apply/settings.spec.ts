import { describe, expect, test } from '@jest/globals'
import { applierSettings } from '../../../../src/core/apply/settings'

describe('applier settings', () => {
  test('the kit sets only RPC_ENDPOINT: it is the chain node', () => {
    expect(applierSettings({ RPC_ENDPOINT: 'http://node:26657' }).chainRpc).toBe('http://node:26657')
  })

  test('CHAIN_RPC wins over RPC_ENDPOINT', () => {
    expect(applierSettings({ CHAIN_RPC: 'http://a', RPC_ENDPOINT: 'http://b' }).chainRpc).toBe('http://a')
  })

  test('numbers come back as numbers, with defaults', () => {
    expect(applierSettings({})).toMatchObject({
      partitionStep: 1_000_000,
      commitBlocks: 500,
      commitMs: 2000,
      pollIntervalMs: 1000,
    })
    expect(applierSettings({ PARTITION_STEP: '1000', APPLY_COMMIT_BLOCKS: '100' })).toMatchObject({
      partitionStep: 1000,
      commitBlocks: 100,
    })
  })

  test('the poll of the node does not follow BLOCK_INTERVAL_MS', () => {
    expect(applierSettings({ BLOCK_INTERVAL_MS: '6000' }).pollIntervalMs).toBe(1000)
    expect(applierSettings({ NODE_POLL_INTERVAL_MS: '250' }).pollIntervalMs).toBe(250)
  })

  test('a value that is not a positive integer is refused', () => {
    expect(() => applierSettings({ APPLY_COMMIT_MS: 'soon' })).toThrow()
    expect(() => applierSettings({ PARTITION_STEP: '0' })).toThrow()
  })
})
