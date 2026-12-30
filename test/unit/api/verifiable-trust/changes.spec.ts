import { describe, expect, test } from '@jest/globals'
import { listChanges } from '../../../../src/api/verifiable-trust/changes'
import type { VtPorts, VtView } from '../../../../src/api/verifiable-trust/types'
import type { PairEnvelope } from '../../../../src/resolver/stream'

const DID_A = 'did:web:a.test'
const DID_B = 'did:web:b.test'

const view = {
  resolver: {
    cx: { rows: async () => [], entriesOf: async (did: string) => (did === DID_A ? [{ vsId: '1' }] : []) },
    ev: { pair: async () => ({ edges: [] }) },
  },
  sel: { childEntries: async () => [] },
} as unknown as VtView

const envelope = (did: string, vsId: string, bit: string): PairEnvelope =>
  ({ did, vsId, bits: { [bit]: true }, triggers: [] }) as unknown as PairEnvelope

// Blocks 10..2509 change only DID_B; block 3000 changes DID_A
function ports(): VtPorts {
  const held = new Map<number, PairEnvelope[]>()
  for (let h = 10; h < 2510; h++) held.set(h, [envelope(DID_B, '2', 'trust')])
  held.set(3000, [envelope(DID_A, '1', 'trust')])
  return {
    head: async () => ({ height: 3000, timeNs: 0n }),
    viewAt: async () => view,
    envelopesAt: async (h) => held.get(h) ?? [],
    issuerReach: async (_selector, _height, vsIds) => [...vsIds],
    heightsWithEnvelopes: async (from, to, limit, bits) =>
      [...held.keys()]
        .filter((h) => h >= from && h <= to)
        .filter((h) => !bits || (held.get(h) ?? []).some((e) => bits.some((b) => b in e.bits)))
        .sort((a, b) => a - b)
        .slice(0, limit),
    timeOf: async () => 1_700_000_000_000_000_000n,
    indexedDids: async () => [],
    nextHeight: async () => null,
    ecsFromHeights: async (heights) => heights.map((h) => (h < 2000 ? 1 : 2000)),
    changedBlocks: async (_selector, _bits, from, _to, limit) => {
      const heights = [...held.keys()].filter((h) => h >= from).sort((a, b) => a - b)
      const blocks = heights.slice(0, limit).map((height) => ({
        height,
        timeNs: 1_700_000_000_000_000_000n,
        envelopes: held.get(height) ?? [],
      }))
      return { blocks, next: heights[limit] ?? null }
    },
  }
}

describe('List Changes from the database', () => {
  test('a page renders the selected blocks and ends at the next one the database names', async () => {
    const page = (await listChanges(ports(), { fromBlock: 2508, limit: 2, channels: ['trust'] }, 3000)) as {
      blocks: { block: string; ecsWhitelistFromHeight: string; changes: { did: string }[] }[]
      nextFromBlock: string | null
    }
    expect(page.blocks.map((b) => b.block)).toEqual(['2508', '2509'])
    expect(page.blocks.map((b) => b.ecsWhitelistFromHeight)).toEqual(['2000', '2000'])
    expect(page.blocks[0].changes[0].did).toBe(DID_B)
    expect(page.nextFromBlock).toBe('3000')
  })
})

describe('List Changes next block with includeIssuers', () => {
  test('a long gap of other DIDs is crossed in one request, ending at the block that matches', async () => {
    const page = (await listChanges(
      ports(),
      { fromBlock: 1, dids: [DID_A], includeIssuers: true, channels: ['trust'] },
      3000
    )) as { blocks: { block: string; ecsWhitelistFromHeight: string }[]; nextFromBlock: string | null }
    expect(page.blocks.map((b) => b.block)).toEqual(['3000'])
    expect(page.blocks[0].ecsWhitelistFromHeight).toBe('2000')
    expect(page.nextFromBlock).toBeNull()
  })

  test('no later block holds a match: null, not a candidate', async () => {
    const page = (await listChanges(
      ports(),
      { fromBlock: 1, dids: ['did:web:none.test'], includeIssuers: true, channels: ['trust'] },
      3000
    )) as {
      nextFromBlock: string | null
    }
    expect(page.nextFromBlock).toBeNull()
  })

  test('a full page points at the next block with a match, past blocks that match nothing', async () => {
    const page = (await listChanges(
      ports(),
      { fromBlock: 2999, limit: 1, includeIssuers: true, channels: ['trust'] },
      3000
    )) as {
      blocks: { block: string }[]
      nextFromBlock: string | null
    }
    expect(page.blocks.map((b) => b.block)).toEqual(['3000'])
    expect(page.nextFromBlock).toBeNull()
  })
})
