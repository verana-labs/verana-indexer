import path from 'node:path'
import { RECORDING_SETS } from '../helper/recordings'
import { replay, unknownAllowed } from './helpers'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5', 'u2')

describe('replay of recordings', () => {
  it.each([
    'slice.jsonl.gz',
    'slice2.jsonl.gz',
  ])('decodes every block of %s with no unknown message type', async (name) => {
    const { summary, blocks } = await replay(path.join(fixtures, name))
    expect([...summary.unknown].filter((u) => !unknownAllowed(u))).toEqual([])
    expect(summary.nullValueKnown).toEqual([])
    expect([...summary.seen.keys()].some((u) => u.startsWith('/verana.'))).toBe(true)
    for (const tx of blocks.flatMap((b) => b.txs)) {
      for (const m of tx.messages) {
        const v = m.value as { msgs?: unknown[]; messages?: unknown[] }
        if (m.typeUrl === '/cosmos.authz.v1beta1.MsgExec') expect(m.inner).toHaveLength(v.msgs?.length ?? 0)
        if (m.typeUrl === '/cosmos.group.v1.MsgSubmitProposal') expect(m.inner).toHaveLength(v.messages?.length ?? 0)
      }
    }
  })

  it('finds authz and group inner messages in the first fixture', async () => {
    const { summary } = await replay(path.join(fixtures, 'slice.jsonl.gz'))
    expect(summary.seen.has('/cosmos.authz.v1beta1.MsgExec')).toBe(true)
    expect(summary.seen.has('/cosmos.group.v1.MsgSubmitProposal')).toBe(true)
    expect(summary.innerSeen.size).toBeGreaterThan(0)
  })

  it.each(RECORDING_SETS)('decodes every block of both recordings (%s)', async (_name, dir) => {
    for (const name of ['seg1.jsonl.gz', 'seg2.jsonl.gz']) {
      const { summary, ms } = await replay(path.join(dir, name))
      process.stdout.write(
        `${JSON.stringify({
          name,
          blocks: summary.blocks,
          txs: summary.txs,
          ms: Math.round(ms),
          blocksPerSecond: Math.round((summary.blocks / ms) * 1000),
          unknown: [...summary.unknown],
          types: summary.seen.size,
          buckets: summary.buckets,
        })}\n`
      )
      expect([...summary.unknown].filter((u) => !unknownAllowed(u))).toEqual([])
      expect(summary.nullValueKnown).toEqual([])
    }
  })
})
