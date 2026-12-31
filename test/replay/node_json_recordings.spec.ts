import path from 'node:path'
import { describe, expect, it } from '@jest/globals'
import { splitBlockWithProposals } from '../../src/core/batch/split'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { renderNodeJson } from '../../src/core/encode'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import type { Batch, ProposalRecord } from '../../src/core/types'
import { RECORDING_SETS } from '../helper/recordings'

const WRAPPERS = new Set([
  '/cosmos.authz.v1beta1.MsgExec',
  '/cosmos.group.v1.MsgExec',
  '/cosmos.group.v1.MsgSubmitProposal',
])

// The node writes the message of a module event in proto JSON; rendering the decoded message must give the same value
describe.each(RECORDING_SETS)('message rendering over the recording %s', (_name, dir) => {
  it('equals the msg attribute of every event of an executed message', async () => {
    const codecs = createCodecs()
    const differ = new Map<string, number>()
    const seen = new Map<string, number>()
    let proposalPath = 0
    const known = new Map<string, ProposalRecord>()
    const proposals = { proposal: (id: string) => known.get(id) ?? null }
    for (const name of ['seg1.jsonl.gz', 'seg2.jsonl.gz']) {
      const source = new RecordingSource(path.join(dir, name))
      const header = await source.header()
      for await (const raw of source.scan()) {
        const block = decodeBlock(raw, header.chain_id, codecs)
        if (block.txs.length === 0) continue
        const split = splitBlockWithProposals(block, proposals)
        for (const [id, record] of split.proposals) known.set(id, record)
        const batches: Batch[] = split.batches
        for (const b of batches) {
          if (!b.msg || (b.origin === 'TX' && WRAPPERS.has(b.msg.typeUrl))) continue
          for (const e of b.events) {
            if (e.attrs.msg === undefined) continue
            const key = b.msg.typeUrl
            seen.set(key, (seen.get(key) ?? 0) + 1)
            if (b.origin === 'PROPOSAL') proposalPath++
            const rendered = renderNodeJson(b.msg.typeUrl, b.msg.value)
            if (JSON.stringify(rendered) !== JSON.stringify(JSON.parse(e.attrs.msg))) {
              differ.set(key, (differ.get(key) ?? 0) + 1)
            }
          }
        }
      }
    }
    process.stdout.write(`${JSON.stringify({ dir: _name, seen: Object.fromEntries(seen) })}\n`)
    expect(Object.fromEntries(differ)).toEqual({})
    expect(proposalPath).toBeGreaterThan(0)
  }, 600000)
})
