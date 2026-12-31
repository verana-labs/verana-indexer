import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { RECORDING_SETS } from '../helper/recordings'
import { type RecordedBlock, readBlocks, readHeader } from './recording'
import { readRecordingSet } from './recording_set'
import { dataHash, eventBucket, replayFile, type StubBlock, toStubBlock, txHash } from './stub_pipeline'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')
const seg1 = path.join(fixtures, 'seg1-cut.jsonl.gz')
const seg2 = path.join(fixtures, 'seg2.jsonl.gz')
const restart = JSON.parse(readFileSync(path.join(fixtures, 'restart.json'), 'utf8')) as {
  previous_chain_id: string
  export_height: number
  initial_height: number
  chain_id: string
}

async function execHeights(file: string): Promise<{ group: number[]; authz: number[] }> {
  const out = { group: [] as number[], authz: [] as number[] }
  await replayFile(file, {
    onBlock: (b) => {
      for (const tx of b.txs)
        for (const evs of tx.msgEvents.values())
          for (const ev of evs) {
            if (ev.type !== 'message') continue
            const action = ev.attributes.find((a) => a.key === 'action')?.value
            if (action === '/cosmos.group.v1.MsgExec') out.group.push(b.height)
            if (action === '/cosmos.authz.v1beta1.MsgExec') out.authz.push(b.height)
          }
    },
  })
  return out
}

async function firstBlock(file: string, pick: (b: RecordedBlock) => boolean): Promise<RecordedBlock> {
  for await (const b of readBlocks(file)) if (pick(b)) return b
  throw new Error('no such block')
}

describe('segment 1 cut (blocks 1-340)', () => {
  test('replays every block with consistent counts', async () => {
    const seen: StubBlock[] = []
    const report = await replayFile(seg1, { onBlock: (b) => void seen.push(b) })
    expect(report).toMatchObject({
      chainId: 'vna-idx5-1',
      initialHeight: 1,
      firstHeight: 1,
      lastHeight: 340,
      blocks: 340,
      emptyBlocks: 41,
      txs: 299,
      failedTxs: 1,
      events: { txMsg: 1689, txAnte: 2097, preBlock: 0, beginBlock: 0, endBlock: 25 },
    })
    expect(seen).toHaveLength(340)
    expect(seen.map((b) => b.height)).toEqual(Array.from({ length: 340 }, (_, i) => i + 1))
  })

  test('covers a failed tx, an authz exec, a group proposal execution and end block events', async () => {
    const report = await replayFile(seg1)
    expect(report.msgTypeUrls['/cosmos.authz.v1beta1.MsgExec']).toBe(3)
    expect(report.msgTypeUrls['/cosmos.group.v1.MsgExec']).toBe(3)
    expect(report.msgTypeUrls['/cosmos.group.v1.MsgSubmitProposal']).toBeGreaterThan(0)
    const failed: StubBlock[] = []
    await replayFile(seg1, { onBlock: (b) => void (b.txs.some((t) => t.code !== 0) && failed.push(b)) })
    expect(failed.map((b) => b.height)).toEqual([337])
    const tx = failed[0].txs[0]
    expect(tx).toMatchObject({ code: 1121, codespace: 'de' })
    expect(tx.msgEvents.size).toBe(0)
    expect(tx.anteEvents.map((e) => e.type)).toContain('tx')
  })

  test('the exec messages sit at the exact heights', async () => {
    expect(await execHeights(seg1)).toEqual({
      group: [31, 34, 37],
      authz: [292, 295, 297],
    })
  })

  test('a successful tx splits its events by msg_index', async () => {
    const block = toStubBlock(await firstBlock(seg1, (b) => b.height === 13))
    expect(block.txs).toHaveLength(1)
    expect(block.txs[0].hash).toBe('6FCD355595D19CF9444F1321E6A4FB05B91A09E1E8A7704E94790572ACE659D5')
    expect([...block.txs[0].msgEvents.keys()]).toEqual([0])
    expect(block.txs[0].anteEvents.map((e) => e.type)).toContain('tx')
  })

  test('the header names the cut', async () => {
    const header = await readHeader(seg1)
    expect(header.cut).toEqual({ from: 1, to: 340 })
    expect(header.genesis.chain_id).toBe('vna-idx5-1')
  })
})

describe('segment 2 (restart under a new chain id)', () => {
  test('continues from the export height under the new chain id', async () => {
    const header = await readHeader(seg2)
    expect(header.chain_id).toBe(restart.chain_id)
    expect(header.chain_id).not.toBe(restart.previous_chain_id)
    expect(header.initial_height).toBe(restart.export_height + 1)
    expect(header.initial_height).toBe(restart.initial_height)
    expect(Number(header.genesis.initial_height)).toBe(restart.initial_height)
  })

  test('replays from the initial height', async () => {
    const report = await replayFile(seg2)
    expect(report).toMatchObject({
      chainId: 'vna-idx5-2',
      firstHeight: 919,
      lastHeight: 961,
      blocks: 43,
      txs: 33,
      failedTxs: 0,
      events: { txMsg: 143, txAnte: 231, preBlock: 0, beginBlock: 0, endBlock: 18 },
    })
  })
})

describe('classification and integrity checks', () => {
  const ev = (type: string, mode?: string) => ({
    type,
    attributes: mode === undefined ? [{ key: 'a', value: 'b' }] : [{ key: 'mode', value: mode }],
  })

  test('buckets finalize_block_events by mode', () => {
    expect(eventBucket(ev('x'))).toBe('PreBlock')
    expect(eventBucket(ev('x', 'BeginBlock'))).toBe('BeginBlock')
    expect(eventBucket(ev('x', 'EndBlock'))).toBe('EndBlock')
    expect(() => eventBucket(ev('x', 'Other'))).toThrow(/unknown mode/)
  })

  test('a block splits all three buckets', async () => {
    const rec = await firstBlock(seg1, (b) => b.height === 59)
    rec.block_results.finalize_block_events = [
      ev('p'),
      ev('b', 'BeginBlock'),
      ev('e', 'EndBlock'),
      ev('e2', 'EndBlock'),
    ]
    const block = toStubBlock(rec)
    expect([block.preBlock.length, block.beginBlock.length, block.endBlock.length]).toEqual([1, 1, 2])
  })

  test('tx hash is the upper-case SHA-256 of the decoded bytes', () => {
    expect(txHash('')).toBe('E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855')
    expect(txHash('YWJj')).toBe('BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD')
  })

  test('data hash of the empty list and of three leaves (CometBFT merkle)', () => {
    expect(dataHash([])).toBe('E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855')
    expect(dataHash(['YQ==', 'Yg==', 'Yw==']).length).toBe(64)
  })

  test('a tx count that differs from txs_results is rejected', async () => {
    const rec = await firstBlock(seg1, (b) => b.height === 13)
    rec.block_results.txs_results = []
    expect(() => toStubBlock(rec)).toThrow(/1 txs but 0 txs_results/)
  })

  test('altered tx bytes break the block data hash', async () => {
    const rec = await firstBlock(seg1, (b) => b.height === 13)
    const txs = rec.block.block.data.txs ?? []
    txs[0] = `${txs[0].slice(0, -4)}AAAA`
    expect(() => toStubBlock(rec)).toThrow(/data_hash/)
  })

  test('a gap, a chain id switch and a missing header are rejected', async () => {
    const dir = mkdtempSync(path.join(tmpdir(), 'idx5-replay-'))
    try {
      const header = await readHeader(seg1)
      const blocks: RecordedBlock[] = []
      for await (const b of readBlocks(seg1)) {
        blocks.push(b)
        if (blocks.length === 3) break
      }
      const write = (name: string, lines: unknown[]) => {
        const file = path.join(dir, name)
        writeFileSync(file, `${lines.map((l) => JSON.stringify(l)).join('\n')}\n`)
        return file
      }
      await expect(replayFile(write('gap.jsonl', [header, blocks[0], blocks[2]]))).rejects.toThrow(/expected height 2/)
      const other = JSON.parse(JSON.stringify(blocks[0])) as RecordedBlock
      other.block.block.header.chain_id = 'other'
      await expect(replayFile(write('chain.jsonl', [header, other]))).rejects.toThrow(/chain_id other/)
      await expect(replayFile(write('nohead.jsonl', [blocks[0]]))).rejects.toThrow(/line 1 is not a header/)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})

describe.each(RECORDING_SETS)('full recordings (%s)', (_name, full) => {
  test('segment 1 and 2 replay in full', async () => {
    const set = await readRecordingSet(full)
    const one = await replayFile(set.seg1.file)
    expect(one).toMatchObject({
      blocks: set.seg1.blocks,
      txs: set.seg1.txs,
      failedTxs: set.seg1.failedTxs,
      lastHeight: set.seg1.last,
    })
    const exec = (action: string) => set.seg1.actionHeights.get(action) ?? []
    expect(one.msgTypeUrls['/cosmos.group.v1.MsgExec'] ?? 0).toBe(exec('/cosmos.group.v1.MsgExec').length)
    expect(one.msgTypeUrls['/cosmos.authz.v1beta1.MsgExec'] ?? 0).toBe(exec('/cosmos.authz.v1beta1.MsgExec').length)
    const heights = await execHeights(set.seg1.file)
    expect(heights.group).toEqual(exec('/cosmos.group.v1.MsgExec'))
    expect(heights.authz).toEqual(exec('/cosmos.authz.v1beta1.MsgExec'))
    const two = await replayFile(set.seg2.file)
    expect(two).toMatchObject({
      blocks: set.seg2.blocks,
      txs: set.seg2.txs,
      firstHeight: set.seg2.first,
      lastHeight: set.seg2.last,
    })
  })

  test('segment 2 starts right after segment 1 and its genesis is the export', async () => {
    const set = await readRecordingSet(full)
    const one = await replayFile(set.seg1.file)
    const h1 = await readHeader(set.seg1.file)
    const h2 = await readHeader(set.seg2.file)
    const meta = set.exportMeta
    expect(h2.initial_height).toBe(one.lastHeight + 1)
    expect(h2.initial_height).toBe(Number(meta.requested_height) + 1)
    expect(h2.initial_height).toBe(meta.initial_height)
    expect(h1.chain_id).toBe(meta.chain_id)
    expect(h2.chain_id).not.toBe(meta.chain_id)

    type Genesis = {
      chain_id: string
      genesis_time: string
      initial_height: string | number
      app_state: unknown
      validators: unknown
      consensus_params: unknown
    }
    type Export = Omit<Genesis, 'validators' | 'consensus_params'> & {
      consensus: { validators: unknown; params: unknown }
    }
    const exported = JSON.parse(readFileSync(set.exportFile, 'utf8')) as Export
    const genesis = h2.genesis as unknown as Genesis
    // the node reshapes `consensus` into `validators` and `consensus_params`; chain id and genesis time are the only edits
    expect(genesis.chain_id).toBe(h2.chain_id)
    expect(exported.chain_id).toBe(meta.chain_id)
    expect(genesis.genesis_time).not.toBe(exported.genesis_time)
    expect(Number(genesis.initial_height)).toBe(Number(exported.initial_height))
    expect(genesis.app_state).toEqual(exported.app_state)
    expect(genesis.validators).toEqual(exported.consensus.validators)
    expect(genesis.consensus_params).toEqual(exported.consensus.params)
  })
})
