import { existsSync, readFileSync } from 'node:fs'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { getConfigForEnv } from '../../src/knexfile'
import { syncRecording } from '../helper/api_harness'
import { M0_DIR, M5A1_DIR, M5A1_SYNTHETIC_DIR } from '../helper/recordings'

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

const lines = (file: string): string[] => gunzipSync(readFileSync(file)).toString('utf8').split('\n').filter(Boolean)
const heightOf = (line: string): number => Number(/"height":\s*(\d+)/.exec(line)?.[1])

let dir: string

beforeAll(async () => {
  dir = await mkdtemp(path.join(tmpdir(), 'idx5-cont-'))
})
afterAll(async () => {
  await rm(dir, { recursive: true, force: true })
})

async function writeGz(name: string, content: string[]): Promise<string> {
  const file = path.join(dir, name)
  await mkdir(path.dirname(file), { recursive: true })
  await writeFile(file, gzipSync(`${content.join('\n')}\n`))
  return file
}

const state = async (name: string) => {
  const db = databaseOf(name)
  try {
    const row = await db('indexer_state').where('id', 1).first()
    const segments = await db('segments')
      .orderBy('seq')
      .select('seq', 'chain_id', 'kind', 'initial_height', 'genesis_time_ns', 'last_height')
    const blocks = await db('blocks').count('* as n').first()
    const items = await db('activity_items').count('* as n').first()
    return {
      processed: String(row.processed_height),
      segments,
      blocks: String((blocks as { n: string }).n),
      items: String((items as { n: string }).n),
      stopped: row.stopped_reason,
    }
  } finally {
    await db.destroy()
  }
}

describe('a continuation file without a genesis', () => {
  let split: { prefix: string; rest: string; cut: number; last: number; header: Record<string, unknown> }

  beforeAll(async () => {
    const all = lines(path.join(M0_DIR, 'seg1.jsonl.gz'))
    const header = JSON.parse(all[0]) as { chain_id: string; initial_height: number }
    const blocks = all.slice(1)
    const cut = heightOf(blocks[Math.floor(blocks.length / 2)])
    const last = heightOf(blocks[blocks.length - 1])
    const before = blocks.filter((l) => heightOf(l) <= cut)
    const after = blocks.filter((l) => heightOf(l) > cut)
    const prefix = await writeGz('prefix.jsonl.gz', [all[0], ...before])
    const note = { kind: 'header', chain_id: header.chain_id, initial_height: cut + 1, after_height: cut }
    const rest = await writeGz('rest.jsonl.gz', [JSON.stringify(note), ...after])
    split = { prefix, rest, cut, last, header }
  }, 120000)

  test('the source reports it, and a recording with a genesis reports none', async () => {
    const part = new RecordingSource(split.rest)
    expect(await part.continuation()).toEqual({ chainId: split.header.chain_id, afterHeight: split.cut })
    await expect(part.genesis()).rejects.toThrow(/continuation/)
    expect(await part.firstHeight()).toBe(split.cut + 1)
    expect(await new RecordingSource(split.prefix).continuation()).toBeNull()
  })

  test('the header may leave out after_height, and the file may be written with spaces after the colons', async () => {
    const lineOne = lines(split.rest)[1]
    const spaced = lineOne.replace('{"kind":"block","height":', '{"kind": "block", "height": ')
    const file = await writeGz('spaced.jsonl.gz', [
      JSON.stringify({ kind: 'header', chain_id: split.header.chain_id, initial_height: split.cut + 1 }),
      spaced,
    ])
    const source = new RecordingSource(file)
    expect(await source.continuation()).toEqual({ chainId: split.header.chain_id, afterHeight: split.cut })
    expect(await source.latestHeight()).toBe(split.cut + 1)
    const seen: number[] = []
    for await (const b of source.blocks(split.cut + 1, split.cut + 1)) seen.push(b.height)
    expect(seen).toEqual([split.cut + 1])
  })

  test('the prefix and the continuation give the state of the whole recording', async () => {
    await syncRecording('m5a1_cont_full', path.join(M0_DIR, 'seg1.jsonl.gz'))
    await syncRecording('m5a1_cont_split', split.prefix)
    const mid = await state('m5a1_cont_split')
    expect(mid.processed).toBe(String(split.cut))
    await syncRecording('m5a1_cont_split', split.rest)
    const full = await state('m5a1_cont_full')
    const joined = await state('m5a1_cont_split')
    expect(joined).toEqual(full)
    expect(joined.processed).toBe(String(split.last))
    expect(joined.segments).toHaveLength(1)
  }, 300000)

  test('it is refused on a database that has nothing synced, on another chain and past a gap', async () => {
    await expect(syncRecording('m5a1_cont_empty', split.rest)).rejects.toThrow(/stopped/)
    expect((await state('m5a1_cont_empty')).processed).toBe('0')

    const other = await writeGz('other.jsonl.gz', [
      JSON.stringify({ kind: 'header', chain_id: 'another-1', initial_height: split.cut + 1, after_height: split.cut }),
      ...lines(split.rest).slice(1),
    ])
    await syncRecording('m5a1_cont_other', split.prefix)
    await expect(syncRecording('m5a1_cont_other', other)).rejects.toThrow(/stopped/)
    expect((await state('m5a1_cont_other')).processed).toBe(String(split.cut))

    const gap = await writeGz('gap.jsonl.gz', [
      JSON.stringify({
        kind: 'header',
        chain_id: split.header.chain_id,
        initial_height: split.cut + 3,
        after_height: split.cut + 2,
      }),
      ...lines(split.rest).slice(3),
    ])
    await syncRecording('m5a1_cont_gap', split.prefix)
    await expect(syncRecording('m5a1_cont_gap', gap)).rejects.toThrow(/stopped/)
    expect((await state('m5a1_cont_gap')).processed).toBe(String(split.cut))
  }, 300000)
})

// The M5a1 recording is committed; the M5a2 one is a kit recording and a folder with the same files is read when it is named
const M5A1 = { seg: M5A1_DIR, synthetic: M5A1_SYNTHETIC_DIR }
const M5A2 = { seg: process.env.IDX5_M5A2_RECORDINGS_DIR, synthetic: process.env.IDX5_M5A2_SYNTHETIC_DIR }
const have = (...files: (string | undefined)[]): boolean => files.every((f) => f !== undefined && existsSync(f))
const kit = (set: { seg?: string; synthetic?: string }, file: string) => [
  set.seg && path.join(set.seg, 'seg1.jsonl.gz'),
  set.synthetic && path.join(set.synthetic, file),
]

describe('the kit continuations', () => {
  const skipped = path.join(M5A1.synthetic ?? '', 'blocks-expire-skipped.jsonl.gz')
  const run = (ok: boolean) => (ok ? test : test.skip)

  run(have(...kit(M5A1, 'blocks-expire-skipped.jsonl.gz')))(
    'the skipped sweep continues the M5a1 chain from block 589, and its event is handled by ac',
    async () => {
      await syncRecording('m5a1_kit_skipped', path.join(M5A1.seg as string, 'seg1.jsonl.gz'), { to: 588 })
      expect((await state('m5a1_kit_skipped')).processed).toBe('588')
      await syncRecording('m5a1_kit_skipped', skipped)
      const after = await state('m5a1_kit_skipped')
      expect(after.processed).toBe('590')
      expect(after.segments).toHaveLength(1)
      const db = databaseOf('m5a1_kit_skipped')
      try {
        const skips = await db('event_skips').where({ event_module: 'ac', event_type: 'expire_accreditation_skipped' })
        expect(skips).toEqual([])
        const seen = await db('activity_items').where({
          entity_type: 'ACCREDITATION',
          event_type: 'expire_accreditation_skipped',
        })
        expect(seen.length).toBeGreaterThan(0)
      } finally {
        await db.destroy()
      }
    },
    300000
  )

  // blocks-mint-zero repeats the group proposal id of the transaction it copies (226, voted at block 1363), which the
  // group tables refuse a second time: the copy gets a free id
  const renumbered = async (file: string): Promise<string> => {
    const text = lines(path.join(M5A2.synthetic as string, file)).map((l) => l.replaceAll('\\"226\\"', '\\"9226\\"'))
    return writeGz(`kit-${file}`, text)
  }

  for (const [file, last] of [
    ['blocks-close-errors.jsonl.gz', 1433],
    ['blocks-mint-zero.jsonl.gz', 1432],
  ] as const) {
    run(have(...kit(M5A2, file)))(
      `${file} continues the M5a2 chain after block 1431`,
      async () => {
        const name = `m5a1_kit_${file.replace(/\W/g, '_')}`
        await syncRecording(name, path.join(M5A2.seg as string, 'seg1.jsonl.gz'))
        expect((await state(name)).processed).toBe('1431')
        await syncRecording(
          name,
          file === 'blocks-mint-zero.jsonl.gz' ? await renumbered(file) : path.join(M5A2.synthetic as string, file)
        )
        const after = await state(name)
        expect(after.processed).toBe(String(last))
        expect(after.segments).toHaveLength(1)
      },
      600000
    )
  }
})
