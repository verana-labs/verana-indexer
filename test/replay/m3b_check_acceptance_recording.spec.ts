import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { type Flip, replay } from '../helper/gf_replay_model'
import { M3B_DIR } from '../helper/recordings'

// Check Acceptance over the state the m3b recording leaves block by block, against the flips the kit inventory found
// from the events (`ca-flips.tsv`)

const key = (f: Flip): string => [f.height, f.kind, f.key, f.before, f.after].join('|')

describe('Check Acceptance against the m3b flips', () => {
  const folder = M3B_DIR

  test('the evaluation changes its answer at the same blocks, for the same pairs, with the same tuples', async () => {
    const want = readFileSync(path.join(folder, 'ca-flips.tsv'), 'utf8')
      .trim()
      .split('\n')
      .slice(1)
      .map((line) => {
        const f = line.split('\t')
        return { height: Number(f[2]), kind: f[0] as Flip['kind'], key: f[1], before: f[4], after: f[5] }
      })
    const got: Flip[] = []
    await replay([path.join(folder, 'seg1.jsonl.gz'), path.join(folder, 'seg2.jsonl.gz')], (s) => got.push(...s.flips))
    expect(want).toHaveLength(151)
    expect(got.map(key).sort()).toEqual(want.map(key).sort())
  })

  test('11 of the ecosystem flips are caused by time alone, with no event in the block', async () => {
    const time = readFileSync(path.join(folder, 'ca-flips.tsv'), 'utf8')
      .trim()
      .split('\n')
      .filter((l) => l.split('\t')[6].startsWith('time'))
    expect(time).toHaveLength(11)
    const got: Flip[] = []
    await replay([path.join(folder, 'seg1.jsonl.gz'), path.join(folder, 'seg2.jsonl.gz')], (s) => got.push(...s.flips))
    for (const line of time) {
      const f = line.split('\t')
      expect(got.some((x) => x.kind === 'ecosystem' && x.key === f[1] && x.height === Number(f[2]))).toBe(true)
    }
  })
})
