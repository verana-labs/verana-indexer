import { readFileSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { loadRegistry } from '../../../../src/core/registry'
import { M3B_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(600000)

// The routes over the state the indexer builds from the m3b recording, at the blocks where the kit inventory
// (ca-flips.tsv) finds the evaluation changing its answer

const FILES = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M3B_DIR, f))

let fx: ApiFixture
let firstOf: number[]
const flips = readFileSync(path.join(M3B_DIR, 'ca-flips.tsv'), 'utf8')
  .trim()
  .split('\n')
  .slice(1)
  .map((line) => {
    const f = line.split('\t')
    return { kind: f[0], key: f[1], height: Number(f[2]), before: f[4], after: f[5] }
  })
const heights = new Set<number>()

beforeAll(async () => {
  fx = await openApiFixture({ files: FILES, registry: await loadRegistry(), routes: await loadRoutes() })
  firstOf = await Promise.all(FILES.map((f) => new RecordingSource(f).firstHeight()))
  for (const b of await fx.t.db('blocks').select('height')) heights.add(Number(b.height))
}, 600000)
afterAll(async () => fx?.close())

const py = (v: unknown): string => (typeof v === 'boolean' ? (v ? 'True' : 'False') : String(v))
const tuple = (values: unknown[]): string => `(${values.map(py).join(', ')})`
const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })

async function ecosystemTuple(key: string, h: number): Promise<string> {
  const [e, c] = key.split('/')
  const reply = await fx.get(`/v5/governance-framework/check-acceptance?ecosystem_id=${e}&corporation_id=${c}`, at(h))
  expect(reply.status).toBe(200)
  const r = reply.json
  return tuple([r.accepted, r.in_grace, r.passes, r.version_in_force])
}

async function networkTuple(key: string, h: number): Promise<string> {
  const reply = await fx.get(`/v5/corporation/get/${key.replace('corp ', '')}?gf_data=NONE`, at(h))
  expect(reply.status).toBe(200)
  return tuple([reply.json.corporation.ngf_pending, reply.json.corporation.ngf_in_grace])
}

describe('the routes over the m3b recording at the flips of the kit inventory', () => {
  test('the inventory holds 151 flips', () => {
    expect(flips).toHaveLength(151)
  })

  test('Check Acceptance gives the tuple of the inventory after each ecosystem flip and before it', async () => {
    const rows = flips.filter((f) => f.kind === 'ecosystem')
    expect(rows.length).toBeGreaterThan(0)
    for (const f of rows) {
      expect({ f, got: await ecosystemTuple(f.key, f.height) }).toEqual({ f, got: f.after })
      if (f.before !== 'row' && heights.has(f.height - 1) && f.height !== firstOf[1])
        expect({ f, got: await ecosystemTuple(f.key, f.height - 1) }).toEqual({ f, got: f.before })
    }
  })

  test('the corporation has the pending and grace flags of the inventory after each network flip and before it', async () => {
    const rows = flips.filter((f) => f.kind === 'network')
    expect(rows.length).toBeGreaterThan(0)
    for (const f of rows) {
      expect({ f, got: await networkTuple(f.key, f.height) }).toEqual({ f, got: f.after })
      if (f.before !== 'row' && heights.has(f.height - 1) && f.height !== firstOf[1])
        expect({ f, got: await networkTuple(f.key, f.height - 1) }).toEqual({ f, got: f.before })
    }
  })
})
