// Live parity of the six params methods with the node; needs docker and the idx5 kit (IDX5_KIT=<kit folder>)
// IDX5_LIVE_CHAIN=<name> starts the chain, runs the journeys that change params, records it and takes it down
// IDX5_LIVE_REUSE=1 uses a chain that is already up and leaves it up
import { execFile } from 'node:child_process'
import { mkdirSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { promisify } from 'node:util'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../src/api/framework/registry'
import { type ApiFixture, openApiFixture } from '../db/api/harness'
import { buildOracle, normalize, PARAMS_MODULES, type ParamsModule } from '../helper/params_oracle'

const chain = process.env.IDX5_LIVE_CHAIN
const reuse = process.env.IDX5_LIVE_REUSE === '1'
const kit = process.env.IDX5_KIT ?? ''
const journeys = (process.env.IDX5_LIVE_JOURNEYS ?? '36 210 714 950 402 901').split(' ')
const exec = promisify(execFile)

const PATHS: Record<ParamsModule, string> = {
  vs: '/v5/verifiable-service/params',
  cs: '/v5/credential-schema/params',
  ac: '/v5/accreditation/params',
  td: '/v5/trust-deposit/params',
  ds: '/v5/distribution/params',
  xr: '/v5/exchange-rate/params',
}

const chainSh = (...args: string[]) => exec('bash', [path.join(kit, 'chain.sh'), ...args], { maxBuffer: 1 << 28 })

interface Difference {
  mod: string
  height: number
  field: string
  node: unknown
  indexer: unknown
}

async function nodeParams(mod: ParamsModule, height: number): Promise<Record<string, unknown>> {
  const url = `localhost:1317/${mod}/v1/params`
  const { stdout } = await exec('docker', [
    'exec',
    `idx5-chain-${chain}`,
    'curl',
    '-s',
    '-H',
    `x-cosmos-block-height: ${height}`,
    url,
  ])
  return JSON.parse(stdout)
}

// JSON with the keys of every object sorted, so that key order never counts
const canon = (v: unknown): string =>
  JSON.stringify(v, (_, x) =>
    x && typeof x === 'object' && !Array.isArray(x)
      ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b)))
      : x
  )

const short = (v: unknown): string => canon(v)?.slice(0, 120) ?? 'undefined'

// one line per module, field and pair of values, with the heights it happened at
function summary(list: Difference[]): string[] {
  const groups = new Map<string, number[]>()
  for (const d of list) {
    const key = `${d.mod}.${d.field} node=${short(d.node)} indexer=${short(d.indexer)}`
    groups.set(key, [...(groups.get(key) ?? []), d.height])
  }
  return [...groups].map(([key, hs]) => `${key} at ${hs.join(',')}`)
}

// Journey 402 fails one of its own checks on a 60 s epoch ("refused updates leave the parameters unchanged"); its
// updates run before that check, so the params it changed are still compared
const tolerated = (process.env.IDX5_LIVE_TOLERATED ?? '402').split(' ')

async function runJourneys(name: string): Promise<void> {
  try {
    await chainSh('run', name, ...journeys)
  } catch (error) {
    const { stdout = '', stderr = '' } = error as { stdout?: string; stderr?: string }
    const failed = [...`${stdout}\n${stderr}`.matchAll(/^\s*FAIL (\d+) /gm)].map((m) => m[1])
    if (failed.length === 0 || failed.some((id) => !tolerated.includes(id))) throw error
  }
}

const live = chain && kit ? describe : describe.skip

live('params methods against the live node (needs IDX5_LIVE_CHAIN and IDX5_KIT, the kit folder)', () => {
  let fx: ApiFixture
  let tip = 0
  let runs = ''
  let recording = ''
  let heights: number[] = []
  let oracle: Awaited<ReturnType<typeof buildOracle>>
  const differences: Difference[] = []
  const byOracle: Difference[] = []

  beforeAll(async () => {
    if (!reuse) {
      await chainSh('up', chain as string, '--epoch-length', '60s')
      await runJourneys(chain as string)
    }
    runs = path.join(kit, '..', 'runs', chain as string)
    mkdirSync(runs, { recursive: true })
    recording = path.join(runs, 'params-parity.jsonl.gz')
    await chainSh('record', chain as string, recording)
    oracle = await buildOracle([recording])
    fx = await openApiFixture({ routes: await loadRoutes(), files: [recording] })
    const state = await fx.t.db('indexer_state').where('id', 1).first('processed_height')
    tip = Number(state.processed_height)
    const set = new Set<number>([1, tip])
    for (const mod of PARAMS_MODULES) {
      for (const h of oracle.updateHeights(mod)) {
        set.add(h)
        set.add(h - 1)
      }
    }
    heights = [...set].filter((h) => h >= 1 && h <= tip).sort((a, b) => a - b)
  }, 3_600_000)

  afterAll(async () => {
    await fx?.close()
    if (!reuse) await chainSh('down', chain as string)
  }, 300_000)

  test('there are params updates to compare', () => {
    const updates = PARAMS_MODULES.flatMap((m) => oracle.updateHeights(m))
    expect(updates.length).toBeGreaterThan(5)
    expect(heights.length).toBeGreaterThan(10)
  })

  test('every method equals the node at each update height, the block before and the tip', async () => {
    for (const mod of PARAMS_MODULES) {
      for (const height of heights) {
        const reply = await fx.get(PATHS[mod], { 'at-block-height': String(height) })
        expect(reply.status).toBe(200)
        const body = reply.json as { params: Record<string, unknown>; pending_tu_decay_rate?: unknown }
        // the recording alone: genesis plus the events
        const expected = oracle.at(mod, height)
        for (const field of Object.keys({ ...expected.params, ...body.params })) {
          if (canon(body.params[field]) !== canon(expected.params[field])) {
            byOracle.push({ mod, height, field, node: expected.params[field], indexer: body.params[field] })
          }
        }
        if (mod === 'td' && body.pending_tu_decay_rate !== expected.pending) {
          byOracle.push({
            mod,
            height,
            field: 'pending_tu_decay_rate',
            node: expected.pending,
            indexer: body.pending_tu_decay_rate,
          })
        }
        if (mod === 'ds') continue
        const node = await nodeParams(mod, height)
        const nodeFields = normalize((node.params ?? {}) as Record<string, unknown>)
        for (const field of Object.keys({ ...nodeFields, ...body.params })) {
          if (canon(body.params[field]) !== canon(nodeFields[field])) {
            differences.push({ mod, height, field, node: nodeFields[field], indexer: body.params[field] })
          }
        }
        if (mod === 'td' && canon(body.pending_tu_decay_rate) !== canon(node.pending_tu_decay_rate)) {
          differences.push({
            mod,
            height,
            field: 'pending_tu_decay_rate',
            node: node.pending_tu_decay_rate,
            indexer: body.pending_tu_decay_rate,
          })
        }
      }
    }
    writeFileSync(
      path.join(runs, 'params-parity-diffs.json'),
      JSON.stringify({ heights, byOracle, differences }, null, 1)
    )
    expect(summary(byOracle)).toEqual([])
    expect(summary(differences)).toEqual([])
  }, 1_800_000)
})
