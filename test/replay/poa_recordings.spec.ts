import { existsSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { dispatchKey, VPR_MODULES } from '../../src/core/apply/event_key'
import { createCodecs, decodeBlock } from '../../src/core/decode'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { buildRegistry } from '../../src/core/registry'
import { defineModule } from '../../src/core/types'
import poa from '../../src/modules/poa'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb } from '../db/core/harness'
import { stubGroup } from '../db/modules/poa/_support'
import { M2_RECORDINGS_DIR, RECORDINGS_DIR } from '../helper/recordings'

const m0 = RECORDINGS_DIR
const m2 = M2_RECORDINGS_DIR
const files = (dir: string | undefined): string[] =>
  dir && existsSync(dir)
    ? readdirSync(dir)
        .filter((f) => /^seg\d+\.jsonl\.gz$/.test(f))
        .sort()
        .map((f) => path.join(dir, f))
    : []

// Skips every VPR event of the recordings that is not poa's, so only the validator module acts
async function otherEvents(list: string[]) {
  const codecs = createCodecs()
  const skips = new Set<string>()
  const counts = new Map<string, number>()
  for (const file of list) {
    const source = new RecordingSource(file)
    const chainId = (await source.header()).chain_id
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, chainId, codecs)
      const all = [...block.preBlock, ...block.beginBlock, ...block.endBlock, ...block.txs.flatMap((t) => t.events)]
      for (const ev of all) {
        const key = dispatchKey(ev)
        counts.set(key, (counts.get(key) ?? 0) + 1)
        if (VPR_MODULES.has(key.split('/')[0]) && !poa.handlers[key] && !poa.skips.includes(key)) skips.add(key)
      }
    }
  }
  const module = defineModule({
    name: 'recorded',
    entities: [],
    handlers: {},
    skips: [...skips].sort(),
    seedAfter: [],
    ticks: [],
  })
  return { module, counts }
}

async function replay(list: string[]) {
  const { module, counts } = await otherEvents(list)
  const t = await openTestDb({}, [...poa.entities])
  const results = await replayRecordings({
    db: t.db,
    registry: buildRegistry([module, stubGroup, poa]),
    files: list,
    commitBlocks: 500,
  })
  return { t, results, counts }
}

const dump = async (t: Awaited<ReturnType<typeof replay>>['t']) => ({
  seats: await t.db('validator_seat_v').orderBy(['entry_id', 'valid_from']),
  keys: await t.db('validator_keys').orderBy('consensus_address'),
  items: (await t.db('activity_items').where('entity_type', 'VALIDATOR').orderBy('id')).map(
    (r: Record<string, unknown>) => r
  ),
})

const VALIDATOR_EVENTS = /^(poa|staking|slashing)\//

// Every add_validator and remove_validator of the recordings is one VALIDATOR item
async function expectOneItemPerEvent(r: Awaited<ReturnType<typeof replay>>) {
  expect(r.results.every((x) => x.status === 'done')).toBe(true)
  const count = async (type: string) =>
    Number((await r.t.db('activity_items').where({ entity_type: 'VALIDATOR', event_type: type }).count('* as n'))[0].n)
  expect(await count('add_validator')).toBe(r.counts.get('poa/add_validator') ?? 0)
  expect(await count('remove_validator')).toBe(r.counts.get('poa/remove_validator') ?? 0)
}

describe('validators over the recordings of IDX5_RECORDINGS_DIR (A8 N16)', () => {
  const run = m0 && files(m0).length === 2 ? test : test.skip
  run(
    'without validator events: the genesis validator is one seat with one GENESIS item, the restart writes nothing; with them: one item per event; deterministic',
    async () => {
      const list = files(m0)
      const a = await replay(list)
      const b = await replay(list)
      try {
        const withEvents = [...a.counts.keys()].some((k) => VALIDATOR_EVENTS.test(k))
        if (withEvents) {
          await expectOneItemPerEvent(a)
        } else {
          expect(a.results.map((r) => [r.status, r.error])).toEqual([
            ['done', null],
            ['done', null],
          ])
          const seats = await a.t.db('validator_seat_v')
          expect(seats).toHaveLength(1)
          expect(seats[0]).toMatchObject({
            status: 'SEATED',
            jailed: false,
            added_height: '1',
            valid_from: '1',
            valid_to: null,
            tokens: { denom: 'uvna', amount: '1000000' },
          })
          const keys = await a.t.db('validator_keys')
          expect(keys).toHaveLength(1)
          expect(keys[0].account).toMatch(/^verana1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs9v9a3a$/)
          const items = await a.t.db('activity_items').where('entity_type', 'VALIDATOR')
          expect(items.map((i: { origin: string; height: string }) => [i.origin, i.height])).toEqual([['GENESIS', '1']])
        }
        expect(await dump(a.t)).toEqual(await dump(b.t))
      } finally {
        await a.t.close()
        await b.t.close()
      }
    },
    120_000
  )
})

describe('validators over the m2 recordings, when present', () => {
  const run = files(m2).length > 0 ? test : test.skip
  run(
    'every add_validator and remove_validator of the recording is one VALIDATOR item',
    async () => {
      const r = await replay(files(m2))
      try {
        await expectOneItemPerEvent(r)
      } finally {
        await r.t.close()
      }
    },
    300_000
  )
})
