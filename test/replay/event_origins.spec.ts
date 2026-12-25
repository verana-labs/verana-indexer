import { readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { moduleOfEvent, VPR_MODULES } from '../../src/core/apply/event_key'
import { splitBlockWithProposals } from '../../src/core/batch/split'
import { createCodecs, decodeBlock } from '../../src/core/decode'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { genesisMsg } from '../../src/core/genesis/seed'
import type { DecodedBlock, Origin, ProposalRecord } from '../../src/core/types'
import { blk, T0, tx, vev } from '../fixtures/core/apply/blocks'
import { RECORDING_SETS } from '../helper/recordings'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')

type Table = Map<string, Set<string>>

// R22: `module/type` to the origins of its Event table rows (several rows of one event are united)
function loadTable(): Table {
  const [head, ...lines] = readFileSync(path.join(fixtures, 'events.tsv'), 'utf8')
    .split('\n')
    .filter((l) => l.trim() !== '')
  const cols = head.split('\t')
  const [mi, ti, oi, si] = ['module', 'type', 'origins', 'status'].map((n) => cols.indexOf(n))
  const table: Table = new Map()
  for (const line of lines) {
    const f = line.split('\t')
    if (f[ti] === '(none)' || (f[si] === 'skip' && f[oi] === 'skip')) continue
    const key = `${f[mi]}/${f[ti]}`
    const origins = table.get(key) ?? new Set<string>()
    for (const o of f[oi].split(',')) origins.add(o)
    table.set(key, origins)
  }
  return table
}

// The table names the VPR modules and `sdk` for the events of every other module
const rowKey = (module: string, type: string): string => (VPR_MODULES.has(module) ? `${module}/${type}` : `sdk/${type}`)

// Events a batch holds that its origin may not hold by the table, as `<row> <origin>`, with their count. PreBlock and
// BeginBlock events have origin END_BLOCK.
function violations(blocks: DecodedBlock[], proposals: Map<string, ProposalRecord>, table: Table) {
  const bad = new Map<string, number>()
  let checked = 0
  const origins = new Set<Origin>()
  for (const block of blocks) {
    const split = splitBlockWithProposals(block, { proposal: (id) => proposals.get(id) ?? null })
    for (const [id, rec] of split.proposals) proposals.set(id, rec)
    for (const batch of split.batches) {
      for (const ev of batch.events) {
        const key = rowKey(moduleOfEvent(ev), ev.type)
        const allowed = table.get(key)
        if (!allowed) continue
        checked++
        origins.add(batch.origin)
        if (!allowed.has(batch.origin)) bad.set(`${key} ${batch.origin}`, (bad.get(`${key} ${batch.origin}`) ?? 0) + 1)
      }
    }
  }
  return { bad, checked, origins }
}

async function recorded(files: string[]) {
  const codecs = createCodecs()
  const proposals = new Map<string, ProposalRecord>()
  const table = loadTable()
  const out = { bad: new Map<string, number>(), checked: 0, origins: new Set<Origin>() }
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    const state = header.genesis.app_state as {
      group?: { proposals?: { id: string; group_policy_address?: string; messages?: never[] }[] }
    }
    for (const p of state?.group?.proposals ?? []) {
      proposals.set(String(p.id), {
        messages: (p.messages ?? []).map(genesisMsg),
        policy: p.group_policy_address ?? null,
      })
    }
    const blocks: DecodedBlock[] = []
    for await (const raw of source.scan()) blocks.push(decodeBlock(raw, header.chain_id, codecs))
    const r = violations(blocks, proposals, table)
    for (const [k, n] of r.bad) out.bad.set(k, (out.bad.get(k) ?? 0) + n)
    out.checked += r.checked
    for (const o of r.origins) out.origins.add(o)
  }
  return out
}

describe('R22 the origin of every event is one the Event table allows', () => {
  const table = loadTable()

  test('the table holds the united origins of an event listed twice', () => {
    expect([...(table.get('gf/increase_active_governance_framework_version') as Set<string>)].sort()).toEqual([
      'PROPOSAL',
      'TX',
    ])
  })

  test('a credential_issuance in the EndBlock bucket, or in a PreBlock or BeginBlock one, is reported', () => {
    const issuance = vev('credential_issuance', {}, null, { module: 'ac', mode: 'EndBlock' })
    const begin = vev('credential_issuance', {}, null, { module: 'ac', mode: 'BeginBlock' })
    const pre = vev('credential_issuance', {}, null, { module: 'ac', mode: 'PreBlock' })
    const r = violations([blk(1, T0, { endBlock: [issuance], beginBlock: [begin], preBlock: [pre] })], new Map(), table)
    expect(r.checked).toBe(3)
    expect([...r.bad]).toEqual([['ac/credential_issuance END_BLOCK', 3]])
  })

  test('the same event in a signed message is not reported', () => {
    const r = violations(
      [blk(1, T0, { txs: [tx([vev('credential_issuance', {}, 0, { module: 'ac' })])] })],
      new Map(),
      table
    )
    expect(r.checked).toBe(1)
    expect(r.bad.size).toBe(0)
  })

  test('an event of another module is looked up as an sdk row', () => {
    const r = violations(
      [blk(1, T0, { endBlock: [vev('complete_unbonding', {}, null, { module: null, mode: 'EndBlock' })] })],
      new Map(),
      table
    )
    expect([r.checked, r.bad.size]).toEqual([1, 0])
  })

  test('the slices of both recordings: no origin outside the table', async () => {
    const r = await recorded([path.join(fixtures, 'seg1-cut.jsonl.gz'), path.join(fixtures, 'seg2.jsonl.gz')])
    expect(r.checked).toBeGreaterThan(1000)
    expect([...r.origins].sort()).toEqual(['END_BLOCK', 'PROPOSAL', 'TX'])
    expect([...r.bad]).toEqual([])
  })

  test.each(RECORDING_SETS)('both full recordings: no origin outside the table (%s)', async (name, dir) => {
    const r = await recorded([path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')])
    expect(r.checked).toBeGreaterThan(
      name === 'm3a'
        ? 2500
        : name === 'm7'
          ? 3000
          : name === 'm3b' || name === 'm4' || name === 'm5a1' || name === 'm6'
            ? 4000
            : name === 'm5a2' || name === 'm5b'
              ? 7000
              : 9000
    )
    expect([...r.bad]).toEqual([])
  })
})
