import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { parseTimeNs } from '../../src/core/decode/time'
import { loadRegistry } from '../../src/core/registry'
import { sameMessages } from '../../src/modules/group/genesis'
import { membersAt } from '../../src/modules/group/members'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { openGroupApi } from '../db/modules/group/api_fixture'
import type { Row } from '../db/modules/group/scenario'
import { M2_RECORDINGS_DIR } from '../helper/recordings'
import { expectRegistryShape } from '../helper/registry_shape'
import { replay as decodeFile } from './helpers'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')
const dir = M2_RECORDINGS_DIR

const EVENTS = [
  'EventCreateGroup',
  'EventCreateGroupPolicy',
  'EventUpdateGroup',
  'EventUpdateGroupPolicy',
  'EventLeaveGroup',
  'EventSubmitProposal',
  'EventVote',
  'EventWithdrawProposal',
  'EventExec',
  'EventProposalPruned',
  'EventTallyError',
].map((n) => `cosmos.group.v1.${n}`)

type Json = Row

async function open(files: string[]): Promise<TestDb> {
  const registry = await loadRegistry()
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  expect(results.map((r) => [r.status, r.error])).toEqual(files.map(() => ['done', null]))
  return t
}

// Every x/group event of the recordings, from successful transactions and the block buckets
async function recorded(files: string[]): Promise<Map<string, number>> {
  const counts = new Map<string, number>()
  for (const file of files) {
    const { blocks } = await decodeFile(file)
    for (const b of blocks) {
      const events = [
        ...b.preBlock,
        ...b.beginBlock,
        ...b.txs.filter((t) => t.code === 0).flatMap((t) => t.events),
        ...b.endBlock,
      ]
      for (const e of events) if (EVENTS.includes(e.type)) counts.set(e.type, (counts.get(e.type) ?? 0) + 1)
    }
  }
  return counts
}

// Each handled event is one item of its entity, and each event the module does not surface is counted
async function expectClosedWorld(t: TestDb, files: string[]): Promise<void> {
  const counts = await recorded(files)
  const items = (await t
    .db('activity_items')
    .whereIn('entity_type', ['GROUP', 'GROUP_PROPOSAL'])
    .whereNot('origin', 'GENESIS')
    .groupBy('event_type', 'entity_type')
    .select('event_type', 'entity_type')
    .count('* as n')) as { event_type: string; entity_type: string; n: string }[]
  const skips = (await t.db('event_skips').where('event_module', 'group').select('event_type', 'kind', 'count')) as {
    event_type: string
    kind: string
    count: string
  }[]
  expect(skips.every((s) => s.kind === 'OTHER')).toBe(true)
  for (const type of EVENTS) {
    const handled = items.filter((i) => i.event_type === type).reduce((n, i) => n + Number(i.n), 0)
    const dropped = skips.filter((s) => s.event_type === type).reduce((n, s) => n + Number(s.count), 0)
    expect([type, handled + dropped]).toEqual([type, counts.get(type) ?? 0])
  }
  const entity = (type: string) => items.find((i) => i.event_type === type)?.entity_type
  for (const type of EVENTS) {
    if (!counts.get(type)) continue
    const want = /Proposal|Vote|Exec|Tally/.test(type) && !/Group/.test(type) ? 'GROUP_PROPOSAL' : 'GROUP'
    const got = entity(type)
    if (got !== undefined) expect([type, got]).toEqual([type, want])
  }
}

const canon = (v: unknown): string =>
  JSON.stringify(v, (_k, x) =>
    x && typeof x === 'object' && !Array.isArray(x) ? Object.fromEntries(Object.entries(x).sort()) : x
  )

// The indexed state at `height` equals the group state of the export taken there, for the groups it surfaces
async function expectMatchesExport(db: Knex, file: string, height: number): Promise<void> {
  const exported = JSON.parse(readFileSync(file, 'utf8')).app_state.group as Json
  const policyOf = new Map<string, Json>((exported.group_policies as Json[]).map((p) => [String(p.group_id), p]))
  const mapped = (await db('policy_map').whereNotNull('anchored_height')) as Json[]
  const anchored = new Set(mapped.map((r) => r.policy_address as string))
  const at = (q: Knex.QueryBuilder) =>
    q.where('valid_from', '<=', height).andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', height))

  let groups = 0
  for (const g of exported.groups as Json[]) {
    const p = policyOf.get(String(g.id))
    if (!p || !anchored.has(String(p.address).toLowerCase())) continue
    groups++
    const row = (await at(db('group_state_v').where('entry_id', String(g.id))).first()) as Json
    expect(row).toBeDefined()
    expect({
      version: row.version,
      total_weight: row.total_weight,
      metadata: row.metadata,
      created_at: BigInt(row.created_at),
      policy_address: row.policy_address,
      policy_version: row.policy_version,
      policy_metadata: row.policy_metadata,
      policy_created_at: BigInt(row.policy_created_at),
    }).toEqual({
      version: String(g.version),
      total_weight: String(g.total_weight),
      metadata: g.metadata,
      created_at: parseTimeNs(g.created_at),
      policy_address: p.address,
      policy_version: String(p.version),
      policy_metadata: p.metadata,
      policy_created_at: parseTimeNs(p.created_at),
    })
    expect(canon(row.decision_policy)).toBe(canon(p.decision_policy))
    const wanted = (exported.group_members as Json[])
      .filter((m) => String(m.group_id) === String(g.id))
      .map((m) => [m.member.address, m.member.weight, m.member.metadata, parseTimeNs(m.member.added_at)])
      .sort()
    const have = (await membersAt(db, Number(g.id), height))
      .map((m) => [m.address, m.weight, m.metadata, m.addedAt])
      .sort()
    expect(have).toEqual(wanted)
  }
  expect(groups).toBeGreaterThan(0)

  let proposals = 0
  for (const p of exported.proposals as Json[]) {
    if (!anchored.has(String(p.group_policy_address).toLowerCase())) continue
    proposals++
    const row = (await at(db('group_proposal_v').where('entry_id', String(p.id))).first()) as Json
    expect([p.id, row !== undefined]).toEqual([p.id, true])
    expect({
      status: row.status,
      executor_result: row.executor_result,
      tally: canon(row.final_tally_result),
      voting_period_end: BigInt(row.voting_period_end),
      submit_time: BigInt(row.submit_time),
      group_version: row.group_version,
      group_policy_version: row.group_policy_version,
      proposers: row.proposers,
      title: row.title,
      summary: row.summary,
      metadata: row.metadata,
    }).toEqual({
      status: p.status,
      executor_result: p.executor_result,
      tally: canon({
        yes_count: p.final_tally_result.yes_count ?? '0',
        abstain_count: p.final_tally_result.abstain_count ?? '0',
        no_count: p.final_tally_result.no_count ?? '0',
        no_with_veto_count: p.final_tally_result.no_with_veto_count ?? '0',
      }),
      voting_period_end: parseTimeNs(p.voting_period_end),
      submit_time: parseTimeNs(p.submit_time),
      group_version: String(p.group_version),
      group_policy_version: String(p.group_policy_version),
      proposers: p.proposers,
      title: p.title,
      summary: p.summary,
      metadata: p.metadata,
    })
    expect([p.id, sameMessages(row.messages, p.messages)]).toEqual([p.id, true])
  }
  // a proposal still open in the index is open in the export
  const open = (await at(db('group_proposal_v').where('status', 'PROPOSAL_STATUS_SUBMITTED'))) as Json[]
  const exportedIds = new Set((exported.proposals as Json[]).map((p) => String(p.id)))
  for (const r of open) expect([r.entry_id, exportedIds.has(String(r.entry_id))]).toEqual([r.entry_id, true])

  for (const v of exported.votes as Json[]) {
    if (!(await db('group_proposal_v').where('entry_id', String(v.proposal_id)).first())) continue
    const row = (await db('group_votes')
      .where({ proposal_id: String(v.proposal_id), voter: String(v.voter).toLowerCase() })
      .first()) as Json
    expect([v.proposal_id, v.voter, row?.option]).toEqual([v.proposal_id, v.voter, v.option])
  }
  expect(proposals).toBeGreaterThan(0)
}

// Every group, proposal and vote the API serves has the shape of the registry
async function expectApiShapes(t: TestDb): Promise<void> {
  const api = await openGroupApi({ t })
  try {
    const proposals = (
      await api.get(`/v5/group/proposals?limit=1024&vote_of=${toBech32('verana', new Uint8Array(20).fill(7))}`)
    ).json.proposals as Json[]
    expect(proposals.length).toBeGreaterThan(0)
    for (const p of proposals) expectRegistryShape('Proposal', p, { milestone: 'M2' })
    const corporations = (await t.db('policy_map').whereNotNull('corporation_id').select('corporation_id')) as Json[]
    for (const c of corporations.slice(0, 20)) {
      const res = await api.get(`/v5/group/get/${c.corporation_id}`)
      expect(res.status).toBe(200)
      expectRegistryShape('CorporationGroup', res.json.group, { milestone: 'M2' })
    }
    const votes = (await api.get('/v5/group/votes?proposal_id=1')).json.votes as Json[]
    for (const v of votes) expectRegistryShape('Vote', v, { milestone: 'M2' })
  } finally {
    await api.close()
  }
}

describe('x/group over the recordings', () => {
  test('the committed segment: every handled event is one item, the others are counted', async () => {
    const files = [path.join(fixtures, 'seg1-cut.jsonl.gz')]
    const t = await open(files)
    try {
      await expectClosedWorld(t, files)
      const kinds = (await t
        .db('activity_items')
        .whereIn('entity_type', ['GROUP', 'GROUP_PROPOSAL'])
        .whereNot('origin', 'GENESIS')
        .select('origin')
        .count('* as n')
        .groupBy('origin')) as Json[]
      expect(kinds.map((k) => k.origin).sort()).toEqual(['PROPOSAL', 'TX'])
    } finally {
      await t.close()
    }
  }, 300000)

  test('the recordings: closed world, the state at the export height equals the export, the restart compare is clean', async () => {
    const root = dir
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(root, f)).filter((f) => existsSync(f))
    const exportFile = readdirSync(root).find((f) => /^export-\d+\.json$/.test(f))
    if (!exportFile) throw new Error(`no export in ${root}`)
    const exportHeight = Number(/\d+/.exec(exportFile)?.[0])
    const t = await open(files)
    try {
      await expectClosedWorld(t, files)
      await expectMatchesExport(t.db, path.join(root, exportFile), exportHeight)
      // the segment after the export starts from it: nothing of x/group differs, so the compare writes no item
      const genesis = (await t
        .db('activity_items')
        .where('origin', 'GENESIS')
        .whereIn('entity_type', ['GROUP', 'GROUP_PROPOSAL'])) as Json[]
      expect(genesis.length).toBeGreaterThan(0)
      await expectApiShapes(t)
      for (const g of genesis) expect([g.entity_type, g.height]).toEqual(['GROUP', '1'])
    } finally {
      await t.close()
    }
  }, 1800000)
})
