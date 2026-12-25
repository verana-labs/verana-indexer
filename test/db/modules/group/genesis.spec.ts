import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { SeedCtx } from '../../../../src/core/types'
import { type Json, list, text } from '../../../../src/modules/_values'
import { lower } from '../../../../src/modules/group/data'
import { GROUP } from '../../../../src/modules/group/entities'
import { seedGroups } from '../../../../src/modules/group/genesis'
import { openTestDb, type TestDb } from '../../core/harness'
import { A, B, C, E, F, P1, P2, PC } from './council_scenario'
import { addr } from './scenario'

const G_TIME = '2026-12-15T19:30:35Z'
const GROUPS = ['1', '2', '3', '4']
const POLICIES: Record<string, string> = { '1': PC, '2': P1, '3': P2 }
const D = addr(9)

const member = (groupId: string, address: string, weight: string) => ({
  group_id: groupId,
  member: { address, weight, metadata: `m-${address.slice(-4)}`, added_at: G_TIME },
})

// The members of the groups interleaved, so that no group's rows are adjacent
const MEMBERS = [
  member('2', A, '1'),
  member('1', P1, '1'),
  member('3', E, '2'),
  member('2', B, '3'),
  member('4', F, '1'),
  member('1', P2, '1'),
  member('2', C, '2'),
  member('3', D, '1'),
]

let t: TestDb
let reads = 0

beforeAll(async () => {
  t = await openTestDb({}, [GROUP])
})
afterAll(async () => {
  await t?.close()
})

const genesis = (members: Json[]): unknown => ({
  co: {
    corporations: [
      { id: '1', policy_address: P1 },
      { id: '2', policy_address: P2 },
    ],
  },
  group: {
    groups: GROUPS.map((id) => ({ id, version: '1', total_weight: '1', metadata: '', created_at: G_TIME })),
    group_policies: GROUPS.map((id) => ({
      address: POLICIES[id] ?? addr(40),
      group_id: id,
      version: '1',
      metadata: '',
      created_at: G_TIME,
      decision_policy: { '@type': '/cosmos.group.v1.ThresholdDecisionPolicy', threshold: '1' },
    })),
    group_members: members,
  },
})

const ctx = (): SeedCtx =>
  ({
    trx: t.db,
    store: t.store,
    genesis: { initialHeight: 1, genesisTimeNs: 1_800_000_000_000_000_000n },
  }) as unknown as SeedCtx

describe('seeding the groups of a genesis', () => {
  test('the members of each group are the ones of the genesis', async () => {
    const state = genesis(MEMBERS)
    const records = await seedGroups(state, ctx())

    const byGroup = new Map(records.map((r) => [String(r.key), r.fields.members as { address: string }[]]))
    expect([...byGroup.keys()].sort()).toEqual(['1', '2', '3'])
    for (const id of byGroup.keys()) {
      const reference = list(((state as Json).group as Json).group_members)
        .filter((m) => text(m.group_id) === id)
        .map((m) => lower(text((m.member as Json).address)))
      expect(
        byGroup
          .get(id)
          ?.map((m) => m.address)
          .sort()
      ).toEqual(reference.sort())
    }
    const rows = await t.db('group_members').whereNull('valid_to').select('group_id', 'address', 'weight')
    const key = (r: string[]): string => r.join('/')
    expect(rows.map((r) => key([String(r.group_id), r.address, r.weight])).sort()).toEqual(
      MEMBERS.filter((m) => m.group_id !== '4')
        .map((m) => key([m.group_id, lower(m.member.address), m.member.weight]))
        .sort()
    )
  })

  test('each member is read once, whatever the number of policies', async () => {
    reads = 0
    const counted = MEMBERS.map((m) => {
      const row = { ...m }
      Object.defineProperty(row, 'group_id', {
        enumerable: true,
        get: () => {
          reads++
          return m.group_id
        },
      })
      return row as Json
    })
    await seedGroups(genesis(counted), ctx())
    expect(reads).toBe(MEMBERS.length)
  })
})
