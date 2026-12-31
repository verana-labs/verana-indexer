import { toBech32 } from '@cosmjs/encoding'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { setPolicy } from '../../../../src/core/store/policy_map'
import type { Fields, Trx } from '../../../../src/core/types'
import { GROUP, GROUP_PROPOSAL } from '../../../../src/modules/group/entities'
import { putMember } from '../../../../src/modules/group/members'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { closeVidRow, openVidRow } from '../../../../src/modules/vs/vid_history'
import { loadM1Registry } from '../../../helper/m1_registry'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { expectRegistryShape, type ShapeOptions } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

const M2: ShapeOptions = {
  milestone: 'M5a2',
  closed: true,
  optional: ['versions', 'sponsor_corporation_id', 'sponsorship_active', 'delegate_count'],
}
const addr = (n: number): string => toBech32('verana', new Uint8Array(32).fill(n))
const COUNCIL = addr(200)

let fx: ApiFixture
const policy: Record<string, string> = {}

const body = async (path: string, headers: Record<string, string> = {}) => {
  const reply = await fx.get(path, headers)
  return reply
}
const ids = (reply: { json: { corporations: { id: string }[] } }) => reply.json.corporations.map((c) => c.id)
const at = (height: number) => ({ 'At-Block-Height': String(height) })

// Entries the corporation owns at a height, straight from the table
async function ownedAt(corporation: string, height: number): Promise<number> {
  const row = await fx.t
    .db('verifiable_service_v')
    .where('corporation_id', corporation)
    .where('valid_from', '<=', String(height))
    .countDistinct('entry_id as n')
    .first()
  return Number(row?.n)
}

async function timeOf(height: number): Promise<bigint> {
  return BigInt((await fx.t.db('blocks').where('height', String(height)).first()).time_ns)
}

beforeAll(async () => {
  fx = await openApiFixture({ routes: await loadRoutes(), registry: await loadM1Registry(['group', 'gf']) })
  const { db } = fx.t
  for (const row of await db('corporation_v').whereNull('valid_to').select('entry_id', 'policy_address'))
    policy[String(row.entry_id)] = row.policy_address
  const nowNs = await timeOf(100)
  // group, members, proposals and the council, written here as the group module (switched off) would
  await db.transaction(async (trx: Trx) => {
    await setPolicy(trx, { policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    await putMember(trx, { groupId: 1, address: policy['4'], weight: '1', metadata: '', addedAt: nowNs, height: 20 })
    await putMember(trx, { groupId: 1, address: policy['5'], weight: '1', metadata: '', addedAt: nowNs, height: 20 })
    await fx.t.store.write(trx, GROUP, 5, 17, {
      group_id: 5,
      version: 2,
      total_weight: '3',
      metadata: '',
      created_at: nowNs,
      policy_address: policy['4'],
      policy_version: 2,
      decision_policy: { '@type': '/cosmos.group.v1.ThresholdDecisionPolicy', threshold: '2' },
      policy_metadata: '',
      policy_created_at: nowNs,
    })
    for (const m of ['a', 'b', 'c'])
      await putMember(trx, {
        groupId: 5,
        address: addr(m.charCodeAt(0)),
        weight: '1',
        metadata: '',
        addedAt: nowNs,
        height: 17,
      })
    const proposal = (id: number, status: string, end: bigint): Fields => ({
      id,
      group_policy_address: policy['4'],
      metadata: '',
      proposers: [],
      submit_time: nowNs,
      group_version: 2,
      group_policy_version: 2,
      status,
      final_tally_result: {},
      voting_period_end: end,
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
      messages: [],
      title: '',
      summary: '',
      modified_at: nowNs,
    })
    await fx.t.store.write(
      trx,
      GROUP_PROPOSAL,
      1,
      100,
      proposal(1, 'PROPOSAL_STATUS_SUBMITTED', nowNs + 1000n * 1000000000n)
    )
    await fx.t.store.write(trx, GROUP_PROPOSAL, 2, 100, proposal(2, 'PROPOSAL_STATUS_SUBMITTED', nowNs - 1n))
    await fx.t.store.write(
      trx,
      GROUP_PROPOSAL,
      3,
      100,
      proposal(3, 'PROPOSAL_STATUS_ACCEPTED', nowNs + 1000n * 1000000000n)
    )
    // its voting period ends at the time of block 120: not open there, open at 119
    await fx.t.store.write(trx, GROUP_PROPOSAL, 4, 100, proposal(4, 'PROPOSAL_STATUS_SUBMITTED', await timeOf(120)))
  })
  // entry 4 is rotated at 100: its old identifier is held until the block of 150
  const rotated = await timeOf(100)
  await db.transaction(async (trx: Trx) => {
    const closed = await closeVidRow(trx, { vsId: 4, at: rotated, height: 100, transitionUntil: await timeOf(150) })
    expect(closed).not.toBeNull()
    await openVidRow(trx, { vsId: 4, vid: 'did:example:rotated', at: rotated, height: 100 })
    await fx.t.store.write(trx, VERIFIABLE_SERVICE, 4, 100, { vid: 'did:example:rotated' })
  })
}, 120000)

afterAll(async () => {
  await fx.close()
})

describe('CO-QRY-1 get', () => {
  test('Q15 Q17 C1 C4 the M2 object in the registry shape', async () => {
    const reply = await body('/v5/corporation/get/4', at(120))
    expect(reply.status).toBe(200)
    expect(reply.json.block_height).toBe('120')
    expectRegistryShape('Corporation', withoutM6('Corporation', reply.json.corporation), M2)
    expect(reply.json.corporation.resolved_names).toEqual({
      service_name: null,
      controller_name: null,
      controller_kind: null,
      trusted: null,
    })
    expect(reply.json.corporation).toMatchObject({
      id: '4',
      policy_address: policy['4'],
      language: 'en',
      vs_id: '4',
      vid: 'did:example:rotated',
      group_id: '5',
      council_member: true,
      verifiable_service_count: await ownedAt('4', 120),
    })
    expect(await ownedAt('4', 120)).toBeGreaterThan(1)
    expect(Object.keys(reply.json.corporation)).toEqual([
      'id',
      'policy_address',
      'created',
      'language',
      'active_version',
      'accepted_ngf_version',
      'acceptance_deadline',
      'ngf_pending',
      'ngf_in_grace',
      'sponsor_corporation_id',
      'sponsorship_active',
      'vs_id',
      'vid',
      'creation_fee',
      'modified',
      'group_id',
      'council_member',
      'verifiable_service_count',
      'delegate_count',
      'controlled_ecosystem_ids',
      'group',
      'open_proposals',
      'trust_deposit',
      ...['accreditations', 'participations'].flatMap((f) =>
        ['', '_ecosystem', '_issuer_grantor', '_issuer', '_verifier_grantor', '_verifier', '_holder'].map(
          (r) => `${f}${r}`
        )
      ),
      'pending_validations',
      'spendable_balance',
      'versions',
      'resolved_names',
    ])
  })

  test('C4 the vid is the one the entry holds at the response block', async () => {
    expect((await body('/v5/corporation/get/4', at(99))).json.corporation.vid).toBe(
      'did:example:corp-a-1797363041371192927'
    )
  })

  test('C5 modified is the time of the latest item; created is the seconds of now', async () => {
    const reply = await body('/v5/corporation/get/9', at(67))
    const item = await fx.t
      .db('activity_items')
      .where({ entity_type: 'CORPORATION', entity_key: '9' })
      .orderBy('id')
      .first()
    const c = reply.json.corporation
    expect(c.vs_id).toBe('9')
    expect(c.created).toMatch(/^2026-12-15T19:3\d:\d\dZ$/)
    expect(Date.parse(c.modified)).toBe(Number(BigInt(item.time_ns) / 1000000n))
    const later = (await body('/v5/corporation/get/9', at(68))).json.corporation
    expect(later.vs_id).toBe('12')
    expect(Date.parse(later.modified)).toBeGreaterThan(Date.parse(c.modified))
    expect((await body('/v5/corporation/get/9', at(71))).json.corporation.vs_id).toBe('9')
  })

  test('C7 council_member follows the members of the council group at the block', async () => {
    expect((await body('/v5/corporation/get/4', at(19))).json.corporation.council_member).toBe(false)
    expect((await body('/v5/corporation/get/4', at(20))).json.corporation.council_member).toBe(true)
    expect((await body('/v5/corporation/get/6', at(120))).json.corporation.council_member).toBe(false)
  })

  test('C9 C10 the group summary and the proposals that can still receive votes', async () => {
    const c = (await body('/v5/corporation/get/4', at(120))).json.corporation
    expect(c.group).toEqual({
      member_count: 3,
      total_weight: '3',
      decision_policy: { '@type': '/cosmos.group.v1.ThresholdDecisionPolicy', threshold: '2' },
    })
    expect(c.open_proposals).toBe(1)
    expect((await body('/v5/corporation/get/4', at(119))).json.corporation.open_proposals).toBe(2)
    expect((await body('/v5/corporation/get/4', at(99))).json.corporation.open_proposals).toBe(0)
  })

  test('C8 verifiable_service_count counts the entries the corporation owns at the block', async () => {
    for (const id of ['1', '4', '5'])
      expect((await body(`/v5/corporation/get/${id}`, at(120))).json.corporation.verifiable_service_count).toBe(
        await ownedAt(id, 120)
      )
    expect(await ownedAt('4', 120)).not.toBe(await ownedAt('5', 120))
  })

  test('C13 a genesis corporation is served from block 1 with its group', async () => {
    const reply = await body('/v5/corporation/get/1', at(1))
    expect(reply.status).toBe(200)
    expect(reply.json.corporation).toMatchObject({ id: '1', vs_id: '1', group_id: '2', language: 'en' })
  })

  test('Q15 404 for an unknown corporation and for one created after the response block', async () => {
    expect((await body('/v5/corporation/get/999')).status).toBe(404)
    expect((await body('/v5/corporation/get/4', at(16))).status).toBe(404)
    expect((await body('/v5/corporation/get/4', at(17))).status).toBe(200)
  })

  test('Q41 a path segment that is not a positive uint64 is 400', async () => {
    for (const bad of ['0', 'abc', '-1']) expect((await body(`/v5/corporation/get/${bad}`)).status).toBe(400)
  })

  test('A11 Q42 the trust parameters are served, a bad one and unknown ones are 400', async () => {
    for (const name of ['gf_data=SOME', 'trust_sections=identity', 'trust_data=x', 'x=1']) {
      const reply = await body(`/v5/corporation/get/4?${name}`)
      expect({ name, status: reply.status }).toEqual({ name, status: 400 })
    }
    expect((await body('/v5/corporation/get/4?trust_data=summary')).status).toBe(200)
  })
})

describe('CO-QRY-2 list', () => {
  test('Q21 default order newest first, registry shape, no next_cursor', async () => {
    const reply = await body('/v5/corporation/list?limit=5', at(120))
    expect(reply.status).toBe(200)
    expectRegistryShape('ListCorporationsResponse', reply.json, M2)
    expect(ids(reply)).toEqual(['13', '12', '11', '10', '9'])
    expect(reply.json).not.toHaveProperty('next_cursor')
    for (const c of reply.json.corporations) expectRegistryShape('Corporation', withoutM6('Corporation', c), M2)
  })

  test('P3 P6 min_id, max_id and sort', async () => {
    expect(ids(await body('/v5/corporation/list?sort=id&min_id=5&max_id=8', at(120)))).toEqual(['5', '6', '7'])
    expect(ids(await body('/v5/corporation/list?max_id=4', at(120)))).toEqual(['3', '2', '1'])
    expect(ids(await body('/v5/corporation/list?max_id=4&min_id=4', at(120)))).toEqual([])
    expect((await body('/v5/corporation/list?limit=0')).status).toBe(400)
  })

  test('Q43 only the corporations that exist at the response block', async () => {
    expect(ids(await body('/v5/corporation/list?sort=id', at(40)))).toEqual(['1', '2', '3', '4', '5', '6'])
  })

  test('Q18 vs_id selects the owner of that entry', async () => {
    expect(ids(await body('/v5/corporation/list?vs_id=5', at(120)))).toEqual(['5'])
    expect(ids(await body('/v5/corporation/list?vs_id=4', at(120)))).toEqual(['4'])
    expect(ids(await body('/v5/corporation/list?vs_id=9999', at(120)))).toEqual([])
  })

  test('Q18 vid selects the owner of the entry that holds it now', async () => {
    const old = 'did:example:corp-a-1797363041371192927'
    expect(ids(await body(`/v5/corporation/list?vid=${encodeURIComponent(old)}`, at(99)))).toEqual(['4'])
    expect(ids(await body(`/v5/corporation/list?vid=${encodeURIComponent(old)}`, at(120)))).toEqual([])
    expect(ids(await body('/v5/corporation/list?vid=did%3Aexample%3Arotated', at(120)))).toEqual(['4'])
    expect(ids(await body('/v5/corporation/list?vid=DID%3Aexample%3Arotated', at(120)))).toEqual([])
  })

  test('Q20 include_former adds the owners of a former identifier inside its window', async () => {
    const old = encodeURIComponent('did:example:corp-a-1797363041371192927')
    expect(ids(await body(`/v5/corporation/list?vid=${old}&include_former=true`, at(120)))).toEqual(['4'])
    expect(ids(await body(`/v5/corporation/list?vid=${old}&include_former=true`, at(149)))).toEqual(['4'])
    expect(ids(await body(`/v5/corporation/list?vid=${old}&include_former=true`, at(150)))).toEqual([])
    expect(ids(await body(`/v5/corporation/list?vid=${old}&include_former=false`, at(120)))).toEqual([])
    expect(ids(await body(`/v5/corporation/list?vid=did%3Aexample%3Arotated&include_former=true`, at(120)))).toEqual([
      '4',
    ])
  })

  test('Q6 include_former needs vid', async () => {
    expect((await body('/v5/corporation/list?include_former=true')).status).toBe(400)
  })

  test('Q18 policy_address is a list of 1 to 64 valid accounts, each matching one corporation', async () => {
    expect(ids(await body(`/v5/corporation/list?policy_address=${policy['6']}`, at(120)))).toEqual(['6'])
    expect(
      ids(await body(`/v5/corporation/list?policy_address=${policy['6']},${policy['5']},${policy['6']}`, at(120)))
    ).toEqual(['6', '5'])
    expect(ids(await body(`/v5/corporation/list?policy_address=${addr(77)}`, at(120)))).toEqual([])
    const many = Array.from({ length: 65 }, (_, i) => addr(i + 1)).join(',')
    expect((await body(`/v5/corporation/list?policy_address=${many}`)).status).toBe(400)
    expect((await body('/v5/corporation/list?policy_address=nope')).status).toBe(400)
    expect((await body('/v5/corporation/list?policy_address=')).status).toBe(400)
    expect((await body(`/v5/corporation/list?policy_address=${policy['6']},`)).status).toBe(400)
  })

  test('Q18 council_member true and false at the response block', async () => {
    expect(ids(await body('/v5/corporation/list?council_member=true&sort=id', at(120)))).toEqual(['4', '5'])
    expect(ids(await body('/v5/corporation/list?council_member=true', at(19)))).toEqual([])
    expect(ids(await body('/v5/corporation/list?council_member=false&sort=id&limit=4', at(120)))).toEqual([
      '1',
      '2',
      '3',
      '6',
    ])
    expect(ids(await body('/v5/corporation/list?council_member=true&vs_id=5', at(120)))).toEqual(['5'])
  })

  test('Q18 modified_after is strictly after modified', async () => {
    const reply = await body('/v5/corporation/list?sort=id&limit=1024', at(120))
    const six = reply.json.corporations.find((c: { id: string }) => c.id === '6')
    const after = ids(await body(`/v5/corporation/list?sort=id&limit=1024&modified_after=${six.modified}`, at(120)))
    expect(after).toEqual(reply.json.corporations.map((c: { id: string }) => c.id).filter((i: string) => Number(i) > 6))
    expect(after).not.toContain('6')
    expect((await body('/v5/corporation/list?modified_after=yesterday')).status).toBe(400)
  })

  test('Q18 modified_after past the largest stored time is an empty list, not an error', async () => {
    const reply = await body('/v5/corporation/list?modified_after=2999-01-01T00:00:00Z', at(120))
    expect({ status: reply.status, corporations: reply.json.corporations }).toEqual({ status: 200, corporations: [] })
  })

  test('Q18 modified_after before the smallest stored time lists every corporation, not an error', async () => {
    const all = await body('/v5/corporation/list?limit=1024', at(120))
    const reply = await body('/v5/corporation/list?limit=1024&modified_after=0001-01-01T00:00:00Z', at(120))
    expect(reply.status).toBe(200)
    expect(reply.json.corporations.map((c: { id: string }) => c.id)).toEqual(
      all.json.corporations.map((c: { id: string }) => c.id)
    )
  })

  test('A11 Q19 the trust parameters are served; a cursor without the sort and a counter bound are 400', async () => {
    for (const q of ['q=abc', 'trusted=true', 'trust_data=summary'])
      expect({ q, status: (await body(`/v5/corporation/list?${q}`)).status }).toEqual({ q, status: 200 })
    for (const q of [
      'gf_data=SOME',
      'ngf_pending=maybe',
      'q=a',
      'trusted=maybe',
      'trust_data=x',
      'cursor=abc',
      'sort=name',
      'min_tu=1',
      'min_accreditations=1',
      'unknown=1',
    ]) {
      const reply = await body(`/v5/corporation/list?${q}`)
      expect({ q, status: reply.status }).toEqual({ q, status: 400 })
    }
  })

  test('filters combine with AND', async () => {
    expect(ids(await body(`/v5/corporation/list?vs_id=5&policy_address=${policy['6']}`, at(120)))).toEqual([])
    expect(ids(await body(`/v5/corporation/list?vs_id=5&policy_address=${policy['5']}`, at(120)))).toEqual(['5'])
  })
})

describe('CO-QRY-3 history', () => {
  test('Q22 the envelope, newest first, each item with its own entity type', async () => {
    const reply = await body('/v5/corporation/history/4', at(120))
    expect(reply.status).toBe(200)
    expectRegistryShape('HistoryEnvelope', reply.json, M2)
    expect(reply.json).toMatchObject({ entity_type: 'CORPORATION', entity_key: '4' })
    expect(reply.json.activity.map((a: { entity_type: string }) => a.entity_type)).toEqual([
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'GOVERNANCE_FRAMEWORK_VERSION',
      'CORPORATION',
    ])
    const corp = reply.json.activity[2]
    expect(corp).toMatchObject({
      entity_key: '4',
      event: { module: 'co', type: 'create_corporation' },
      msg: 'MsgCreateCorporation',
      height: '17',
    })
    expect(reply.json.activity[1].entity_key).toBe(
      String((await fx.t.db('governance_framework_version_v').where('corporation_id', '4').first()).id)
    )
  })

  test('C16 an update is a CORPORATION item; the own entry and other corporations are not listed', async () => {
    const reply = await body('/v5/corporation/history/9', at(120))
    expect(
      reply.json.activity.map((a: { event: { type: string } | null; entity_type: string }) => [
        a.entity_type,
        a.event?.type,
      ])
    ).toEqual([
      ['CORPORATION', 'update_corporation'],
      ['CORPORATION', 'update_corporation'],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', 'create_corporation'],
      ['GOVERNANCE_FRAMEWORK_VERSION', 'create_corporation'],
      ['CORPORATION', 'create_corporation'],
    ])
    const first = reply.json.activity[1]
    expect(first.changes).toMatchObject({ vs_id: '12' })
    expect(first.previous).toMatchObject({ vs_id: '9' })
    expect((await body('/v5/corporation/history/9', at(67))).json.activity).toHaveLength(3)
  })

  test('Q23 entity_types keeps the listed types; unknown is 400', async () => {
    const only = await body('/v5/corporation/history/9?entity_types=CORPORATION', at(120))
    expect(only.json.activity.map((a: { entity_type: string }) => a.entity_type)).toEqual([
      'CORPORATION',
      'CORPORATION',
      'CORPORATION',
    ])
    const two = await body(
      '/v5/corporation/history/9?entity_types=GOVERNANCE_FRAMEWORK_VERSION,GOVERNANCE_FRAMEWORK_DOCUMENT',
      at(120)
    )
    expect(two.json.activity).toHaveLength(2)
    expect((await body('/v5/corporation/history/9?entity_types=GROUP', at(120))).json.activity).toEqual([])
    expect((await body('/v5/corporation/history/9?entity_types=VERIFIABLE_SERVICE')).status).toBe(400)
  })

  test('Q24 Q25 GROUP items linked to the corporation are listed, those of others are not', async () => {
    const t = fx.t
    const row = (id: number, key: string, corporations: number[]) => ({
      id: String(id),
      height: '17',
      time_ns: '1',
      origin: 'TX',
      entity_type: 'GROUP',
      entity_key: key,
      corporation_ids: corporations.map(String),
      corp_all: true,
    })
    await t.db('activity_items').insert([row(9000001, '5', [4]), row(9000002, '6', [5])])
    try {
      const reply = await body('/v5/corporation/history/4', at(120))
      expect(reply.json.activity.map((a: { entity_type: string; id: string }) => [a.entity_type, a.id])).toContainEqual(
        ['GROUP', '9000001']
      )
      expect(reply.json.activity.map((a: { id: string }) => a.id)).not.toContain('9000002')
      const group = await body('/v5/corporation/history/4?entity_types=GROUP', at(120))
      expect(group.json.activity.map((a: { id: string }) => a.id)).toEqual(['9000001'])
    } finally {
      await t.db('activity_items').whereIn('id', ['9000001', '9000002']).delete()
    }
  })

  test('P3 P2 pagination by item id and the response block cut', async () => {
    const all = (await body('/v5/corporation/history/9', at(120))).json.activity.map((a: { id: string }) => a.id)
    expect(all).toHaveLength(5)
    const page = await body('/v5/corporation/history/9?limit=2', at(120))
    expect(page.json.activity.map((a: { id: string }) => a.id)).toEqual(all.slice(0, 2))
    const next = await body(`/v5/corporation/history/9?limit=2&max_id=${all[1]}`, at(120))
    expect(next.json.activity.map((a: { id: string }) => a.id)).toEqual(all.slice(2, 4))
    const asc = await body('/v5/corporation/history/9?sort=id', at(120))
    expect(asc.json.activity.map((a: { id: string }) => a.id)).toEqual([...all].reverse())
    expect((await body('/v5/corporation/history/9', at(45))).status).toBe(404)
  })

  test('Q22 404 for a corporation that does not exist at the block', async () => {
    expect((await body('/v5/corporation/history/999')).status).toBe(404)
    expect((await body('/v5/corporation/history/4', at(16))).status).toBe(404)
  })

  test('a genesis corporation has its GENESIS item with version and document', async () => {
    const reply = await body('/v5/corporation/history/1', at(1))
    expect(reply.json.activity.map((a: { entity_type: string; origin: string }) => [a.entity_type, a.origin])).toEqual([
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', 'GENESIS'],
      ['GOVERNANCE_FRAMEWORK_VERSION', 'GENESIS'],
      ['CORPORATION', 'GENESIS'],
    ])
    expect(reply.json.activity[2].event).toBeNull()
  })
})
