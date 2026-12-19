import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { createApiServer } from '../../../../src/api/server'
import { ProxyClient } from '../../../../src/core/proxy'
import { setPolicy } from '../../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg, DecodedTx } from '../../../../src/core/types'
import { GROUP } from '../../../../src/modules/group/entities'
import { byAccountBytes, dropMember, putMember } from '../../../../src/modules/group/members'
import { valoperOf } from '../../../../src/modules/poa/keys'
import routes from '../../../../src/modules/poa/routes'
import { blk, genesisDoc, MemorySource } from '../../../fixtures/core/apply/blocks'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { testConfig } from '../../api/harness'
import type { TestDb } from '../../core/harness'
import {
  addEvents,
  addMsg,
  addr,
  COUNCIL,
  event,
  keyOf,
  makeApplier,
  message,
  openPoaDb,
  proposalTx,
  pubkey,
  removeEvents,
  removeMsg,
  SEC,
  T0,
  unjailMsg,
} from './_support'

let t: TestDb
let close: () => Promise<void>
let base = ''
beforeEach(async () => {
  t = await openPoaDb()
})
afterEach(async () => {
  await close?.()
  await t.close()
})

const A1 = addr(1)
const A2 = addr(2)
const A3 = addr(3)
const at = (h: number) => T0 + BigInt(h) * SEC
const tx = (messages: DecodedMsg[], events: ChainEvent[]): DecodedTx => ({
  index: 0,
  hash: 'AB'.repeat(32),
  code: 0,
  codespace: '',
  log: '',
  gasWanted: '1',
  gasUsed: '1',
  fee: [],
  feePayer: A1,
  declaredFeePayer: '',
  feeGranter: '',
  messages,
  events,
})
const inProposal = (id: number, inner: Parameters<typeof proposalTx>[1], evs: Parameters<typeof proposalTx>[2]) => {
  const p = proposalTx(id, inner, evs)
  return tx(p.messages, p.events)
}

// Chain: A1 seated at genesis (1); A2 seated by proposal 5 (2); A2 jailed (3) and unjailed (4); A2 removed by proposal
// 6 (5); its unbonding completes (6). The council group (group 1) holds A1, A2, A3 from height 1.
async function chain() {
  const state = {
    staking: {
      params: { bond_denom: 'uvna' },
      validators: [
        {
          operator_address: valoperOf(A1),
          consensus_pubkey: pubkey(keyOf(1)),
          jailed: false,
          status: 'BOND_STATUS_BONDED',
          tokens: '1000000',
        },
      ],
    },
    poa: { holds: [] },
  }
  const blocks = [
    blk(1, at(1)),
    blk(2, at(2), { txs: [inProposal(5, [addMsg(A2, keyOf(2))], addEvents(A2, '2000000', keyOf(2)))] }),
    blk(3, at(3), { beginBlock: [event('slash', { jailed: keyOf(2).consensus }, null, { mode: 'BeginBlock' })] }),
    blk(4, at(4), { txs: [tx([unjailMsg(valoperOf(A2))], [message(0)])] }),
    blk(5, at(5), { txs: [inProposal(6, [removeMsg(A2)], removeEvents(A2, '2000000'))] }),
    blk(6, at(6), {
      endBlock: [
        event('complete_unbonding', { amount: '2000000uvna', validator: valoperOf(A2), delegator: A2 }, null, {
          mode: 'EndBlock',
        }),
      ],
    }),
  ]
  const result = await makeApplier(t, new MemorySource(genesisDoc('test-1', 1, at(1) - SEC, state), blocks)).run()
  expect(result.error).toBeNull()
}

async function council() {
  await t.db.transaction(async (trx) => {
    await setPolicy(trx, { policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    for (const [i, a] of [A1, A2, A3].entries())
      await setPolicy(trx, { policyAddress: a, groupId: 10 + i, corporationId: i + 1, height: 1 })
    await t.store.newEntry(trx, GROUP, '1')
    await t.store.write(trx, GROUP, 1, 1, {
      group_id: 1,
      version: 2,
      total_weight: '3',
      metadata: '',
      created_at: at(1),
      policy_address: COUNCIL,
      policy_version: 1,
      decision_policy: { '@type': '/cosmos.group.v1.PercentageDecisionPolicy', percentage: '0.6666' },
      policy_metadata: '',
      policy_created_at: at(1),
    })
    for (const a of [A1, A2, A3])
      await putMember(trx, { groupId: 1, address: a, weight: '1', metadata: '', addedAt: at(1), height: 1 })
  })
}

interface Node {
  members_without_validator?: string[]
  validators_without_seat?: string[]
}

async function serve(node: Node | null | 'none' = 'none') {
  const proxy =
    node === 'none'
      ? undefined
      : {
          client: { earliestProxyHeight: async () => 1, get: async () => node },
          node: { nodeInfo: async () => null, nodeLatestHeight: async () => null },
        }
  const api = createApiServer({ db: t.db, routes, proxy, config: testConfig() })
  const port = await api.listen(0, '127.0.0.1')
  base = `http://127.0.0.1:${port}`
  close = () => api.close()
}

async function get(path: string, headers: Record<string, string> = {}) {
  const res = await fetch(base + path, { headers })
  const text = await res.text()
  return { status: res.status, json: JSON.parse(text), headers: res.headers }
}

describe('COUNCIL-QRY-2 List Validators (N17 Q39 Q40)', () => {
  beforeEach(async () => {
    await chain()
    await council()
    await serve()
  })

  test('one row per seat, newest first, in the registry shape, with the fields of N1-N12', async () => {
    const { status, json } = await get('/v5/council/validators')
    expect(status).toBe(200)
    expect(json.block_height).toBe('6')
    expect(json.validators.map((v: { id: string }) => v.id)).toEqual(['2', '1'])
    for (const v of json.validators) {
      expectRegistryShape('ValidatorSeat', v, { milestone: 'M2', closed: true })
      expectRegistryShape('ValidatorRef', v.validator, { milestone: 'M2', closed: true })
    }
    const [second, first] = json.validators
    expect(first).toEqual({
      id: '1',
      validator: { account: A1, valoper: valoperOf(A1), corporation_id: '1' },
      status: 'SEATED',
      jailed: false,
      council_member: true,
      tokens: { denom: 'uvna', amount: '1000000' },
      added_at: expect.stringMatching(/Z$/),
      added_height: '1',
      add_proposal_id: null,
      removed_at: null,
      removed_height: null,
      removal: null,
      remove_proposal_id: null,
      unbonded_at: null,
      unbonded_height: null,
    })
    expect(second).toMatchObject({
      id: '2',
      validator: { account: A2, corporation_id: '2' },
      status: 'UNBONDED',
      jailed: false,
      council_member: true,
      tokens: { denom: 'uvna', amount: '2000000' },
      added_height: '2',
      add_proposal_id: '5',
      removed_height: '5',
      removal: 'COUNCIL',
      remove_proposal_id: '6',
      unbonded_height: '6',
    })
  })

  test('filters: account in both forms, corporation, status, jailed; a combination narrows', async () => {
    const ids = async (q: string) =>
      ((await get(`/v5/council/validators?${q}`)).json.validators ?? []).map((v: { id: string }) => v.id)
    expect(await ids(`account=${A2}`)).toEqual(['2'])
    expect(await ids(`account=${valoperOf(A2)}`)).toEqual(['2'])
    expect(await ids(`account=${A2.toUpperCase()}`)).toEqual(['2'])
    expect(await ids('corporation_id=1')).toEqual(['1'])
    expect(await ids('corporation_id=3')).toEqual([])
    expect(await ids('corporation_id=99')).toEqual([])
    expect(await ids('status=SEATED')).toEqual(['1'])
    expect(await ids('status=UNBONDED')).toEqual(['2'])
    expect(await ids('status=UNBONDING')).toEqual([])
    expect(await ids('jailed=false')).toEqual(['2', '1'])
    expect(await ids('jailed=true')).toEqual([])
    expect(await ids(`account=${A1}&status=UNBONDED`)).toEqual([])
    expect(await ids(`account=${A1}&corporation_id=2`)).toEqual([])
  })

  test('Q39 a malformed filter value is 400, as is an unknown parameter; M8b parameters say not available', async () => {
    for (const q of ['account=nope', 'corporation_id=0', 'corporation_id=x', 'status=bonded', 'jailed=yes', 'extra=1'])
      expect((await get(`/v5/council/validators?${q}`)).status).toBe(400)
    const later = await get('/v5/council/validators?trust_data=summary')
    expect(later.status).toBe(400)
    expect(later.json.detail).toMatch(/trust_data is not available in this version/)
  })

  test('pagination on the row id: limit, min_id, max_id, sort', async () => {
    const ids = async (q: string) =>
      ((await get(`/v5/council/validators?${q}`)).json.validators ?? []).map((v: { id: string }) => v.id)
    expect(await ids('limit=1')).toEqual(['2'])
    expect(await ids('sort=%2Bid')).toEqual(['1', '2'])
    expect(await ids('min_id=2')).toEqual(['2'])
    expect(await ids('max_id=2')).toEqual(['1'])
  })

  test('Q43 At-Block-Height serves the seats as they were: status, jail and council membership', async () => {
    const row = async (height: number, id: string) =>
      (
        (await get('/v5/council/validators', { 'At-Block-Height': String(height) })).json.validators as Record<
          string,
          unknown
        >[]
      ).find((v) => v.id === id)
    expect(await row(1, '2')).toBeUndefined()
    expect(await row(2, '2')).toMatchObject({ status: 'SEATED', jailed: false })
    expect(await row(3, '2')).toMatchObject({ status: 'SEATED', jailed: true })
    expect(await row(4, '2')).toMatchObject({ status: 'SEATED', jailed: false })
    expect(await row(5, '2')).toMatchObject({ status: 'UNBONDING', removed_height: '5', unbonded_height: null })
    expect(await row(6, '2')).toMatchObject({ status: 'UNBONDED', unbonded_height: '6' })
  })

  test('council_member is false for an account outside the council group at the response block', async () => {
    await t.db.transaction((trx) => dropMember(trx, 1, A1, 6))
    const rows = (await get('/v5/council/validators')).json.validators as Record<string, unknown>[]
    expect(rows.map((r) => [r.id, r.council_member])).toEqual([
      ['2', true],
      ['1', false],
    ])
    const before = (await get('/v5/council/validators', { 'At-Block-Height': '5' })).json.validators
    expect(before.map((r: { council_member: boolean }) => r.council_member)).toEqual([true, true])
  })
})

describe('COUNCIL-QRY-1 Get Council (K1-K6 Q38)', () => {
  test('members, member corporations with their seated validator, group and policy of the council', async () => {
    await chain()
    await council()
    await serve({ members_without_validator: [A2, A3], validators_without_seat: [] })
    const { status, json } = await get('/v5/council/get')
    expect(status).toBe(200)
    expect(json.block_height).toBe('6')
    const c = json.council
    expectRegistryShape('Council', c, { milestone: 'M2', closed: true })
    expect(c).toMatchObject({
      authority: COUNCIL,
      group_id: '1',
      members: [A1, A2, A3].sort(byAccountBytes),
      members_without_validator: [A2, A3],
      validators_without_seat: [],
      version: '2',
      total_weight: '3',
      policy: {
        address: COUNCIL,
        version: '1',
        decision_policy: { '@type': '/cosmos.group.v1.PercentageDecisionPolicy', percentage: '0.6666' },
        metadata: '',
      },
    })
    expect(c.member_corporations.map((m: { policy_address: string }) => m.policy_address)).toEqual(c.members)
    const byAddress = (list: { policy_address: string }[], a: string) => list.find((m) => m.policy_address === a)
    expect(byAddress(c.member_corporations, A1)).toEqual({
      corporation_id: '1',
      policy_address: A1,
      weight: '1',
      metadata: '',
      added_at: expect.stringMatching(/Z$/),
      validator: { account: A1, valoper: valoperOf(A1), corporation_id: '1' },
    })
    expect(byAddress(c.member_corporations, A2)).toMatchObject({ corporation_id: '2', validator: null })
    expect(byAddress(c.member_corporations, A3)).toMatchObject({ corporation_id: '3', validator: null })
  })

  test('K4 the validator is the seated one at the response block, whatever its status in the node', async () => {
    await chain()
    await council()
    await serve()
    const seated = async (height: number) => {
      const c = (await get('/v5/council/get', { 'At-Block-Height': String(height) })).json.council
      return Object.fromEntries(
        c.member_corporations.map((m: { policy_address: string; validator: { account: string } | null }) => [
          m.policy_address,
          m.validator?.account ?? null,
        ])
      )
    }
    expect(await seated(4)).toEqual({ [A1]: A1, [A2]: A2, [A3]: null })
    expect(await seated(1)).toEqual({ [A1]: A1, [A2]: null, [A3]: null })
    // removed at 5: no longer seated, though its unbonding goes on
    expect(await seated(5)).toEqual({ [A1]: A1, [A2]: null, [A3]: null })
  })

  test('K5 the two lists are null with no node, with a node that does not answer', async () => {
    await chain()
    await council()
    await serve()
    expect((await get('/v5/council/get')).json.council).toMatchObject({
      members_without_validator: null,
      validators_without_seat: null,
    })
    await close()
    await serve(null)
    expect((await get('/v5/council/get')).json.council).toMatchObject({
      members_without_validator: null,
      validators_without_seat: null,
    })
  })

  test('a node that stalls gives null lists inside the request time', async () => {
    await chain()
    await council()
    const client = new ProxyClient({
      segmentFor: () => ({ chainId: 'test-1', initialHeight: 1 }),
      urls: { 'test-1': 'http://node.invalid' },
      processedHeight: () => 0,
      transport: () => new Promise(() => undefined),
    })
    const proxy = { client, node: { nodeInfo: async () => null, nodeLatestHeight: async () => null } }
    const api = createApiServer({ db: t.db, routes, proxy, config: testConfig({ requestTimeoutMs: 1000 }) })
    base = `http://127.0.0.1:${await api.listen(0, '127.0.0.1')}`
    close = () => api.close()
    const t0 = Date.now()
    const reply = await get('/v5/council/get')
    expect(reply.status).toBe(200)
    expect(Date.now() - t0).toBeLessThan(1000)
    expect(reply.json.council).toMatchObject({ members_without_validator: null, validators_without_seat: null })
  })

  test('a node that answers with empty lists gives empty lists', async () => {
    await chain()
    await council()
    await serve({})
    expect((await get('/v5/council/get')).json.council).toMatchObject({
      members_without_validator: [],
      validators_without_seat: [],
    })
  })

  test('Q38 a parameter is 400, the M8b ones say not available; no council indexed is 404', async () => {
    await chain()
    await serve()
    expect((await get('/v5/council/get?x=1')).status).toBe(400)
    expect((await get('/v5/council/get?trust_sections=services')).json.detail).toMatch(/not available/)
    expect((await get('/v5/council/get')).status).toBe(404)
  })
})
