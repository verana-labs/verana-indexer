import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { corporationOf } from '../../../src/core/store/policy_map'
import type { ChainEvent, DecodedMsg, Handler, Trx } from '../../../src/core/types'
import { createCorporation } from '../../../src/modules/co/create'
import { archiveEcosystem } from '../../../src/modules/ec/archive'
import { createEcosystem } from '../../../src/modules/ec/create'
import { registerVerifiableService } from '../../../src/modules/vs/handlers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = 1000000000n
const T0 = 1764597200n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const NOW = '2025-12-01T13:53:25Z'
const addr = (n: number): string => toBech32('verana', new Uint8Array(20).fill(n))

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [])
})
afterEach(async () => {
  await t.close()
})

async function run(handler: Handler, height: number, msg: DecodedMsg, event: ChainEvent, events: ChainEvent[] = []) {
  await t.db.transaction(async (trx: Trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(msg, { events: [...events, event] }), event)
    await handler(ctx)
    await t.items.flush(trx)
    await t.metrics.flush(trx, height, timeAt(height))
  })
}

// The log rows of a metric written at a height: kind/id to value
async function written(metric: string, height: number): Promise<Record<string, string>> {
  const rows = (await t
    .db('entity_metric_changes')
    .where({ metric, height: String(height) })
    .orderBy(['kind', 'id'])
    .select('kind', 'id', t.db.raw('value::text AS value'))) as { kind: string; id: string; value: string }[]
  return Object.fromEntries(rows.map((r) => [`${r.kind}/${r.id}`, r.value]))
}

const registerMsg = (): DecodedMsg => ({
  typeUrl: '/verana.vs.v1.MsgRegisterVerifiableService',
  value: {},
  inner: null,
})

describe('the statistics written by the handlers', () => {
  test('a registered service counts once on the network', async () => {
    const event = chainEvent('register_verifiable_service', {
      vs_id: '7',
      vid: 'did:example:a',
      corporation_id: '4',
      now: NOW,
    })
    await run(registerVerifiableService, 5, registerMsg(), event)
    expect(await written('verifiable_services', 5)).toEqual({ 'GLOBAL/0': '1' })
    expect(await written('corporations', 5)).toEqual({})
  })

  test('a created corporation counts itself and its own service entry', async () => {
    const policy = addr(1)
    const creator = addr(2)
    const group = [
      chainEvent('cosmos.group.v1.EventCreateGroup', { group_id: '"5"' }, { module: 'group', seq: 0 }),
      chainEvent('cosmos.group.v1.EventCreateGroupPolicy', { address: `"${policy}"` }, { module: 'group', seq: 1 }),
    ]
    const event = chainEvent(
      'create_corporation',
      {
        corporation_id: '4',
        policy_address: policy,
        accepted_ngf_version: '1',
        vs_id: '7',
        vid: 'did:example:a',
        gfv_id: '9',
        gfd_id: '11',
        deposit: '5000000',
        now: NOW,
      },
      { module: 'co', seq: 2 }
    )
    const msg: DecodedMsg = {
      typeUrl: '/verana.co.v1.MsgCreateCorporation',
      value: {
        signer: creator,
        members: [{ address: creator, weight: '1', metadata: '' }],
        language: 'fr-CA',
        docUrl: 'https://example.com/gf.pdf',
        docDigestSri: 'sha384-abc',
        vid: 'did:example:a',
        ngfVersion: 1,
      },
      inner: null,
    }
    await run(createCorporation, 6, msg, event, group)
    expect(await written('corporations', 6)).toEqual({ 'GLOBAL/0': '1' })
    expect(await written('verifiable_services', 6)).toEqual({ 'GLOBAL/0': '1' })
  })

  describe('an ecosystem', () => {
    const create = (height: number) =>
      run(
        createEcosystem,
        height,
        { typeUrl: '/verana.ec.v1.MsgCreateEcosystem', value: { vsId: 7n, language: 'fr' }, inner: null },
        chainEvent('create_ecosystem', { ecosystem_id: '3', gfv_id: '10', gfd_id: '11', now: NOW }, { module: 'ec' })
      )
    const archive = (height: number, archived: boolean) =>
      run(
        archiveEcosystem,
        height,
        {
          typeUrl: '/verana.ec.v1.MsgArchiveEcosystem',
          value: { id: 3n, ...(archived ? { archive: true } : {}) },
          inner: null,
        },
        chainEvent('archive_ecosystem', { ecosystem_id: '3' }, { module: 'ec' })
      )

    test('is active when created, moves to archived and back', async () => {
      await create(10)
      expect(await written('active_ecosystems', 10)).toEqual({ 'ECOSYSTEM/3': '1', 'GLOBAL/0': '1' })
      expect(await written('archived_ecosystems', 10)).toEqual({})
      await archive(11, true)
      expect(await written('active_ecosystems', 11)).toEqual({ 'ECOSYSTEM/3': '0', 'GLOBAL/0': '0' })
      expect(await written('archived_ecosystems', 11)).toEqual({ 'ECOSYSTEM/3': '1', 'GLOBAL/0': '1' })
      await archive(12, false)
      expect(await written('active_ecosystems', 12)).toEqual({ 'ECOSYSTEM/3': '1', 'GLOBAL/0': '1' })
      expect(await written('archived_ecosystems', 12)).toEqual({ 'ECOSYSTEM/3': '0', 'GLOBAL/0': '0' })
    })
  })
})
