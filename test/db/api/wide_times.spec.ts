import { Buffer } from 'node:buffer'
import { afterAll, afterEach, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../src/api/framework/registry'
import { buildRegistry, loadRegistry } from '../../../src/core/registry'
import { createEntityTables, tableNames } from '../../../src/core/store/entity_table'
import { type DecodedMsg, defineModule, type Fields } from '../../../src/core/types'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { digestUnit } from '../../../src/modules/di/digest'
import { DIGEST } from '../../../src/modules/di/entities'
import { diExpiry } from '../../../src/modules/di/expiry'
import {
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  NETWORK_GOVERNANCE,
} from '../../../src/modules/gf/entities'
import { addDocument, increaseVersion } from '../../../src/modules/gf/handlers'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { EXCHANGE_RATE } from '../../../src/modules/xr/entities'
import { blk, emptyBlocks, genesisDoc, isoOf, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { blankRow } from '../../helper/blank_row'
import { type GfWorld, openGfWorld } from '../../helper/gf_world'
import { FX_DEFS, makeApplier } from '../core/apply/helpers'
import { type ApiFixture, openApiFixture } from './harness'

jest.setTimeout(120000)

const at = (n: number) => T0 + BigInt(n) * SEC
const DIGEST_TEXT = Buffer.alloc(48, 7).toString('base64')
const ev = (module: string, type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module })
const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

const diModule = defineModule({
  name: 'di',
  entities: [DIGEST],
  seedAfter: [],
  skips: [],
  ticks: [diExpiry],
  handlers: digestUnit.handlers,
  seed: digestUnit.seed,
})
const gfModule = defineModule({
  name: 'gf',
  entities: [GOVERNANCE_FRAMEWORK_VERSION, GOVERNANCE_FRAMEWORK_DOCUMENT, NETWORK_GOVERNANCE],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {
    'gf/add_governance_framework_document': addDocument,
    'gf/increase_active_governance_framework_version': increaseVersion,
  },
})

// The real applier over the blocks, then the API over the same database
async function applied(blocks: ReturnType<typeof emptyBlocks>): Promise<{ fx: ApiFixture; status: string }> {
  const fx = await openApiFixture({ replay: false, registry: await loadRegistry(), routes: await loadRoutes() })
  for (const def of FX_DEFS) {
    if (!(await fx.t.db.schema.hasTable(tableNames(def).versions))) await createEntityTables(fx.t.db, def)
  }
  await fx.t.db('indexer_state').update({ partition_step: '1000' })
  const source = new MemorySource(genesisDoc('test-1', 1, T0 - 5n * SEC, {}), blocks)
  const applier = makeApplier(fx.t, source, { registry: buildRegistry([fxCore, diModule, gfModule]) })
  const result = await applier.run()
  await fx.t.db.transaction(async (trx) => {
    await fx.t.store.newEntry(trx, VERIFIABLE_SERVICE, '7')
    await fx.t.store.write(trx, VERIFIABLE_SERVICE, 7, 1, blankRow(VERIFIABLE_SERVICE, { id: 7, corporation_id: 1 }))
  })
  const now = ((BigInt(Date.now()) * SEC) / 1000n).toString()
  await fx.setState({ heartbeat_at_ns: now, processed_at_ns: now, is_running: true, history_complete: true })
  return { fx, status: result.status }
}

const digestBlocks = (expires: string) => {
  const blocks = emptyBlocks(1, 4, T0)
  blocks[1] = blk(2, at(1), {
    txs: [
      tx([ev('di', 'store_digest', { digest: DIGEST_TEXT, vs_id: '7', now: isoOf(at(1)), expires })], {}, [
        msg('/verana.di.v1.MsgStoreDigest', { corporation: 'verana1corporation', digest: DIGEST_TEXT, vsId: '7' }),
      ]),
    ],
  })
  return blocks
}

describe('a digest that expires after the last time of int8', () => {
  let fx: ApiFixture | null = null
  afterEach(async () => {
    await fx?.close()
    fx = null
  })

  test.each([
    '2262-04-11T23:47:16Z',
    '2262-04-11T23:47:17Z',
    '9999-12-31T23:59:59Z',
  ])('expires %s is applied and Get Digest serves it as given', async (expires) => {
    const run = await applied(digestBlocks(expires))
    fx = run.fx
    expect(run.status).toBe('done')
    const reply = await fx.get(`/v5/digest/get?digest=${encodeURIComponent(DIGEST_TEXT)}`)
    expect({ status: reply.status, text: reply.text.slice(0, 300) }).toMatchObject({ status: 200 })
    expect(reply.json.digest.expires).toBe(expires)
  })
})

describe('a governance framework activation with a deadline in year 2262 or later', () => {
  let fx: ApiFixture | null = null
  afterEach(async () => {
    await fx?.close()
    fx = null
  })

  test('acceptance_deadline of a long acceptance_grace is stored as computed', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), {
      txs: [
        tx([ev('gf', 'add_governance_framework_document', { gfv_id: '1', gfd_id: '1' })], {}, [
          msg('/verana.gf.v1.MsgAddGovernanceFrameworkDocument', {
            network: true,
            version: 1,
            docLanguage: 'en',
            docUrl: 'https://x.example/gf',
            docDigestSri: 'sha384-x',
          }),
        ]),
      ],
    })
    blocks[2] = blk(3, at(2), {
      txs: [
        tx(
          [
            ev('gf', 'increase_active_governance_framework_version', {
              network: 'true',
              gfv_id: '1',
              version: '1',
              active_since: isoOf(at(2)).replace('.000000000Z', 'Z'),
              acceptance_deadline: '2262-07-01T00:00:00Z',
            }),
          ],
          {},
          [
            msg('/verana.gf.v1.MsgIncreaseActiveGovernanceFrameworkVersion', {
              network: true,
              acceptanceGrace: '7430000000s',
            }),
          ]
        ),
      ],
    })
    const run = await applied(blocks)
    fx = run.fx
    expect(run.status).toBe('done')
    const row = await fx.t.db('governance_framework_version_v').whereNotNull('acceptance_deadline').first()
    expect(row.acceptance_deadline).toBe((BigInt(Date.UTC(2262, 6, 1)) * 1_000_000n).toString())
  })
})

// A rate whose `expires` is year 2191 and one whose `expires` is the last second of year 9999
describe('lists and filters across the last time of int8', () => {
  let world: GfWorld
  const LATE = 253_402_300_799n * SEC
  const EARLY = 7_000_000_000n * SEC
  const row = (expires: bigint): Fields => blankRow(EXCHANGE_RATE, { expires })

  beforeAll(async () => {
    world = await openGfWorld()
    for (const [id, expires] of [
      [1, LATE],
      [2, EARLY],
    ] as const) {
      await world.entry(EXCHANGE_RATE, String(id))
      await world.put(EXCHANGE_RATE, id, 5, row(expires))
    }
  })
  afterAll(async () => {
    await world?.close()
  })

  test('the list comes back newest id first with both times as stored', async () => {
    const reply = await world.get('/v5/exchange-rate/list')
    expect(reply.status).toBe(200)
    expect(reply.json.exchange_rates.map((r: { id: string; expires: string }) => [r.id, r.expires])).toEqual([
      ['2', '2191-10-27T12:26:40Z'],
      ['1', '9999-12-31T23:59:59Z'],
    ])
  })

  test('expires past 2262 keeps the later rate only', async () => {
    const reply = await world.get('/v5/exchange-rate/list?expires=2300-01-01T00:00:00Z')
    expect(reply.status).toBe(200)
    expect(reply.json.exchange_rates.map((r: { id: string }) => r.id)).toEqual(['1'])
  })

  test('expires in year 9999 is a valid time and keeps what ends after it', async () => {
    const before = await world.get('/v5/exchange-rate/list?expires=9999-12-31T23:59:58Z')
    expect(before.status).toBe(200)
    expect(before.json.exchange_rates.map((r: { id: string }) => r.id)).toEqual(['1'])
    const after = await world.get('/v5/exchange-rate/list?expires=9999-12-31T23:59:59Z')
    expect(after.status).toBe(200)
    expect(after.json.exchange_rates).toEqual([])
  })
})

describe('accreditations that end before and after the last time of int8', () => {
  let world: GfWorld
  const LATE = 253_402_300_799n * SEC
  const EARLY = 7_000_000_000n * SEC
  const FROM = 1_764_597_200n * SEC

  beforeAll(async () => {
    world = await openGfWorld()
    await world.entry(VERIFIABLE_SERVICE, '7')
    await world.put(VERIFIABLE_SERVICE, 7, 1, blankRow(VERIFIABLE_SERVICE, { id: 7, corporation_id: 70 }))
    await world.entry(CREDENTIAL_SCHEMA, '3')
    await world.put(CREDENTIAL_SCHEMA, 3, 1, blankRow(CREDENTIAL_SCHEMA, { id: 3, root_accreditation_ids: [] }))
    for (const [id, until] of [
      [1, EARLY],
      [2, LATE],
    ] as const) {
      await world.entry(ACCREDITATION, String(id))
      await world.put(
        ACCREDITATION,
        id,
        5,
        blankRow(ACCREDITATION, {
          id,
          vs_id: 7,
          schema_id: 3,
          role: 'ECOSYSTEM',
          onboarding_state: 'VALIDATED',
          effective_from: FROM,
          effective_until: until,
        })
      )
    }
  })
  afterAll(async () => {
    await world?.close()
  })

  const idsOf = (reply: { json: { accreditations: { id: string }[] } }): string[] =>
    reply.json.accreditations.map((a) => a.id)

  test('a minimum end past 2262 keeps the later entry and a maximum end keeps the earlier one', async () => {
    const min = await world.get('/v5/accreditation/list?min_effective_until=2300-01-01T00:00:00Z')
    expect(min.status).toBe(200)
    expect(idsOf(min)).toEqual(['2'])
    const max = await world.get('/v5/accreditation/list?max_effective_until=2300-01-01T00:00:00Z')
    expect(max.status).toBe(200)
    expect(idsOf(max)).toEqual(['1'])
  })

  test('a time of year 9999 is valid for the end bounds and for when', async () => {
    const below = await world.get('/v5/accreditation/list?max_effective_until=9999-12-31T23:59:59Z')
    expect(below.status).toBe(200)
    expect(idsOf(below)).toEqual(['1'])
    const upto = await world.get('/v5/accreditation/list?min_effective_until=9999-12-31T23:59:59Z')
    expect(upto.status).toBe(200)
    expect(idsOf(upto)).toEqual(['2'])
    const when = await world.get('/v5/accreditation/list?when=9999-12-31T23:59:58Z')
    expect(when.status).toBe(200)
    expect(idsOf(when)).toEqual(['2'])
    const modified = await world.get('/v5/accreditation/list?modified_after=9999-12-31T23:59:59Z')
    expect(modified.status).toBe(200)
    expect(idsOf(modified)).toEqual([])
  })
})
