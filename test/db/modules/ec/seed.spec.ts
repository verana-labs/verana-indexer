import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { compareAll, seedAll } from '../../../../src/core/genesis/seed'
import { buildRegistry } from '../../../../src/core/registry'
import { corporationOf } from '../../../../src/core/store/policy_map'
import type { GenesisInfo } from '../../../../src/core/types'
import co from '../../../../src/modules/co'
import ec from '../../../../src/modules/ec'
import { vsRowsOf, windowEndOf } from '../../../../src/modules/ec/vs_history'
import gf from '../../../../src/modules/gf'
import vs from '../../../../src/modules/vs'
import { nodeGenesis } from '../../../unit/modules/params/node_genesis'
import { blockCtx, openTestDb, type TestDb } from '../../core/harness'

const SEC = BigInt(1_000_000_000)
const GENESIS_TIME = BigInt(1764597200) * SEC
const RESTART_TIME = GENESIS_TIME + BigInt(1000) * SEC
const registry = buildRegistry([vs, co, gf, ec])
const ns = (text: string): bigint => BigInt(Date.parse(text)) * BigInt(1_000_000)

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [...registry.entities.values()].flat())
})
afterEach(async () => {
  await t.close()
})

const service = (id: number, owner: number) => ({
  id: String(id),
  corporation_id: String(owner),
  vid: `did:example:${id}`,
  vs_account: '',
  msg_types: [],
  period: null,
  spend_limit: [],
  fee_spend_limit: [],
  created: '2026-01-01T00:00:00Z',
})

const ecosystem = (id: number, vsId: number, over: Record<string, unknown> = {}) => ({
  id: String(id),
  vs_id: String(vsId),
  created: '2026-01-02T00:00:00Z',
  archived: false,
  language: 'en',
  active_version: 1,
  acceptance_deadline: null,
  ...over,
})

const gfv = (id: number, ecosystemId: number, version = 1) => ({
  id: String(id),
  ecosystem_id: String(ecosystemId),
  corporation_id: '0',
  created: '2026-01-02T00:00:00Z',
  version,
  active_since: '2026-01-02T00:00:00Z',
})
const gfd = (id: number, gfvId: number) => ({
  id: String(id),
  gfv_id: String(gfvId),
  created: '2026-01-02T00:00:00Z',
  language: 'en',
  url: 'https://example.com/gf.pdf',
  digest_sri: 'sha384-abc',
})

const params = {
  vs_registration_deposit: '0',
  ecosystem_creation_deposit: '0',
  vid_rotation_max_transition: '15552000s',
  vs_account_fee_period: '86400s',
}

const state = (ecosystems: unknown[], versions: unknown[] = [], documents: unknown[] = []) =>
  nodeGenesis({
    vs: { params, verifiable_services: [service(1, 1), service(2, 1), service(3, 2)] },
    ec: { ecosystems },
    gf: { params: { gf_acceptance_grace_min: '2592000s' }, versions, documents },
  })

async function seed(height: number, timeNs: bigint, appState: unknown, restart: boolean) {
  const genesis: GenesisInfo = {
    chainId: restart ? 'chain-2' : 'chain-1',
    initialHeight: height,
    genesisTimeNs: timeNs,
    kind: restart ? 'EXPORTED' : 'FIRST',
    vprId: 'chain-1',
  }
  await t.db.transaction(async (trx) => {
    const env = { registry, ctx: blockCtx(t, trx, height, timeNs), genesis, appState }
    if (restart) await compareAll(env)
    else await seedAll(env)
    await t.items.flush(trx)
  })
}

const genesisItems = (type: string) =>
  t.db('activity_items').where({ entity_type: type, origin: 'GENESIS' }).orderBy('id')
const live = (id: string) => t.db('ecosystem_v').where('entry_id', id).whereNull('valid_to').first()

// Selects of a table, and those among them that read a list of entries at once
async function readsOf(table: string, run: () => Promise<void>): Promise<{ all: number; batch: number }> {
  const reads: string[] = []
  const listener = (q: { sql: string }) => {
    if (q.sql.startsWith('select') && q.sql.includes(`"${table}"`)) reads.push(q.sql)
  }
  t.db.on('query', listener)
  try {
    await run()
  } finally {
    t.db.removeListener('query', listener)
  }
  return { all: reads.length, batch: reads.filter((r) => /"entry_id" in \(/.test(r)).length }
}

describe('restart reads', () => {
  const many = (n: number) => Array.from({ length: n }, (_, i) => ecosystem(i + 1, 1))

  test('the seeder reads the held ecosystems once per chunk, and not at a first genesis', async () => {
    expect((await readsOf('ecosystem_v', () => seed(1, GENESIS_TIME, state(many(6)), false))).batch).toBe(0)
    const restart = await readsOf('ecosystem_v', () => seed(5, RESTART_TIME, state(many(6)), true))
    expect(restart.batch).toBe(1)
    // the compare reads each record, the seeder one chunk, and one read checks for absent ecosystems
    expect(restart.all).toBe(6 + 1 + 1)
  })
})

describe('genesis ecosystems', () => {
  test('E8 E28 each ecosystem is seeded with one GENESIS item, creation_fee and archived_at null', async () => {
    await seed(1, GENESIS_TIME, state([ecosystem(1, 1), ecosystem(2, 3, { archived: true })]), false)
    expect(await live('1')).toMatchObject({
      vs_id: '1',
      created: ns('2026-01-02T00:00:00Z').toString(),
      archived: false,
      active_version: 1,
      acceptance_deadline: null,
      archived_at: null,
      creation_fee: null,
    })
    expect(await live('2')).toMatchObject({ archived: true, archived_at: null, creation_fee: null })
    const items = await genesisItems('ECOSYSTEM')
    expect(items.map((i) => [i.entity_key, i.previous, i.attributes, i.event_type])).toEqual([
      ['1', {}, {}, null],
      ['2', {}, {}, null],
    ])
    expect(items[0].changes).toMatchObject({
      id: '1',
      vs_id: '1',
      language: 'en',
      archived_at: null,
      creation_fee: null,
    })
    expect(items[0].vs_ids).toEqual(['1'])
    expect(items[0].corporation_ids).toEqual(['1'])
  })

  test('E8 a deadline and an active version above 1 are kept', async () => {
    await seed(
      1,
      GENESIS_TIME,
      state([ecosystem(1, 1, { active_version: 3, acceptance_deadline: '2026-02-01T00:00:00Z' })]),
      false
    )
    expect(await live('1')).toMatchObject({
      active_version: 3,
      acceptance_deadline: ns('2026-02-01T00:00:00Z').toString(),
    })
  })

  test('E9 E28 the versions and documents of ecosystems are seeded next to those of corporations', async () => {
    await seed(
      1,
      GENESIS_TIME,
      state(
        [ecosystem(1, 1)],
        [gfv(5, 1), gfv(6, 1, 2), { ...gfv(7, 0), ecosystem_id: '0', corporation_id: '1' }],
        [gfd(8, 5), gfd(9, 7)]
      ),
      false
    )
    expect(
      (await t.db('governance_framework_version_v').whereNotNull('ecosystem_id').orderBy('entry_id')).map((r) => [
        r.entry_id,
        r.version,
      ])
    ).toEqual([
      ['5', 1],
      ['6', 2],
    ])
    expect(
      (await t.db('governance_framework_document_v').whereIn('gfv_id', ['5', '6'])).map((r) => r.entry_id)
    ).toEqual(['8'])
    expect(await t.db('governance_framework_version_v').where('entry_id', '7').first()).toMatchObject({
      corporation_id: '1',
    })
    const items = await genesisItems('GOVERNANCE_FRAMEWORK_VERSION')
    const version = items.find((i) => i.entity_key === '5')
    expect(version.vs_ids).toEqual(['1'])
    expect(version.corporation_ids).toEqual(['1'])
    expect(items.find((i) => i.entity_key === '7').corporation_ids).toEqual(['1'])
  })

  test('A20 each ecosystem has one open identifier row from created at the initial height', async () => {
    await seed(7, GENESIS_TIME, state([ecosystem(1, 1)]), false)
    const rows = await vsRowsOf(t.db, [1], 7)
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ vsId: 1, fromHeight: 7, until: null, transitionUntil: null })
    expect(rows[0].from).toBe(ns('2026-01-02T00:00:00Z'))
  })
})

describe('the fields of the frameworks the export lacks', () => {
  const deadline = '2026-02-01T00:00:00Z'
  const world = () => state([ecosystem(1, 1, { acceptance_deadline: deadline })], [gfv(2, 1)], [gfd(3, 2)])
  const version = () => t.db('governance_framework_version_v').where('entry_id', '2').whereNull('valid_to').first()
  const document = () => t.db('governance_framework_document_v').where('entry_id', '3').whereNull('valid_to').first()

  test('a first genesis: no document fee, and the version item carries the subject deadline', async () => {
    await seed(1, GENESIS_TIME, world(), false)
    expect((await version()).acceptance_deadline).toBe(ns(deadline).toString())
    expect((await document()).creation_fee).toBeNull()
    const [gfvItem] = await genesisItems('GOVERNANCE_FRAMEWORK_VERSION')
    expect(gfvItem.changes.acceptance_deadline).toBe(deadline)
    expect((await genesisItems('GOVERNANCE_FRAMEWORK_DOCUMENT'))[0].changes.creation_fee).toBeNull()
  })

  test('a restart keeps the document fee and the deadline, with no item', async () => {
    await seed(1, GENESIS_TIME, world(), false)
    const fee = { denom: 'uvna', amount: '7' }
    await t.db('governance_framework_document_v').where('entry_id', '3').update({ creation_fee: fee })
    await seed(10, RESTART_TIME, world(), true)
    expect((await document()).creation_fee).toEqual(fee)
    expect((await version()).acceptance_deadline).toBe(ns(deadline).toString())
    expect(await genesisItems('GOVERNANCE_FRAMEWORK_VERSION')).toHaveLength(1)
    expect(await genesisItems('GOVERNANCE_FRAMEWORK_DOCUMENT')).toHaveLength(1)
  })
})

describe('restart from an export', () => {
  const first = async () => {
    await seed(1, GENESIS_TIME, state([ecosystem(1, 1), ecosystem(2, 3)]), false)
    // the indexed ecosystem 1 was created by an event, then archived
    await t
      .db('ecosystem_v')
      .where('entry_id', '1')
      .update({ creation_fee: { denom: 'uvna', amount: '5' } })
  }

  test('E26 an equal ecosystem gives no item and keeps its creation fee', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 1), ecosystem(2, 3)]), true)
    expect(await genesisItems('ECOSYSTEM')).toHaveLength(2)
    expect((await live('1')).creation_fee).toEqual({ denom: 'uvna', amount: '5' })
  })

  test('E26 a different ecosystem gets a GENESIS item with the exported state and keeps the creation fee', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 1, { language: 'fr' }), ecosystem(2, 3)]), true)
    const items = await genesisItems('ECOSYSTEM')
    expect(items).toHaveLength(3)
    expect(items[2]).toMatchObject({ entity_key: '1', height: '10', previous: {} })
    expect(items[2].changes).toMatchObject({ language: 'fr', vs_id: '1' })
    expect(await live('1')).toMatchObject({ language: 'fr', creation_fee: { denom: 'uvna', amount: '5' } })
  })

  test('E26 the archive time stays while the flag is the same and clears when the export differs', async () => {
    await first()
    const stamp = ns('2026-01-05T00:00:00Z').toString()
    await t.db('ecosystem_v').where('entry_id', '1').update({ archived: true, archived_at: stamp })
    await seed(10, RESTART_TIME, state([ecosystem(1, 1, { archived: true }), ecosystem(2, 3)]), true)
    expect((await live('1')).archived_at).toBe(stamp)
    await seed(20, RESTART_TIME + SEC, state([ecosystem(1, 1), ecosystem(2, 3)]), true)
    expect(await live('1')).toMatchObject({ archived: false, archived_at: null })
  })

  test('E26 step 4: a different vs_id closes the open row at genesis_time without a window and opens one', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 2), ecosystem(2, 3)]), true)
    const rows = await vsRowsOf(t.db, [1], 10)
    expect(rows.map((r) => [r.vsId, r.fromHeight, r.untilHeight])).toEqual([
      [1, 1, 10],
      [2, 10, null],
    ])
    expect(rows[0].until).toBe(RESTART_TIME)
    expect(rows[0].transitionUntil).toBeNull()
    expect(windowEndOf(rows[0])).toBe(RESTART_TIME)
    expect(windowEndOf(rows[1])).toBeNull()
    expect(rows[1].from).toBe(RESTART_TIME)
    expect(await live('1')).toMatchObject({ vs_id: '2' })
  })

  test('E26 a row closed with no window serves a null transition_until and is a window that ended at genesis_time', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 2), ecosystem(2, 3)]), true)
    const [closed] = await t.db('ecosystem_vs_history').where({ ecosystem_id: '1', vs_id: '1' })
    expect([closed.until_at, closed.until_height, closed.transition_until]).toEqual([String(RESTART_TIME), '10', null])
  })

  test('E26 an equal vs_id leaves the identifier rows alone', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 1), ecosystem(2, 3)]), true)
    expect(await vsRowsOf(t.db, [1], 10)).toHaveLength(1)
  })

  test('A25 an indexed ecosystem the export lacks stops the restart: the history is incomplete', async () => {
    await first()
    await expect(seed(10, RESTART_TIME, state([ecosystem(1, 1)]), true)).rejects.toThrow(/history incomplete/)
  })

  test('a new ecosystem in the export is created with its first row at created', async () => {
    await first()
    await seed(10, RESTART_TIME, state([ecosystem(1, 1), ecosystem(2, 3), ecosystem(3, 2)]), true)
    expect(await live('3')).toMatchObject({ vs_id: '2', creation_fee: null, archived_at: null })
    const [row] = await vsRowsOf(t.db, [3], 10)
    expect(row.from).toBe(ns('2026-01-02T00:00:00Z'))
  })
})
