import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { compareAll, seedAll } from '../../../../src/core/genesis/seed'
import { buildRegistry } from '../../../../src/core/registry'
import { corporationOf } from '../../../../src/core/store/policy_map'
import type { GenesisInfo } from '../../../../src/core/types'
import vs from '../../../../src/modules/vs'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { formerRowsOf, vidRefsOfBlock, vidRowsOf, windowEndOf } from '../../../../src/modules/vs/vid_history'
import { blockCtx, openTestDb, type TestDb } from '../../core/harness'

const SEC = BigInt(1_000_000_000)
const GENESIS_TIME = BigInt(1764597200) * SEC
const registry = buildRegistry([vs])

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [...registry.entities.values()].flat())
})
afterEach(async () => {
  await t.close()
})

const params = {
  vs_registration_deposit: '0',
  ecosystem_creation_deposit: '0',
  vid_rotation_max_transition: '15552000s',
  vs_account_fee_period: '86400s',
}

const entry = (id: number, vid: string, over: Record<string, unknown> = {}) => ({
  id: String(id),
  corporation_id: String(id),
  vid,
  vs_account: '',
  msg_types: [],
  period: null,
  fee_spend_limit: [],
  created: '2026-01-01T00:00:00Z',
  ...over,
})

const appState = (entries: unknown[], budgets: unknown[] = []) => ({
  vs: { params, verifiable_services: entries, vs_account_budgets: budgets },
})

async function seed(height: number, timeNs: bigint, state: unknown, restart: boolean) {
  const genesis: GenesisInfo = {
    chainId: restart ? 'chain-2' : 'chain-1',
    initialHeight: height,
    genesisTimeNs: timeNs,
    kind: restart ? 'EXPORTED' : 'FIRST',
    vprId: 'chain-1',
  }
  await t.db.transaction(async (trx) => {
    const env = { registry, ctx: blockCtx(t, trx, height, timeNs), genesis, appState: state }
    if (restart) await compareAll(env)
    else await seedAll(env)
    await t.items.flush(trx)
  })
}

const items = () => t.db('activity_items').where('entity_type', 'VERIFIABLE_SERVICE').orderBy('id')
const rowsOf = (id: number) => vidRowsOf(t.db, id, 1_000_000)

describe('genesis entries', () => {
  test('the vs_account of an entry is stored in lower case', async () => {
    await seed(1, GENESIS_TIME, appState([entry(1, 'did:a', { vs_account: 'VERANA1XYZ' })]), false)
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 1, 1))?.fields.vs_account).toBe('verana1xyz')
  })

  test('reserved_vid is taken as exported, an empty one is null', async () => {
    await seed(
      1,
      GENESIS_TIME,
      appState([entry(1, 'did:a', { reserved_vid: 'did:r' }), entry(2, 'did:b', { reserved_vid: '' })]),
      false
    )
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 1, 1))?.fields.reserved_vid).toBe('did:r')
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 2, 1))?.fields.reserved_vid).toBeNull()
    expect(await t.db('vid_history')).toHaveLength(2)
  })

  test('a restart takes reserved_vid from the export', async () => {
    await seed(1, GENESIS_TIME, appState([entry(1, 'did:a', { reserved_vid: 'did:r' })]), false)
    await seed(500, GENESIS_TIME + BigInt(500) * SEC, appState([entry(1, 'did:a', { reserved_vid: '' })]), true)
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 1, 500))?.fields.reserved_vid).toBeNull()
    const last = (await items()).at(-1)
    expect(last).toMatchObject({ origin: 'GENESIS', height: '500' })
    expect(last.changes.reserved_vid).toBeNull()
  })

  test('each entry gets one open identifier row from its creation, linked by its GENESIS item', async () => {
    const created = BigInt(Date.parse('2026-01-01T00:00:00Z')) * BigInt(1_000_000)
    await seed(
      1,
      GENESIS_TIME,
      appState(
        [
          entry(1, 'did:a'),
          entry(2, 'did:b', {
            vs_account: 'verana1x',
            msg_types: ['MSG_TYPE_STORE_DIGEST'],
            period: '3600s',
            fee_spend_limit: [{ denom: 'uvna', amount: '4' }],
          }),
        ],
        [{ vs_id: '2', spend_limit: [{ denom: 'uvna', amount: '40' }], remaining_spend: [], expiration: null }]
      ),
      false
    )
    const [row] = await rowsOf(1)
    expect(row).toMatchObject({ vid: 'did:a', acquiredAt: created, acquiredHeight: 1, replacedAt: null })
    const seeded = await items()
    expect(seeded.map((i) => i.origin)).toEqual(['GENESIS', 'GENESIS'])
    expect(seeded[0].vid_refs.map(String)).toEqual([String(row.id)])
    expect(seeded[0].vs_ids.map(String)).toEqual(['1'])
    const second = await t.store.get(t.db, VERIFIABLE_SERVICE, 2, 1)
    expect(second?.fields).toMatchObject({
      vs_account: 'verana1x',
      msg_types: ['MSG_TYPE_STORE_DIGEST'],
      period: BigInt(3600),
      spend_limit: [{ denom: 'uvna', amount: '40' }],
      fee_spend_limit: [{ denom: 'uvna', amount: '4' }],
      modified: GENESIS_TIME,
    })
    const first = await t.store.get(t.db, VERIFIABLE_SERVICE, 1, 1)
    expect(first?.fields.spend_limit).toEqual([])
  })
})

describe('restart: the identifier history is kept (step 4)', () => {
  beforeEach(async () => {
    await seed(1, GENESIS_TIME, appState([entry(1, 'did:a'), entry(2, 'did:b'), entry(3, 'did:c')]), false)
  })
  const RESTART_TIME = GENESIS_TIME + BigInt(500) * SEC

  test('an unchanged export writes no item and no row', async () => {
    const before = (await items()).length
    await seed(500, RESTART_TIME, appState([entry(1, 'did:a'), entry(2, 'did:b'), entry(3, 'did:c')]), true)
    expect((await items()).length).toBe(before)
    expect(await t.db('vid_history').count('* as c')).toEqual([{ c: '3' }])
  })

  test('a different vid closes the open row at the genesis time with no window and opens a new one', async () => {
    await seed(500, RESTART_TIME, appState([entry(1, 'did:a2'), entry(2, 'did:b'), entry(3, 'did:c')]), true)
    const [old, fresh] = await rowsOf(1)
    expect(old).toMatchObject({
      vid: 'did:a',
      replacedAt: RESTART_TIME,
      replacedHeight: 500,
      transitionUntil: null,
    })
    expect(windowEndOf(old)).toBe(RESTART_TIME)
    expect(windowEndOf(fresh)).toBeNull()
    expect(fresh).toMatchObject({ vid: 'did:a2', acquiredAt: RESTART_TIME, acquiredHeight: 500, replacedAt: null })
    const last = (await items()).at(-1)
    expect(last.origin).toBe('GENESIS')
    expect(last.height).toBe('500')
    expect(last.vid_refs.map(String)).toEqual([String(fresh.id)])
    expect(last.changes).toMatchObject({ vid: 'did:a2' })
    // the entries that did not change keep their only row
    expect(await rowsOf(2)).toHaveLength(1)
  })

  test('a row closed with no window never matches as FORMER, at the block or after it', async () => {
    await seed(500, RESTART_TIME, appState([entry(1, 'did:a2'), entry(2, 'did:b'), entry(3, 'did:c')]), true)
    const [old, fresh] = await rowsOf(1)
    expect(await vidRefsOfBlock(t.db, 1, 500)).toEqual([fresh.id])
    expect(await formerRowsOf(t.db, [1], 500, RESTART_TIME)).toEqual([])
    expect(await formerRowsOf(t.db, [1], 600, RESTART_TIME + BigInt(1) * SEC)).toEqual([])
    expect(old.transitionUntil).toBeNull()
  })

  test('an exported vid that an entry held before gets a new row', async () => {
    await seed(500, RESTART_TIME, appState([entry(1, 'did:a2'), entry(2, 'did:b'), entry(3, 'did:c')]), true)
    await seed(
      900,
      RESTART_TIME + BigInt(400) * SEC,
      appState([entry(1, 'did:a'), entry(2, 'did:b'), entry(3, 'did:c')]),
      true
    )
    expect((await rowsOf(1)).map((r) => [r.vid, r.acquiredHeight, r.replacedHeight])).toEqual([
      ['did:a', 1, 500],
      ['did:a2', 500, 900],
      ['did:a', 900, null],
    ])
  })

  test('an entry the indexer never saw gets its first row at its creation time', async () => {
    await seed(
      500,
      RESTART_TIME,
      appState([
        entry(1, 'did:a'),
        entry(2, 'did:b'),
        entry(3, 'did:c'),
        entry(4, 'did:d', { created: '2026-02-02T00:00:00Z' }),
      ]),
      true
    )
    const [row] = await rowsOf(4)
    expect(row).toMatchObject({ vid: 'did:d', acquiredHeight: 500, replacedAt: null })
    expect(row.acquiredAt).toBe(BigInt(Date.parse('2026-02-02T00:00:00Z')) * BigInt(1_000_000))
  })
})
