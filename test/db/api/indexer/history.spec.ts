import { Buffer } from 'node:buffer'
import { toBech32 } from '@cosmjs/encoding'
import { afterAll, afterEach, beforeAll, describe, expect, test } from '@jest/globals'
import { createEntityTables } from '../../../../src/core/store/entity_table'
import type { EntityDef, Trx } from '../../../../src/core/types'
import { COMPOSITE_ENTITY } from '../../../fixtures/entities'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { chainEvent, handlerCtx, txBatch } from '../../core/harness'
import {
  dropSynthetic,
  expectProblem,
  FIRST_END,
  type IndexerFixture,
  insertItems,
  LAST,
  openIndexerFixture,
  SECOND_START,
} from './fixture'

const SHAPE = { milestone: 'M1b', closed: true } as const
const DELEGATE = toBech32('verana', new Uint8Array(20).fill(5))
const OTHER = toBech32('verana', new Uint8Array(20).fill(6))
const KEY = `4/${DELEGATE}`
const T0 = 1764597200n * 1000000000n

// A delegate authorization written by the real item writer: created, updated, deleted, created again under the same key
const DEF: EntityDef = { ...COMPOSITE_ENTITY, type: 'DELEGATE_AUTHORIZATION', table: 'fx_delegate' }

let f: IndexerFixture
let baseline: Record<string, unknown>
const written: Record<string, { id: string; height: number }[]> = {}

async function write(key: string, entryId: number, height: number, fields: Record<string, unknown>) {
  const t = f.fx.t
  await t.db.transaction(async (trx: Trx) => {
    const ctx = handlerCtx(t, trx, height, T0 + BigInt(height), txBatch(null), chainEvent('grant', { module: 'de' }))
    const item = await t.items.emit(ctx, DEF, entryId, key, fields)
    await t.store.write(trx, DEF, entryId, height, fields)
    await t.items.flush(trx)
    written[key] = [...(written[key] ?? []), { id: String(item.id), height }]
  })
}

beforeAll(async () => {
  f = await openIndexerFixture()
  baseline = await f.fx.t.db('indexer_state').where('id', 1).first()
  const t = f.fx.t
  await createEntityTables(t.db, DEF)
  for (const key of [KEY, `4/${OTHER}`]) {
    const first = await t.db.transaction((trx: Trx) => t.store.newEntry(trx, DEF, key))
    await write(key, first, 100, { vs_id: 4, limit: 5 })
    await write(key, first, 120, { limit: 9 })
    if (key !== KEY) continue
    await write(key, first, 150, {
      deleted: true,
      deleted_at: 150_000_000_000,
      deleted_height: 150,
      end_reason: 'REPLACED',
      deleted_tx_hash: 'D3A1',
    })
    const second = await t.db.transaction((trx: Trx) => t.store.newEntry(trx, DEF, key))
    await write(key, second, 200, { vs_id: 4, limit: 7 })
  }
})
afterEach(async () => {
  await dropSynthetic(f.fx.t.db)
  await f.setState({
    is_running: baseline.is_running,
    processed_height: baseline.processed_height,
    chain_applied_height: baseline.chain_applied_height,
  })
})
afterAll(async () => {
  await f.close()
})

const url = (type: string, key: string, query = '') =>
  `/v5/indexer/history?entity_type=${type}&entity_key=${encodeURIComponent(key)}${query}`
const ids = (reply: { json: { activity: { id: string }[] } }) => reply.json.activity.map((i) => i.id)
const params = (key: string, query = '', headers: Record<string, string> = {}) =>
  f.get(url('MODULE_PARAMS', key, query.replace(/^\?/, '&')), headers)

// the stored items of a key, by id, as the database has them
const stored = async (type: string, key: string, upTo = LAST) =>
  (
    await f.fx.t
      .db('activity_items')
      .where({ entity_type: type, entity_key: key })
      .where('height', '<=', upTo)
      .orderBy('id')
  ).map((r: { id: string }) => r.id)

describe('Get Entity History (L5420-5460)', () => {
  test('B44 B45 P11 the envelope with the requested type and key, items newest first', async () => {
    const r = await params('vs')
    expect(r.status).toBe(200)
    expectRegistryShape('HistoryEnvelope', r.json, SHAPE)
    expect(Object.keys(r.json)).toEqual(['block_height', 'entity_type', 'entity_key', 'activity'])
    expect(r.json).toMatchObject({ block_height: String(LAST), entity_type: 'MODULE_PARAMS', entity_key: 'vs' })
    const expected = (await stored('MODULE_PARAMS', 'vs')).reverse()
    expect(expected.length).toBeGreaterThanOrEqual(2)
    expect(ids(r)).toEqual(expected)
    for (const item of r.json.activity) {
      expectRegistryShape('ActivityItem', item, SHAPE)
      expect(item).toMatchObject({ entity_type: 'MODULE_PARAMS', entity_key: 'vs' })
    }
  })

  test('P12 the GENESIS item is the oldest, at the initial height and the genesis time', async () => {
    const r = await params('vs', '?sort=id')
    expect(r.json.activity[0]).toMatchObject({
      origin: 'GENESIS',
      height: '1',
      time: '2026-12-15T19:30:23.798889044Z',
      event: null,
      attributes: {},
      previous: {},
    })
    expect(r.json.activity[0].changes).toMatchObject({ vs_registration_deposit: '0' })
    expect(r.json.activity[1]).toMatchObject({ origin: 'PROPOSAL', height: '37' })
    expect(r.json.activity[1].previous).toEqual({ vs_registration_deposit: '0' })
  })

  test('P12 items of other keys and other types are not in the timeline', async () => {
    for (const key of ['ac', 'cs', 'ds', 'gf', 'td', 'xr']) {
      const r = await params(key)
      for (const item of r.json.activity) expect(item.entity_key).toBe(key)
    }
    expect(ids(await params('vs'))).not.toContain((await stored('MODULE_PARAMS', 'ac'))[0])
  })

  test('P10 sort accepts id, +id and -id; the default is newest first', async () => {
    const asc = (await stored('MODULE_PARAMS', 'vs')).map(String)
    expect(ids(await params('vs', '?sort=id'))).toEqual(asc)
    expect(ids(await params('vs', '?sort=%2Bid'))).toEqual(asc)
    expect(ids(await params('vs', '?sort=-id'))).toEqual([...asc].reverse())
    for (const bad of ['height', 'time', '', '+id', 'id,-id']) expectProblem(await params('vs', `?sort=${bad}`), 400)
    expectProblem(await params('vs', '?cursor=abc'), 400)
  })

  test('P2 P3 limit, min_id and max_id', async () => {
    const asc = await stored('MODULE_PARAMS', 'vs')
    expect(ids(await params('vs', '?limit=1'))).toEqual([asc.at(-1)])
    expect(ids(await params('vs', `?min_id=${asc[1]}&sort=id`))).toEqual(asc.slice(1))
    expect(ids(await params('vs', `?max_id=${asc[1]}`))).toEqual([asc[0]])
    expect(ids(await params('vs', `?min_id=${asc.at(-1)}&max_id=${asc.at(-1)}`))).toEqual([])
    for (const bad of ['0', '1025', 'x']) expectProblem(await params('vs', `?limit=${bad}`), 400)
  })

  test('P4 paging newest first with max_id and the pinned header covers the timeline once', async () => {
    const asc = await stored('MODULE_PARAMS', 'vs')
    const seen: string[] = []
    let max: string | null = null
    for (let guard = 0; guard < 10; guard++) {
      const r = await params('vs', `?limit=1${max ? `&max_id=${max}` : ''}`, { 'At-Block-Height': String(LAST) })
      if (r.json.activity.length === 0) break
      expect(r.json.block_height).toBe(String(LAST))
      seen.push(...ids(r))
      max = ids(r).at(-1) as string
    }
    expect(seen).toEqual([...asc].reverse())
  })

  test('B2 P12 the response block cuts the timeline: only items at or before it', async () => {
    const before = await params('vs', '', { 'At-Block-Height': '36' })
    expect(before.json.block_height).toBe('36')
    expect(before.json.activity).toHaveLength(1)
    expect(before.json.activity[0].origin).toBe('GENESIS')
    const at37 = await params('vs', '', { 'At-Block-Height': '37' })
    expect(at37.json.activity).toHaveLength(2)
    expect(await stored('MODULE_PARAMS', 'vs', 37)).toHaveLength(2)
    expect((await params('vs', '', { 'At-Block-Height': String(FIRST_END) })).json.activity).toHaveLength(2)
    expect(ids(await params('vs', '', { 'At-Block-Height': String(SECOND_START) }))).toEqual(
      (await stored('MODULE_PARAMS', 'vs', SECOND_START)).reverse()
    )
  })

  test('B3 A11 a block in the gap between the segments or above the tip is 400', async () => {
    for (const h of [FIRST_END + 1, 500, SECOND_START - 1, LAST + 1])
      expectProblem(await params('vs', '', { 'At-Block-Height': String(h) }), 400)
  })

  test('P12 items of a block above the last processed one are not served', async () => {
    await insertItems(f.fx.t.db, [{ id: 1000, height: LAST + 1, entity_type: 'GROUP', entity_key: '3' }])
    await f.setState({ chain_applied_height: String(LAST + 1) })
    expectProblem(await f.get(url('GROUP', '3')), 404)
  })
})

describe('Get Entity History errors (B46, A16)', () => {
  test('B46 the eight types with their own history method are 400', async () => {
    for (const type of [
      'VERIFIABLE_SERVICE',
      'CORPORATION',
      'ECOSYSTEM',
      'CREDENTIAL_SCHEMA',
      'ACCREDITATION',
      'TRUST_DEPOSIT',
      'PARTICIPATION_TRUST_DEPOSIT',
      'EXCHANGE_RATE',
    ]) {
      const problem = expectProblem(await f.get(url(type, '1')), 400)
      expect(problem.detail).toContain('entity_type')
    }
  })

  test('B46 an unknown type, a lower-case name, a number and a missing type are 400', async () => {
    for (const type of ['NOPE', 'group', '7', '']) expectProblem(await f.get(url(type, '1')), 400)
    expectProblem(await f.get('/v5/indexer/history?entity_key=1'), 400)
  })

  test('B46 a missing entity_key is 400, an empty one too', async () => {
    expectProblem(await f.get('/v5/indexer/history?entity_type=GROUP'), 400)
    expectProblem(await f.get('/v5/indexer/history?entity_type=GROUP&entity_key='), 400)
  })

  test('B8 an unknown parameter and a repeated one are 400', async () => {
    expectProblem(await f.get(`${url('GROUP', '1')}&include_deleted=true`), 400)
    expectProblem(await f.get(`${url('GROUP', '1')}&entity_key=2`), 400)
  })

  test('A16 a key that does not have the format of its type is 400, not 404', async () => {
    const bad: [string, string][] = [
      ['GROUP', '0'],
      ['GROUP', '01'],
      ['GROUP', 'a'],
      ['GROUP', '1/2'],
      ['GROUP_PROPOSAL', '-1'],
      ['SPONSORSHIP', '3'],
      ['SPONSORSHIP', '3/x'],
      ['ECOSYSTEM_ACCEPTANCE', '3/4/5'],
      ['ECOSYSTEM_BAR', '3/'],
      ['DELEGATE_AUTHORIZATION', DELEGATE],
      ['DELEGATE_AUTHORIZATION', `4/${DELEGATE.slice(0, -1)}x`],
      ['FEE_GRANT', `4/${toBech32('cosmos', new Uint8Array(20))}`],
      ['EXCHANGE_RATE_AUTHORIZATION', `x/${DELEGATE}`],
      ['VALIDATOR', '7'],
      ['EPOCH', '-1'],
      ['EPOCH', '00'],
      ['MODULE_PARAMS', 'co'],
      ['MODULE_PARAMS', 'VS'],
      ['NETWORK_GOVERNANCE', 'net'],
      ['DIGEST', 'abc'],
      ['DIGEST', Buffer.alloc(32).toString('base64')],
    ]
    for (const [type, key] of bad) expectProblem(await f.get(url(type, key)), 400)
  })

  test('B46 P12 a key no item has at or before the response block is 404', async () => {
    const r = expectProblem(await f.get(url('GROUP', '4242')), 404)
    expect(r.detail.length).toBeLessThanOrEqual(240)
    expectProblem(await f.get(url('EPOCH', '0')), 404)
    expectProblem(await f.get(url('NETWORK_GOVERNANCE', 'network')), 404)
  })

  test('B46 a key whose first item is above the response block is 404 there and 200 from it', async () => {
    await insertItems(f.fx.t.db, [{ id: 1000, height: 200, entity_type: 'GROUP', entity_key: '9' }])
    expectProblem(await f.get(url('GROUP', '9'), { 'At-Block-Height': '199' }), 404)
    const r = await f.get(url('GROUP', '9'), { 'At-Block-Height': '200' })
    expect(r.status).toBe(200)
    expect(ids(r)).toEqual(['1000'])
  })

  test('B10 a page that is empty because of min_id is 200, not 404', async () => {
    const r = await params('vs', '?min_id=9999')
    expect(r.status).toBe(200)
    expect(r.json.activity).toEqual([])
  })

  test('A1 not running is 503, before the 400 for the parameters', async () => {
    await f.setState({ is_running: false })
    expectProblem(await f.get(url('GROUP', '1')), 503)
    expectProblem(await f.get(url('NOPE', '1')), 503)
  })
})

describe('Get Entity History keys', () => {
  test('A16 the account in a key is compared on its decoded bytes and echoed in lower case', async () => {
    const lower = await f.get(url('DELEGATE_AUTHORIZATION', KEY))
    const upper = await f.get(url('DELEGATE_AUTHORIZATION', `4/${DELEGATE.toUpperCase()}`))
    expect(lower.status).toBe(200)
    expect(upper.status).toBe(200)
    expect(upper.json.entity_key).toBe(KEY)
    expect(upper.json.entity_key).toBe(upper.json.entity_key.toLowerCase())
    expect(ids(upper)).toEqual(ids(lower))
    expectRegistryShape('HistoryEnvelope', upper.json, SHAPE)
  })

  test('A16 the key may arrive with the slash percent-encoded or not', async () => {
    const encoded = await f.get(`/v5/indexer/history?entity_type=DELEGATE_AUTHORIZATION&entity_key=4%2F${DELEGATE}`)
    const plain = await f.get(`/v5/indexer/history?entity_type=DELEGATE_AUTHORIZATION&entity_key=4/${DELEGATE}`)
    expect(encoded.status).toBe(200)
    expect(ids(plain)).toEqual(ids(encoded))
  })

  test('P12 a key the chain reuses gives one timeline across both rows, newest first', async () => {
    const r = await f.get(url('DELEGATE_AUTHORIZATION', KEY))
    expect(ids(r)).toEqual([...written[KEY]].reverse().map((w) => w.id))
    expect(r.json.activity.map((i: { height: string }) => i.height)).toEqual(['200', '150', '120', '100'])
  })

  test('B45 the deletion item carries the DeletedMarker fields of the row it ended', async () => {
    const r = await f.get(url('DELEGATE_AUTHORIZATION', KEY, '&sort=id'))
    const [created, updated, deleted, recreated] = r.json.activity
    expect(deleted.changes).toEqual({
      deleted: true,
      deleted_at: '1970-01-01T00:02:30Z',
      deleted_height: '150',
      end_reason: 'REPLACED',
      deleted_tx_hash: 'D3A1',
    })
    expect(deleted.previous).toEqual({
      deleted: false,
      deleted_at: null,
      deleted_height: null,
      end_reason: null,
      deleted_tx_hash: null,
    })
    expect(created.previous).toEqual({})
    expect(updated.previous).toEqual({ limit: '5' })
    expect(recreated.previous).toEqual({})
    expect(recreated.changes).toEqual({ vs_id: '4', limit: '7' })
    for (const item of r.json.activity) expectRegistryShape('ActivityItem', item, SHAPE)
  })

  test('P12 the history of a deleted entity stays served, and ends with the deletion at that block', async () => {
    const r = await f.get(url('DELEGATE_AUTHORIZATION', KEY), { 'At-Block-Height': '150' })
    expect(r.json.activity[0].changes.deleted).toBe(true)
    expect(r.json.activity.map((i: { height: string }) => i.height)).toEqual(['150', '120', '100'])
  })

  test('P12 another key with the same type has its own timeline', async () => {
    const other = await f.get(url('DELEGATE_AUTHORIZATION', `4/${OTHER}`))
    expect(ids(other)).toEqual([...written[`4/${OTHER}`]].reverse().map((w) => w.id))
    expect(other.json.entity_key).toBe(`4/${OTHER}`)
  })

  test('the routing columns of the stored items are not in the answer', async () => {
    const stored = await f.fx.t.db('activity_items').where('entity_type', 'DELEGATE_AUTHORIZATION').first()
    expect(stored.accounts).toContain(DELEGATE)
    const r = await f.get(url('DELEGATE_AUTHORIZATION', KEY))
    for (const item of r.json.activity) {
      for (const name of [
        'accounts',
        'vs_ids',
        'vids',
        'vid_refs',
        'corporation_ids',
        'corp_all',
        'exchange_id',
        'network',
      ]) {
        expect(item).not.toHaveProperty(name)
      }
    }
  })

  test('A16 a digest key is percent-encoded in the query and base64 in the echo', async () => {
    const digest = Buffer.from(Array.from({ length: 48 }, (_, i) => (i % 2 === 0 ? 0xfb : 0xff))).toString('base64')
    expect(digest).toMatch(/\+/)
    expect(digest).toMatch(/\//)
    await insertItems(f.fx.t.db, [
      { id: 1000, height: 100, entity_type: 'DIGEST', entity_key: digest, origin: 'TX' },
      { id: 1001, height: 110, entity_type: 'DIGEST', entity_key: digest, origin: 'TX' },
    ])
    const r = await f.get(`/v5/indexer/history?entity_type=DIGEST&entity_key=${encodeURIComponent(digest)}`)
    expect(r.status).toBe(200)
    expect(r.json.entity_key).toBe(digest)
    expect(ids(r)).toEqual(['1001', '1000'])
    expectProblem(await f.get(`/v5/indexer/history?entity_type=DIGEST&entity_key=${digest}`), 400)
  })

  test('A16 a digest of 64 bytes is accepted too', async () => {
    const digest = Buffer.alloc(64, 0xab).toString('base64')
    await insertItems(f.fx.t.db, [{ id: 1000, height: 100, entity_type: 'DIGEST', entity_key: digest }])
    expect(
      (await f.get(`/v5/indexer/history?entity_type=DIGEST&entity_key=${encodeURIComponent(digest)}`)).status
    ).toBe(200)
  })

  test('A16 a validator is found by its account or its operator address', async () => {
    const valoper = toBech32('veranavaloper', new Uint8Array(20).fill(5))
    await insertItems(f.fx.t.db, [{ id: 1000, height: 100, entity_type: 'VALIDATOR', entity_key: DELEGATE }])
    for (const key of [DELEGATE, valoper, DELEGATE.toUpperCase()]) {
      const r = await f.get(url('VALIDATOR', key))
      expect(r.status).toBe(200)
      expect(r.json.entity_key).toBe(DELEGATE)
    }
  })

  test('A16b an epoch key starts at 0; ids are free of leading zeros', async () => {
    await insertItems(f.fx.t.db, [
      { id: 1000, height: 100, entity_type: 'EPOCH', entity_key: '0' },
      { id: 1001, height: 100, entity_type: 'SPONSORSHIP', entity_key: '3/4' },
    ])
    expect((await f.get(url('EPOCH', '0'))).json.entity_key).toBe('0')
    expect((await f.get(url('SPONSORSHIP', '3/4'))).status).toBe(200)
    expectProblem(await f.get(url('SPONSORSHIP', '03/4')), 400)
  })

  test('A17 an item with a MsgType message renders its msg_type, one without renders null', async () => {
    await insertItems(f.fx.t.db, [
      {
        id: 1000,
        height: 100,
        entity_type: 'FEE_GRANT',
        entity_key: KEY,
        msg: 'MsgSlashParticipationTrustDeposit',
        msg_type_url: '/verana.td.v1.MsgSlashParticipationTrustDeposit',
        msg_type: 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
      },
      {
        id: 1001,
        height: 110,
        entity_type: 'FEE_GRANT',
        entity_key: KEY,
        msg: 'MsgCreateCorporation',
        msg_type_url: '/verana.co.v1.MsgCreateCorporation',
      },
    ])
    const r = await f.get(url('FEE_GRANT', KEY, '&sort=id'))
    expect(r.json.activity.map((i: { msg_type: string | null }) => i.msg_type)).toEqual([
      'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
      null,
    ])
  })
})
