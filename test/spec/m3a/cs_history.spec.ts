// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CS-QRY-5 Get Credential Schema History (L2462-2492)
import '../m1b/_env'
import { expectOk, expectProblem } from '../m1b/_http'
import { close, expectFeed, type Fx, getAt, LAST, NO_RESTART, openFull, openGenesis, wantOf, whole } from './_fixture'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('cs_hist')
  gx = await openGenesis('cs_hist_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const hist = (id: string | number, q = '', h?: number, f: Fx = fx) =>
  getAt(f, `/v5/credential-schema/history/${id}${q ? `?${q}` : ''}`, h)
const keys = (id: string): [string, string][] => [['CREDENTIAL_SCHEMA', id]]
const IDS = Array.from({ length: 88 }, (_, i) => String(i + 1))

describe('CS-QRY-5 envelope (L2462-2480)', () => {
  it('answers the History Model envelope keyed on the schema, newest first', async () => {
    const body = expectOk(await hist(17))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('CREDENTIAL_SCHEMA')
    expect(body.entity_key).toBe('17')
    expect(body.block_height).toBe(String(LAST))
    const ids = body.activity.map((i: any) => BigInt(i.id))
    expect(ids.length).toBe(2)
    expect(ids[0] > ids[1]).toBe(true)
  })

  it('every item is of the schema', async () => {
    for (const i of expectOk(await hist(17)).activity)
      expect([i.entity_type, i.entity_key]).toEqual(['CREDENTIAL_SCHEMA', '17'])
  })
})

describe('CS-QRY-5 the items of every schema', () => {
  it.each(IDS)('schema %s: the items, their routes and contents are the recording ones', async (id) => {
    const body = await whole(fx, `/v5/credential-schema/history/${id}`)
    expectFeed(body.activity, wantOf(fx.w, keys(id)), 919, `schema ${id}`)
  })

  it('the create item has previous {}, the full state as changes and msg MsgCreateCredentialSchema (height 142)', async () => {
    const c = (await whole(fx, '/v5/credential-schema/history/1')).activity[0]
    expect(c.event).toEqual({ module: 'cs', type: 'create_credential_schema' })
    expect(c.origin).toBe('TX')
    expect(c.height).toBe('142')
    expect(c.previous).toEqual({})
    expect(c.msg).toBe('MsgCreateCredentialSchema')
    expect(c.msg_type).toBe('MSG_TYPE_CREATE_CREDENTIAL_SCHEMA')
    expect(c.msg_type_url).toBe('/verana.cs.v1.MsgCreateCredentialSchema')
    expect(c.changes).toMatchObject({ id: '1', ecosystem_id: '2', archived: false })
    expect(c.changes.json_schema).toBe(fx.w.schemaAt('1', 142)?.json_schema)
    expect(c.attributes).toMatchObject({ schema_id: '1' })
    expect(Object.keys(c.attributes)).toEqual(expect.arrayContaining(['schema_id', 'now', 'json_schema']))
  })

  it('TX-path message defaults: an unset OptionalUInt32 renders as {"value":0}', async () => {
    const c = (await whole(fx, '/v5/credential-schema/history/9')).activity.at(-1)
    expect(c.origin).toBe('TX')
    expect(c.message.holder_accreditation_validity_period).toEqual({ value: 0 })
  })

  it('the archive item changes archived and archived_at, previous the old ones (262, 824)', async () => {
    for (const [id, h] of [
      ['17', '262'],
      ['25', '824'],
    ]) {
      const a = (await whole(fx, `/v5/credential-schema/history/${id}`)).activity.at(-1)
      expect(a.event).toEqual({ module: 'cs', type: 'archive_credential_schema' })
      expect(a.height).toBe(h)
      expect(a.msg).toBe('MsgArchiveCredentialSchema')
      expect(a.changes.archived).toBe(true)
      expect(a.changes.archived_at).toBe(fx.w.timeOf(Number(h)))
      expect(a.previous.archived).toBe(false)
      expect(a.previous.archived_at).toBeNull()
    }
  })

  it('a group-proposal creation has origin PROPOSAL, the proposal id and the message from the msg attribute (227, schema 4)', async () => {
    const c = (await whole(fx, '/v5/credential-schema/history/4')).activity[0]
    expect(c.origin).toBe('PROPOSAL')
    expect(c.proposal_id).not.toBeNull()
    expect(c.msg).toBe('MsgCreateCredentialSchema')
    expect(c.signer).toBe(c.message.signer)
  })

  it('13 schemas created in one transaction (818, schemas 24-36) share the tx hash and height, with distinct ids and keys', async () => {
    const created = fx.w.items.filter((i) => i.entity_type === 'CREDENTIAL_SCHEMA' && i.height === 818)
    expect(created.length).toBe(13)
    const feeds = await Promise.all(
      created.map(async (i) => (await whole(fx, `/v5/credential-schema/history/${i.entity_key}`)).activity[0])
    )
    expect(new Set(feeds.map((f) => f.tx_hash)).size).toBe(1)
    expect(new Set(feeds.map((f) => f.id)).size).toBe(13)
    expect(new Set(feeds.map((f) => f.entity_key)).size).toBe(13)
  })
})

describe('CS-QRY-5 the genesis items (Q49)', () => {
  it.each([
    '1',
    '17',
    '40',
  ])('the second segment alone: schema %s has one GENESIS item with the transformed state', async (id) => {
    const body = await whole(gx, `/v5/credential-schema/history/${id}`)
    expectFeed(body.activity, wantOf(gx.w, keys(id)), NO_RESTART, `genesis schema ${id}`)
    expect(body.activity.length).toBe(1)
    expect(body.activity[0]).toMatchObject({
      origin: 'GENESIS',
      height: '919',
      event: null,
      attributes: {},
      previous: {},
      tx_hash: null,
      msg: null,
    })
    expect(body.activity[0].time).toBe(gx.w.chains[0].genesisTime)
    expect(body.activity[0].changes.json_schema).toBe(gx.w.schemaAt(id, 919)?.json_schema)
  })

  it('a restart gives no GENESIS item for a schema the export holds unchanged (schema 1 across 918/919)', async () => {
    expect(
      (await whole(fx, '/v5/credential-schema/history/1')).activity.filter((i: any) => i.origin === 'GENESIS')
    ).toEqual([])
  })
})

describe('CS-QRY-5 pagination, sort and At-Block-Height (Q2, Q40)', () => {
  it('sort=id oldest first, -id newest first, other values 400', async () => {
    const a = expectOk(await hist(17, 'sort=id')).activity.map((i: any) => i.id)
    const d = expectOk(await hist(17, 'sort=-id')).activity.map((i: any) => i.id)
    expect(a).toEqual([...d].reverse())
    expect(expectOk(await hist(17, 'sort=%2Bid')).activity.map((i: any) => i.id)).toEqual(a)
    expectProblem(await hist(17, 'sort=tu'), 400)
  })

  it('limit, min_id and max_id read the whole history once', async () => {
    const all = expectOk(await hist(17, 'sort=id&limit=1024')).activity.map((i: any) => i.id)
    expect(all.length).toBe(2)
    const first = expectOk(await hist(17, 'sort=id&limit=1')).activity.map((i: any) => i.id)
    expect(first).toEqual([all[0]])
    expect(expectOk(await hist(17, `sort=id&min_id=${all[1]}`)).activity.map((i: any) => i.id)).toEqual([all[1]])
    expect(expectOk(await hist(17, `sort=id&max_id=${all[1]}`)).activity.map((i: any) => i.id)).toEqual([all[0]])
    expect(expectOk(await hist(17, `min_id=${all[1]}&max_id=${all[0]}`)).activity).toEqual([])
  })

  it.each(['limit=0', 'limit=1025', 'limit=x', 'nope=1'])('400 for %s', async (q) => {
    expectOk(await hist(17))
    expectProblem(await hist(17, q), 400)
  })

  it('entity_types does not apply: 400', async () => {
    expectOk(await hist(17))
    expectProblem(await hist(17, 'entity_types=CREDENTIAL_SCHEMA'), 400)
  })

  it('At-Block-Height keeps the items at or before it and echoes it (schema 17 around 262)', async () => {
    const before = expectOk(await hist(17, '', 261))
    expect(before.block_height).toBe('261')
    expect(before.activity.length).toBe(1)
    expect(expectOk(await hist(17, '', 262)).activity.length).toBe(2)
    expectFeed(before.activity, wantOf(fx.w, keys('17'), 261), 919)
  })

  it('404 before the creation block (schema 1 at 141, schema 88 at 821)', async () => {
    expectOk(await hist(1, '', 142))
    expectProblem(await hist(1, '', 141), 404)
    expectOk(await hist(88, '', 822))
    expectProblem(await hist(88, '', 821), 404)
  })
})

describe('CS-QRY-5 errors (L2490)', () => {
  it('404 for an unknown id', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(9999), 404)
    expectProblem(await hist(89), 404)
  })

  it.each(['0', 'abc', '-1'])('400 for the id %s', async (id) => {
    expectOk(await hist(1))
    expectProblem(await hist(id), 400)
  })

  it('400 above the last block', async () => {
    expectOk(await hist(1))
    expectProblem(await hist(1, '', LAST + 1), 400)
  })
})
