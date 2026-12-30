// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Behaviours the recordings do not exercise, from a second segment whose genesis is edited: schemas to canonicalize, the
// five essential schemas, rates that expire, authorizations, an archived ecosystem. The expected values are those of
// the spec rules, as literals and as the model of the edited recording.
import { Buffer } from 'node:buffer'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import '../m1b/_env'
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  csEqual,
  dbName,
  ecoKeys,
  ecosystemWant,
  enc,
  expectFeed,
  FakeNode,
  loadDerived,
  NO_RESTART,
  rawBytes,
  schemaWant,
  shape,
  wantOf,
  withoutGf,
} from './_fixture'
import { type Api, startApi, syncRecording } from './_harness'
import { digestSri, ECS_DIGESTS, type EcsKind, ecsText, jcsOfText, jsonSchemaId } from './_jcs'
import { authJson, rateJson, World } from './_model'
import { loadChain, SEG2 } from './_recording'

jest.setTimeout(480_000)

const FEEDER_A = 'verana16mzeyu9l6kua2cdg9x0jk5g6e7h0kk8q6uadu4'
const FEEDER_B = makeAccount(3)
const FEEDER_C = makeAccount(4)
const VPR = 'vna-idx5-1'
const GENESIS_LAST = 919
const LAST = 961
// rate 1 expires inside the segment: blocks 919-940 are before, 941 (19:47:09.24) is the first at or after
const RATE1_EXPIRES = '2026-12-15T19:47:09Z'
const RATE2_EXPIRES = '2026-12-15T19:40:00Z'

const ODD = String.raw`{ "z": [1.0, 1e2, -0, 1.5e-7, 10000000000000000000000, 0.000001, 1E+21],
  "é": "café 😀 \u0000 tab\t",
  "a": {"y": true, "x": null},
  "$schema": "https://json-schema.org/draft/2020-12/schema", "title": "Odd", "description": "d" }`
const ODD_CANONICAL =
  `{"$id":"${jsonSchemaId(VPR, '3')}","$schema":"https://json-schema.org/draft/2020-12/schema","a":{"x":null,"y":true},"description":"d","title":"Odd",` +
  '"z":[1,100,0,1.5e-7,1e+22,0.000001,1e+21],"é":"café 😀 \\u0000 tab\\t"}'
const ECS_AT: Record<string, EcsKind> = {
  '4': 'SERVICE',
  '5': 'ORGANIZATION',
  '6': 'PERSONA',
  '7': 'USER_AGENT',
  '8': 'BADGE',
}

let dir: string
let file: string
let api: Api
let node: FakeNode
let w: World
let db: string
let pretty = ''
let noId = ''

function edit(): string {
  const lines = gunzipSync(readFileSync(SEG2)).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  const app = header.genesis.app_state
  const schema = (id: string) => app.cs.credential_schemas.find((s: any) => s.id === id)
  const doc1 = JSON.parse(schema('1').json_schema)
  doc1.$id = 'vpr:verana:elsewhere:cs:77'
  pretty = JSON.stringify(Object.fromEntries(Object.entries(doc1).reverse()), null, 2)
  schema('1').json_schema = pretty
  schema('3').json_schema = ODD
  for (const [id, kind] of Object.entries(ECS_AT)) schema(id).json_schema = ecsText(kind)
  schema('9').verifier_credential_schema_ids = ['1', '2']
  const { $id: _id, ...doc10 } = JSON.parse(schema('10').json_schema)
  noId = JSON.stringify(doc10)
  schema('10').json_schema = noId
  const rates = app.xr.exchange_rates
  rates[0].expires = RATE1_EXPIRES
  rates[1].expires = RATE2_EXPIRES
  rates[1].state = true
  app.xr.exchange_rate_authorizations.push(
    { xr_id: '1', feeder: FEEDER_B, expiration: '2026-12-15T19:40:00Z', max_deviation_bps: 0 },
    { xr_id: '2', feeder: FEEDER_C, expiration: '2100-01-01T00:00:00.9Z', max_deviation_bps: 500 }
  )
  app.ec.ecosystems.find((e: any) => e.id === '3').archived = true
  return [JSON.stringify(header), ...lines.slice(1)].join('\n')
}

beforeAll(async () => {
  dir = mkdtempSync(path.join(tmpdir(), 'idx5-m3a-syn-'))
  file = path.join(dir, 'seg2.jsonl.gz')
  writeFileSync(file, gzipSync(edit()))
  w = new World([loadChain(file)])
  db = dbName('synthetic')
  await syncRecording(db, file)
  node = await new FakeNode().start()
  api = await startApi(db, { proxy: node })
  await loadDerived(api, w)
}, 600_000)
afterAll(async () => {
  await api?.close()
  await node?.stop()
  if (dir) rmSync(dir, { recursive: true, force: true })
})

const g = (p: string, h?: number) => get(api, p, h === undefined ? {} : at(h))
const schema = async (id: string, h?: number) => expectOk(await g(`/v5/credential-schema/get/${id}`, h)).schema
const rate = async (id: string, h?: number) => expectOk(await g(`/v5/exchange-rate/get?id=${id}`, h))
const js = (id: string) => rawBytes(api, `/v5/credential-schema/js/${id}`)

describe('canonical json_schema from genesis (S10, S14, A8-A10, A28)', () => {
  it('whitespace, key order and a foreign $id: stored as JCS with the $id of this chain, served byte for byte', async () => {
    const doc = JSON.parse(pretty)
    doc.$id = jsonSchemaId(VPR, '1')
    const s = await schema('1')
    expect(s.json_schema).toBe(jcsOfText(JSON.stringify(doc)))
    expect(s.json_schema.includes('\n') || s.json_schema.includes(': ')).toBe(false)
    expect(s.json_schema_id).toBe(jsonSchemaId(VPR, '1'))
    const res = await js('1')
    expect(res.headers.get('content-type')).toBe('application/schema+json')
    expect(res.bytes.toString('utf8')).toBe(s.json_schema)
  })

  it('number forms, escapes, non-ASCII and a missing $id give the one canonical text', async () => {
    const res = await js('3')
    expect(res.status).toBe(200)
    expect(res.bytes.toString('utf8')).toBe(ODD_CANONICAL)
    expect(res.bytes.equals(Buffer.from(ODD_CANONICAL, 'utf8'))).toBe(true)
    const s = await schema('3')
    expect(s.json_schema).toBe(ODD_CANONICAL)
    expect([s.title, s.description, s.json_schema_id]).toEqual(['Odd', 'd', jsonSchemaId(VPR, '3')])
  })

  it('the digest is that of the canonical document without $id, so it ignores the $id the schema carried', async () => {
    const odd = await schema('3')
    expect(odd.json_schema_digest_sri).toBe(digestSri(ODD))
    expect(odd.json_schema_digest_sri).toBe(digestSri(ODD_CANONICAL))
    expect((await schema('1')).json_schema_digest_sri).toBe(digestSri(pretty))
    expect((await schema('10')).json_schema_digest_sri).toBe(digestSri(noId))
  })

  it('a schema without $id gets one (schema 10)', async () => {
    const s = await schema('10')
    expect(JSON.parse(s.json_schema).$id).toBe(jsonSchemaId(VPR, '10'))
    expect(s.json_schema_id).toBe(jsonSchemaId(VPR, '10'))
  })

  it('every schema equals the model of the edited recording, at the genesis and at the last block', async () => {
    for (const h of [GENESIS_LAST, LAST]) {
      for (const id of w.schemaIds()) csEqual((await schema(id, h)) as any, schemaWant(w, id, h))
    }
  })
})

describe('ecs_kind (S15, A29)', () => {
  it.each(
    Object.entries(ECS_AT)
  )('schema %s holds the %s essential schema: its digest is the reference one and its kind is named', async (id, kind) => {
    const s = await schema(id)
    expect(s.json_schema_digest_sri).toBe(ECS_DIGESTS[kind])
    expect(s.ecs_kind).toBe(kind)
    expect(JSON.parse(s.json_schema).$id).toBe(jsonSchemaId(VPR, id))
    shape('CredentialSchema', s)
  })

  it('the five digests of the VT reference schemas', () => {
    expect(ECS_DIGESTS).toEqual({
      SERVICE: 'sha384-XkqZT8arIWoMps2FXZXc1kRdpkRQu0qJk7XQIFyuqK5q0IM0LYPPZ5pow3o0Ml+4',
      ORGANIZATION: 'sha384-2JBA971kAIN6wiTFx/fENgsXjiQPyPiB7ASW4vE4+DAAkzmOSUGH8duLFMmYR76+',
      PERSONA: 'sha384-fY8Gyw31Hoj2buHf1/Lcoyb3yiUpbcqq4Za9utCrrbkkqQh1TuOjUJdAKhpvLibN',
      USER_AGENT: 'sha384-rIWkh3zBD1Ak7CNGpAwZ/ONSmf+ywOYSF3H60ULc9/a1ZYKv6EqiQMJ2dm8dOfjm',
      BADGE: 'sha384-r0nMakkDsSQ/BWKTVxiNFdw9ewPZ5gWjGqruVqfGE+u1pzOVSmARuDpBRjQI37ao',
    })
  })

  it('every other schema has no kind', async () => {
    for (const id of w.schemaIds().filter((i) => !(i in ECS_AT))) expect((await schema(id)).ecs_kind).toBeNull()
  })

  it.each(Object.values(ECS_AT))('the list filter ecs_kind=%s keeps the one schema of that kind', async (kind) => {
    const want = Object.entries(ECS_AT).find(([, k]) => k === kind)?.[0]
    const body = expectOk(await g(`/v5/credential-schema/list?ecs_kind=${kind}`))
    expect(body.schemas.map((s: any) => s.id)).toEqual([want])
  })

  it('the digest filter finds the essential schema by its digest, percent-encoded', async () => {
    const body = expectOk(await g(`/v5/credential-schema/list?json_schema_digest_sri=${enc(ECS_DIGESTS.BADGE)}`))
    expect(body.schemas.map((s: any) => s.id)).toEqual(['8'])
  })
})

describe('verifier_credential_schema_ids (S1, Q18)', () => {
  it('the list of schema 9 is served and the filter keeps the schemas that hold the id', async () => {
    expect((await schema('9')).verifier_credential_schema_ids).toEqual(['1', '2'])
    for (const [v, want] of [
      ['1', ['9']],
      ['2', ['9']],
      ['3', []],
    ] as const) {
      const body = expectOk(await g(`/v5/credential-schema/list?verifier_credential_schema_id=${v}`))
      expect(body.schemas.map((s: any) => s.id)).toEqual(want)
    }
  })
})

describe('an ecosystem archived in the genesis (E28, S8)', () => {
  it('has archived true and no archived_at', async () => {
    const e = expectOk(await g('/v5/ecosystem/get/3')).ecosystem
    expect(e.archived).toBe(true)
    expect(e.archived_at).toBeNull()
    expect(withoutGf(e)).toEqual(ecosystemWant(w, '3', LAST))
  })

  it('the list filter archived=true keeps it, archived=false does not', async () => {
    expect(expectOk(await g('/v5/ecosystem/list?archived=true')).ecosystems.map((x: any) => x.id)).toEqual(['3'])
    expect(
      expectOk(await g('/v5/ecosystem/list?archived=false&limit=1024')).ecosystems.map((x: any) => x.id)
    ).not.toContain('3')
  })

  it('its GENESIS item holds archived true and archived_at null', async () => {
    const act = expectOk(await g('/v5/ecosystem/history/3?limit=1024&sort=id')).activity
    expectFeed(act, wantOf(w, ecoKeys(w, '3')), NO_RESTART, 'archived ecosystem')
    const i = act.find((x: any) => x.entity_type === 'ECOSYSTEM')
    expect(i.changes).toMatchObject({ archived: true, archived_at: null })
  })
})

describe('exchange rate expiry (X9, X17, X19, A18)', () => {
  it('rate 1 is usable before its expires (940) and expired and unusable from the block that reaches it (941)', async () => {
    for (const [h, expired] of [
      [GENESIS_LAST, false],
      [940, false],
      [941, true],
      [942, true],
      [LAST, true],
    ] as const) {
      const r = (await rate('1', h)).exchange_rate
      expect(r).toMatchObject({ expires: RATE1_EXPIRES, state: true, expired, usable: !expired })
      expect(r).toEqual(rateJson(w, '1', h))
    }
  })

  it('rate 2 was already expired at the genesis: expired true, usable false whatever its state', async () => {
    const r = (await rate('2', GENESIS_LAST)).exchange_rate
    expect(r).toMatchObject({ expires: RATE2_EXPIRES, state: true, expired: true, usable: false })
  })

  it('one END_BLOCK item for rate 1 at 941, after the events of the block: expired true, usable false; none for rate 2', async () => {
    const act = expectOk(await g('/v5/exchange-rate/history/1?limit=1024&sort=id')).activity
    expectFeed(act, wantOf(w, [['EXCHANGE_RATE', '1']]), NO_RESTART, 'rate 1')
    const e = act.filter((i: any) => i.origin === 'END_BLOCK')
    expect(e.length).toBe(1)
    expect(e[0]).toMatchObject({
      height: '941',
      event: null,
      attributes: {},
      msg: null,
      tx_hash: null,
      msg_index: null,
      proposal_id: null,
      signer: null,
      corporation_id: null,
      entity_type: 'EXCHANGE_RATE',
      entity_key: '1',
      changes: { expired: true, usable: false },
      previous: { expired: false, usable: true },
    })
    const two = expectOk(await g('/v5/exchange-rate/history/2?limit=1024&sort=id')).activity
    expect(two.map((i: any) => i.origin)).toEqual(['GENESIS'])
  })

  it('the expiry item is in the block 941 feed, network scope, and nowhere else', async () => {
    const feed = expectOk(await g('/v5/indexer/changes?limit=1024', 941)).activity.filter(
      (i: any) => i.entity_type === 'EXCHANGE_RATE'
    )
    expect(feed.map((i: any) => [i.origin, i.entity_key])).toEqual([['END_BLOCK', '1']])
    const ev = expectOk(
      await g('/v5/indexer/events?network=true&limit=1024&after_block_height=940', 942)
    ).events.filter((i: any) => i.entity_type === 'EXCHANGE_RATE')
    expect(ev.map((i: any) => [i.height, i.network, i.vs_ids])).toEqual([['941', true, []]])
    expect(
      expectOk(await g('/v5/indexer/changes?limit=1024', 940)).activity.filter(
        (i: any) => i.entity_type === 'EXCHANGE_RATE'
      )
    ).toEqual([])
  })

  it('usable and expires filters of the list follow the block time', async () => {
    const ids = async (q: string, h: number) =>
      expectOk(await g(`/v5/exchange-rate/list?${q}`, h)).exchange_rates.map((r: any) => r.id)
    expect(await ids('usable=true', 940)).toEqual(['1'])
    expect(await ids('usable=true', 941)).toEqual([])
    expect(await ids('usable=false', 940)).toEqual(['2'])
    expect((await ids('usable=false', 941)).sort()).toEqual(['1', '2'])
    expect(await ids(`expires=${enc('2026-12-15T19:47:08Z')}`, 940)).toEqual(['1'])
    expect(await ids(`expires=${enc(RATE1_EXPIRES)}`, 940)).toEqual([])
    expect(await ids('state=true', 940)).toEqual(['2', '1'])
  })

  it('the price follows: 200 before the expiry, 410 from it, and always 410 for the expired rate 2', async () => {
    const p = (base: string, quote: string, bt: string, qt: string, h: number) =>
      g(
        `/v5/exchange-rate/price?base_asset_type=${bt}&base_asset=${base}&quote_asset_type=${qt}&quote_asset=${quote}&amount=500`,
        h
      )
    expect(expectOk(await p('USD', 'uvna', 'FIAT', 'COIN', 940)).price).toBe('500000000')
    expectProblem(await p('USD', 'uvna', 'FIAT', 'COIN', 941), 410)
    expectProblem(await p('SYP', 'KHR', 'FIAT', 'FIAT', GENESIS_LAST), 410)
  })

  it('the get filters: expires strictly later, state', async () => {
    expectOk(await g('/v5/exchange-rate/get?id=1&expires=2026-12-15T19:47:08Z', 940))
    expectProblem(await g(`/v5/exchange-rate/get?id=1&expires=${RATE1_EXPIRES}`, 940), 404)
    expectProblem(await g('/v5/exchange-rate/get?id=2&state=false', 940), 404)
  })
})

describe('exchange rate authorizations from the genesis (X11, X21)', () => {
  const list = async (q = '', h?: number) =>
    expectOk(await g(`/v5/exchange-rate/authorizations?limit=1024${q ? `&${q}` : ''}`, h)).authorizations as any[]
  const model = (h: number): any[] => w.authRowsAt(h).map((a) => authJson(w, a, h))
  const strip = (a: any) => ({ ...a, id: undefined })

  it('three rows with the fields as seeded: min_interval "0s" when absent, as the node stores it, expiration in whole seconds', async () => {
    const rows = await list('sort=id')
    expect(rows.length).toBe(3)
    expect(rows.map((r) => [r.xr_id, r.feeder])).toEqual([
      ['1', FEEDER_A],
      ['1', FEEDER_B],
      ['2', FEEDER_C],
    ])
    expect(rows.map((r) => r.min_interval)).toEqual(['1s', '0s', '0s'])
    expect(rows[2].expiration).toBe('2100-01-01T00:00:00Z')
    expect(rows.map((r) => r.max_deviation_bps)).toEqual([1000, 0, 500])
    expect(
      rows.every((r) => r.granted_height === String(GENESIS_LAST) && r.granted_at === w.chains[0].genesisTime)
    ).toBe(true)
    expect(rows.map(strip)).toEqual(model(LAST).map(strip))
    for (const r of rows) shape('ExchangeRateAuthorization', r)
  })

  it('expired is true for the authorization of an expiration at or before the block time', async () => {
    const rows = await list('sort=id')
    expect(rows.map((r) => r.expired)).toEqual([false, true, false])
  })

  it('only_active keeps the live authorizations that are not expired', async () => {
    expect((await list('only_active=true&sort=id')).map((r) => r.feeder)).toEqual([FEEDER_A, FEEDER_C])
    expect((await list('only_active=false')).length).toBe(3)
  })

  it('xr_id and feeder narrow the list; an unknown value is empty', async () => {
    expect((await list('xr_id=1')).length).toBe(2)
    expect((await list('xr_id=2')).map((r) => r.feeder)).toEqual([FEEDER_C])
    expect((await list(`feeder=${FEEDER_B}`)).map((r) => r.xr_id)).toEqual(['1'])
    expect(await list('xr_id=7')).toEqual([])
  })

  it('XR-QRY-1 lists the expired authorization of the rate too, in row order', async () => {
    const body = await rate('1')
    expect(body.authorizations.map((a: any) => [a.feeder, a.expired])).toEqual([
      [FEEDER_A, false],
      [FEEDER_B, true],
    ])
    expect((await rate('2')).authorizations.map((a: any) => a.feeder)).toEqual([FEEDER_C])
  })

  it('the history of rate 1 with include_authorizations has one GENESIS item per authorization of the rate', async () => {
    const act = expectOk(await g('/v5/exchange-rate/history/1?limit=1024&sort=id&include_authorizations=true')).activity
    expectFeed(
      act,
      wantOf(w, [
        ['EXCHANGE_RATE', '1'],
        ['EXCHANGE_RATE_AUTHORIZATION', `1/${FEEDER_A}`],
        ['EXCHANGE_RATE_AUTHORIZATION', `1/${FEEDER_B}`],
      ]),
      NO_RESTART,
      'rate 1'
    )
    expect(act.filter((i: any) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION').length).toBe(2)
  })

  it('QRY-7 serves the history of the expired authorization: its genesis item only, no expiry item (L4739)', async () => {
    const body = expectOk(
      await g(`/v5/indexer/history?entity_type=EXCHANGE_RATE_AUTHORIZATION&entity_key=${enc(`1/${FEEDER_B}`)}`)
    )
    expect(body.activity.map((i: any) => i.origin)).toEqual(['GENESIS'])
  })
})

describe('the model of the edited recording agrees with the literals (offline)', () => {
  it('canonical text, digests and kinds', () => {
    expect(w.schemaAt('3', GENESIS_LAST)?.json_schema).toBe(ODD_CANONICAL)
    for (const [id, kind] of Object.entries(ECS_AT)) {
      expect(w.schemaAt(id, GENESIS_LAST)?.json_schema_digest_sri).toBe(ECS_DIGESTS[kind])
      expect(w.schemaAt(id, GENESIS_LAST)?.ecs_kind).toBe(kind)
    }
    expect(w.schemaAt('10', GENESIS_LAST)?.json_schema_id).toBe(jsonSchemaId(VPR, '10'))
  })

  it('expiry item, flags and authorizations', () => {
    const e = w.items.filter((i) => i.origin === 'END_BLOCK' && i.entity_type === 'EXCHANGE_RATE')
    expect(e.map((i) => [i.height, i.entity_key])).toEqual([[941, '1']])
    expect(rateJson(w, '1', 940).expired).toBe(false)
    expect(rateJson(w, '1', 941).usable).toBe(false)
    expect(rateJson(w, '2', GENESIS_LAST)).toMatchObject({ expired: true, usable: false })
    expect(w.authRowsAt(LAST).map((a) => a.min_interval)).toEqual(['1s', '0s', '0s'])
    expect(w.ecoAt('3', LAST)?.archived_at).toBeNull()
  })
})
