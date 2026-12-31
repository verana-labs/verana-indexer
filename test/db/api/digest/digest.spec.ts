import { Buffer } from 'node:buffer'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import type { Fields } from '../../../../src/core/types'
import { DIGEST } from '../../../../src/modules/di/entities'
import { EXCHANGE_RECORD } from '../../../../src/modules/ex/entities'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

// DI-QRY-1, -2 and -3 on the m0 export, with digest and exchange rows written as the handlers do
const SHAPE = { milestone: 'M6', closed: true } as const
const NS = 1_000_000_000n

// biome-ignore lint/suspicious/noExplicitAny: tests read the bodies freely
type Any = any

let fx: ApiFixture
let last = 0
let vsA = 0
let vsB = 0
let corpA = ''
let vidA = ''
let schema = 0
let eco = ''
let anchoring = ''
let tm: (h: number) => bigint

const b64 = (n: number, size = 48): string => Buffer.alloc(size, n).toString('base64')
const NOTARY = b64(1)
const CRED = b64(2)
const NOTARY_64 = b64(3, 64)
const NEVER = b64(9)
const DUE = b64(4)

const at = (h: number) => ({ 'At-Block-Height': String(h) })
const ok = async (url: string, h?: number): Promise<Any> => {
  const r = await fx.get(url, h === undefined ? {} : at(h))
  expect({ url, status: r.status }).toEqual({ url, status: 200 })
  return r.json
}
const status = async (url: string, h?: number) => (await fx.get(url, h === undefined ? {} : at(h))).status
const iso = (ns: bigint): string => new Date(Number(ns / NS) * 1000).toISOString().replace('.000Z', 'Z')
const enc = encodeURIComponent

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const { db, store } = fx.t
  await db.raw('TRUNCATE digest_v, digest_keys, exchange_record_v RESTART IDENTITY')
  await db('activity_items').whereIn('entity_type', ['DIGEST', 'EXCHANGE_RECORD']).delete()
  last = Number((await db('indexer_state').first('processed_height')).processed_height)
  const times = new Map<number, bigint>(
    (await db('blocks').select('height', 'time_ns')).map((b: Any) => [Number(b.height), BigInt(b.time_ns)])
  )
  tm = (h) => ((times.get(h) as bigint) / NS) * NS
  const part = await db('participation_trust_deposit_v').where({ entry_id: '2' }).whereNull('valid_to').first()
  vsA = Number(part.vs_id)
  schema = Number(part.schema_id)
  const service = await db('verifiable_service_v')
    .where({ entry_id: String(vsA) })
    .whereNull('valid_to')
    .first()
  corpA = String(service.corporation_id)
  vidA = String(service.vid)
  const other = await db('verifiable_service_v')
    .whereNot({ entry_id: String(vsA) })
    .whereNull('valid_to')
    .first()
  vsB = Number(other.entry_id)
  const cs = await db('credential_schema_v')
    .where({ entry_id: String(schema) })
    .whereNull('valid_to')
    .first()
  eco = String(cs.ecosystem_id)
  anchoring = String(cs.credential_anchoring)

  const row = (over: Fields): Fields => ({
    digest: NOTARY,
    vs_id: vsA,
    schema_id: null,
    created: tm(500),
    revoked: null,
    expires: null,
    source: 'STORE_DIGEST',
    created_height: 500,
    anchoring_record_id: null,
    revoked_height: null,
    revoked_tx_hash: null,
    revoked_by_corporation_id: null,
    ...over,
  })
  await db.transaction(async (trx) => {
    // the notarization: stored at 500, ended at 550 (expired), anchored again at 600 and revoked at 660
    const one = await store.newEntry(trx, DIGEST, NOTARY)
    await store.write(trx, DIGEST, one, 500, row({ expires: tm(550) }))
    await store.write(trx, DIGEST, one, 550, {
      deleted: true,
      deleted_at: tm(550),
      deleted_height: 550,
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
    await store.write(trx, DIGEST, one, 555, { swept_height: 555 })
    const two = await store.newEntry(trx, DIGEST, NOTARY)
    await store.write(trx, DIGEST, two, 600, row({ created: tm(600), created_height: 600 }))
    await store.write(trx, DIGEST, two, 660, {
      revoked: tm(660),
      revoked_height: 660,
      revoked_tx_hash: 'AB'.repeat(32),
      revoked_by_corporation_id: Number(corpA),
      revoked_accreditation_id: 4,
    })
    // a credential digest of the schema, created by the issuance record 2
    const cred = await store.newEntry(trx, DIGEST, CRED)
    await store.write(
      trx,
      DIGEST,
      cred,
      700,
      row({
        digest: CRED,
        vs_id: vsB,
        schema_id: schema,
        created: tm(700),
        created_height: 700,
        source: 'CREDENTIAL_ISSUANCE',
        anchoring_record_id: 2,
        expires: tm(900),
      })
    )
    // a 64 byte notarization with no end, and one that ended and was never swept
    const big = await store.newEntry(trx, DIGEST, NOTARY_64)
    await store.write(trx, DIGEST, big, 720, row({ digest: NOTARY_64, created: tm(720), created_height: 720 }))
    const due = await store.newEntry(trx, DIGEST, DUE)
    await store.write(
      trx,
      DIGEST,
      due,
      730,
      row({ digest: DUE, created: tm(730), created_height: 730, expires: tm(740) })
    )
    await store.write(trx, DIGEST, due, 740, {
      deleted: true,
      deleted_at: tm(740),
      deleted_height: 740,
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
    const rec = (id: number, height: number, over: Fields): Promise<unknown> =>
      store.write(trx, EXCHANGE_RECORD, id, height, {
        kind: 'ISSUANCE',
        exchange_id: `00000000-0000-4000-8000-00000000000${id}`,
        tx_hash: 'CD'.repeat(32),
        height,
        time: tm(height),
        msg_index: 0,
        schema_id: schema,
        issuer_accreditation_id: 5,
        issuer_vs_id: null,
        verifier_accreditation_id: null,
        verifier_vs_id: null,
        vua_issuer_accreditation_id: null,
        credential_digest: CRED,
        credential_valid_until: tm(900),
        presentation_digest: null,
        signer: 'verana1signer',
        ecosystem_id: Number(eco),
        presentation_valid_until: null,
        payer_vs_id: vsB,
        corporation_id: Number(corpA),
        issuer_entry_id: vsB,
        verifier_entry_id: null,
        vua_issuer_entry_id: null,
        party_vs_ids: [vsB],
        party_corporation_ids: [Number(corpA)],
        stored_digest: false,
        duplicate: false,
        digest_entry_id: 3,
        settlement: null,
        ...over,
      })
    await rec(1, 690, { credential_digest: CRED, digest_entry_id: null, duplicate: false })
    await rec(2, 700, { stored_digest: true, digest_entry_id: 3 })
    await rec(3, 710, { duplicate: true, payer_vs_id: vsA, issuer_vs_id: vsA, issuer_accreditation_id: null })
    await rec(4, 720, { credential_digest: NOTARY, kind: 'ISSUANCE', schema_id: schema })
    await rec(5, 730, { kind: 'PRESENTATION', credential_digest: null, presentation_digest: CRED })
  })
}, 600000)

afterAll(async () => {
  await fx?.close()
})

describe('DI-QRY-1 get', () => {
  test('D1 the entry has the registry shape, the joins of the block and no id of the row in the path', async () => {
    const body = await ok(`/v5/digest/get?digest=${enc(CRED)}`, 700)
    expect(Object.keys(body)).toEqual(['block_height', 'digest'])
    expectRegistryShape('Digest', body.digest, SHAPE)
    expect(body.digest).toMatchObject({
      id: '3',
      digest: CRED,
      vs_id: String(vsB),
      schema_id: String(schema),
      ecosystem_id: eco,
      source: 'CREDENTIAL_ISSUANCE',
      created: iso(tm(700)),
      created_height: '700',
      anchoring_record_id: '2',
      expires: iso(tm(900)),
      revoked: null,
      revoked_height: null,
      deleted: false,
      deleted_at: null,
      swept_height: null,
    })
    expect(Number(body.digest.corporation_id)).toBeGreaterThan(0)
  })

  test('D19 the live row, else the latest ended one, and a row only from its creation block on', async () => {
    const at160 = await ok(`/v5/digest/get?digest=${enc(NOTARY)}`, 560)
    expect(at160.digest).toMatchObject({ id: '1', deleted: true, deleted_height: '550', swept_height: '555' })
    const at190 = await ok(`/v5/digest/get?digest=${enc(NOTARY)}`, 590)
    expect(at190.digest).toMatchObject({ id: '1', deleted: true })
    const at210 = await ok(`/v5/digest/get?digest=${enc(NOTARY)}`, 610)
    expect(at210.digest).toMatchObject({ id: '2', deleted: false, revoked: null })
    expect(await status(`/v5/digest/get?digest=${enc(NOTARY)}`, 490)).toBe(404)
  })

  test('D6 a revoked row carries its height, transaction, corporation and accreditation from the revoke block', async () => {
    const before = (await ok(`/v5/digest/get?digest=${enc(NOTARY)}`, 659)).digest
    expect(before).toMatchObject({ revoked: null, revoked_height: null, revoked_tx_hash: null })
    const after = (await ok(`/v5/digest/get?digest=${enc(NOTARY)}`, 660)).digest
    expect(after).toMatchObject({
      revoked: iso(tm(660)),
      revoked_height: '660',
      revoked_tx_hash: 'AB'.repeat(32),
      revoked_by_corporation_id: corpA,
      revoked_accreditation_id: '4',
      deleted: false,
    })
  })

  test('D26 a notarization renders schema_id and ecosystem_id null', async () => {
    const d = (await ok(`/v5/digest/get?digest=${enc(NOTARY_64)}`)).digest
    expect(d).toMatchObject({ schema_id: null, ecosystem_id: null, expires: null, vs_id: String(vsA), vid: vidA })
    expect(d.corporation_id).toBe(corpA)
  })

  test('L820 an ended row is a tombstone with 200 and the six marker fields', async () => {
    const d = (await ok(`/v5/digest/get?digest=${enc(DUE)}`)).digest
    expect(d).toMatchObject({
      deleted: true,
      deleted_at: iso(tm(740)),
      deleted_height: '740',
      swept_height: null,
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
  })

  test('Q1 a digest that was never stored is 404, a bad parameter 400', async () => {
    expect(await status(`/v5/digest/get?digest=${enc(NEVER)}`)).toBe(404)
    for (const q of [
      '',
      '?digest=',
      '?digest=abc',
      `?digest=${enc(b64(1, 40))}`,
      `?digest=${enc(NOTARY.slice(0, -1))}`,
    ])
      expect({ q, s: await status(`/v5/digest/get${q}`) }).toEqual({ q, s: 400 })
    expect(await status(`/v5/digest/get?digest=${enc(NOTARY)}&limit=1`)).toBe(400)
  })
})

describe('DI-QRY-2 list', () => {
  const ids = (body: Any): string[] => body.digests.map((d: Any) => d.id)

  test('D20 the default list holds the live rows newest first, include_deleted adds the ended ones', async () => {
    expect(ids(await ok('/v5/digest/list'))).toEqual(['4', '3', '2'])
    expect(ids(await ok('/v5/digest/list?include_deleted=true'))).toEqual(['5', '4', '3', '2', '1'])
    const body = await ok('/v5/digest/list?include_deleted=true&sort=id')
    expect(ids(body)).toEqual(['1', '2', '3', '4', '5'])
    for (const d of body.digests) expectRegistryShape('Digest', d, SHAPE)
  })

  test('Q2 every filter, combined with AND', async () => {
    const q = async (query: string) => ids(await ok(`/v5/digest/list?include_deleted=true&sort=id&${query}`))
    expect(await q(`vs_id=${vsA}`)).toEqual(['1', '2', '4', '5'])
    expect(await q(`vs_id=${vsB}`)).toEqual(['3'])
    expect(await q(`corporation_id=${corpA}`)).toEqual(expect.arrayContaining(['1', '2', '4', '5']))
    expect(await q(`schema_id=${schema}`)).toEqual(['3'])
    expect(await q('notarization=true')).toEqual(['1', '2', '4', '5'])
    expect(await q('notarization=false')).toEqual(['3'])
    expect(await q(`ecosystem_id=${eco}`)).toEqual(['3'])
    expect(await q('source=CREDENTIAL_ISSUANCE')).toEqual(['3'])
    expect(await q('source=GENESIS')).toEqual([])
    expect(await q('revoked=true')).toEqual(['2'])
    expect(await q('revoked=false')).toEqual(['1', '3', '4', '5'])
    expect(await q(`vs_id=${vsA}&revoked=false&notarization=true`)).toEqual(['1', '4', '5'])
    expect(await q('vs_id=999999')).toEqual([])
  })

  test('L3894 min_created is inclusive and max_created exclusive', async () => {
    const q = async (query: string) => ids(await ok(`/v5/digest/list?include_deleted=true&sort=id&${query}`))
    expect(await q(`min_created=${enc(iso(tm(600)))}`)).toEqual(['2', '3', '4', '5'])
    expect(await q(`max_created=${enc(iso(tm(600)))}`)).toEqual(['1'])
    expect(await q(`min_created=${enc(iso(tm(600)))}&max_created=${enc(iso(tm(600)))}`)).toEqual([])
  })

  test('Q8 the list at a past block hides later rows, later revocations and later ends', async () => {
    expect(ids(await ok('/v5/digest/list?include_deleted=true&sort=id', 520))).toEqual(['1'])
    const mid = await ok('/v5/digest/list?include_deleted=true&sort=id', 610)
    expect(ids(mid)).toEqual(['1', '2'])
    expect(mid.digests[1].revoked).toBeNull()
    expect(ids(await ok('/v5/digest/list', 520))).toEqual(['1'])
    expect(ids(await ok('/v5/digest/list', 560))).toEqual([])
  })

  test('Q14 min_id inclusive, max_id exclusive, limit, and the 400s', async () => {
    expect(ids(await ok('/v5/digest/list?include_deleted=true&sort=id&min_id=2&max_id=4'))).toEqual(['2', '3'])
    expect(ids(await ok('/v5/digest/list?include_deleted=true&limit=2'))).toEqual(['5', '4'])
    for (const q of [
      'vs_id=abc',
      'notarization=maybe',
      'source=OTHER',
      'min_created=yesterday',
      'revoked=2',
      'limit=0',
    ])
      expect({ q, s: await status(`/v5/digest/list?${q}`) }).toEqual({ q, s: 400 })
  })
})

describe('DI-QRY-3 anchorings', () => {
  test('D23 the envelope, the issuances that carried the digest earliest first, and the rows of the digest', async () => {
    const body = await ok(`/v5/digest/anchorings?digest=${enc(CRED)}`)
    expect(Object.keys(body)).toEqual(['block_height', 'digest', 'digest_entry', 'digest_entries', 'anchorings'])
    expectRegistryShape('ListDigestAnchoringsResponse', body, { ...SHAPE, closed: false })
    expect(body.digest).toBe(CRED)
    expect(body.digest_entry.id).toBe('3')
    expect(body.digest_entries.map((d: Any) => d.id)).toEqual(['3'])
    expect(body.anchorings.map((a: Any) => a.exchange_record_id)).toEqual(['1', '2', '3'])
    for (const a of body.anchorings) expectRegistryShape('DigestAnchoring', a, SHAPE)
    expect(body.anchorings[1]).toEqual({
      exchange_record_id: '2',
      exchange_id: '00000000-0000-4000-8000-000000000002',
      tx_hash: 'CD'.repeat(32),
      height: '700',
      time: iso(tm(700)),
      msg_index: 0,
      schema_id: String(schema),
      credential_anchoring: anchoring,
      payer_vs_id: String(vsB),
      vid: expect.any(String),
      corporation_id: expect.any(String),
      issuer_accreditation_id: '5',
      issuer_vs_id: null,
      credential_valid_until: iso(tm(900)),
      duplicate: false,
      stored_digest: true,
      digest_entry_id: '3',
    })
    expect(body.anchorings[2]).toMatchObject({ duplicate: true, payer_vs_id: String(vsA), issuer_vs_id: String(vsA) })
    expect(body.anchorings[2].vid).toBe(vidA)
  })

  test('Q3 a presentation is not an anchoring, filters narrow the page, duplicate stays as stored', async () => {
    const q = async (query: string) =>
      (await ok(`/v5/digest/anchorings?digest=${enc(CRED)}&${query}`)).anchorings.map((a: Any) => a.exchange_record_id)
    expect(await q(`vs_id=${vsA}`)).toEqual(['3'])
    expect(await q(`vs_id=${vsB}`)).toEqual(['1', '2'])
    expect(await q(`schema_id=${schema}`)).toEqual(['1', '2', '3'])
    expect(await q('schema_id=999')).toEqual([])
    expect(await q('min_id=2')).toEqual(['2', '3'])
    expect(await q('max_id=3')).toEqual(['1', '2'])
    expect(await q('sort=-id&limit=2')).toEqual(['3', '2'])
    const page = (await ok(`/v5/digest/anchorings?digest=${enc(CRED)}&vs_id=${vsA}`)).anchorings
    expect(page[0].duplicate).toBe(true)
  })

  test('Q3 the rows ascending by id with the live row as digest_entry, at each block', async () => {
    const body = await ok(`/v5/digest/anchorings?digest=${enc(NOTARY)}`, 610)
    expect(body.digest_entries.map((d: Any) => d.id)).toEqual(['1', '2'])
    expect(body.digest_entry.id).toBe('2')
    expect(body.anchorings.map((a: Any) => a.exchange_record_id)).toEqual([])
    const early = await ok(`/v5/digest/anchorings?digest=${enc(NOTARY)}`, 520)
    expect(early.digest_entries.map((d: Any) => d.id)).toEqual(['1'])
    expect(early.digest_entry.id).toBe('1')
  })

  test('Q3 a record carries the digest only after its block; a digest never anchored is 200 with nothing', async () => {
    const early = await ok(`/v5/digest/anchorings?digest=${enc(CRED)}`, 695)
    expect(early.anchorings.map((a: Any) => a.exchange_record_id)).toEqual(['1'])
    expect(early.digest_entry).toBeNull()
    expect(early.digest_entries).toEqual([])
    const none = await ok(`/v5/digest/anchorings?digest=${enc(NEVER)}`)
    expect(none).toMatchObject({ digest: NEVER, digest_entry: null, digest_entries: [], anchorings: [] })
  })

  test('Q3 the anchoring of a notarization digest that an issuance carried is listed with its own row', async () => {
    const body = await ok(`/v5/digest/anchorings?digest=${enc(NOTARY)}`, last)
    expect(body.anchorings.map((a: Any) => a.exchange_record_id)).toEqual(['4'])
    expect(body.digest_entry.id).toBe('2')
  })

  test('Q1 a missing or malformed digest is 400', async () => {
    for (const q of ['', '?digest=', '?digest=zz', `?digest=${enc(b64(1, 10))}`, `?vs_id=1`])
      expect({ q, s: await status(`/v5/digest/anchorings${q}`) }).toEqual({ q, s: 400 })
  })
})
