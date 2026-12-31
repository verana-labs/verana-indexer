import { afterEach, beforeEach, describe, expect, jest, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { materialHooks } from '../../../src/resolver/hooks'
import { sha256Hex } from '../../../src/resolver/material/canonical'
import { DbMaterialStore } from '../../../src/resolver/material/db_store'
import { dbRecordState } from '../../../src/resolver/record_state'
import { ResolverRunner } from '../../../src/resolver/runner'
import { ENTITY, WORK_KIND, type WorkKind, type WorkPayload } from '../../../src/resolver/work'
import { party, publishParty, publishVtjsc, selfVtc } from '../../helper/resolver/party'
import { didDocument } from '../../helper/resolver/signer'
import { seedSegment, World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openTestDb>>
let world: World
const SERVICE = 'vpr-schemas-service-vtc-vp'

beforeEach(async () => {
  t = await openTestDb()
  world = await World.start()
  await t.db.raw("UPDATE indexer_state SET vpr_id = 'vna-test' WHERE id = 1")
  await seedSegment(t.db)
})
afterEach(async () => {
  await closeServers()
  await t.close()
})

const settings = () => ({ fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
const hooks = () => materialHooks(settings())

async function entry(vsId: number, corporationId: number, vid: string, former: { vid: string; until: number }[] = []) {
  await t.db('verifiable_service_v').insert({
    entry_id: String(vsId),
    id: String(vsId),
    valid_from: '1',
    corporation_id: String(corporationId),
    vid,
    vs_account: '',
    msg_types: [],
    fee_spend_limit: '[]',
    spend_limit: '[]',
    created: '1',
    modified: '1',
  })
  for (const f of former)
    await t.db('vid_history').insert({
      vs_id: String(vsId),
      vid: f.vid,
      acquired_at: '1',
      acquired_height: '1',
      replaced_at: '2',
      replaced_height: '2',
      transition_until: String(f.until),
    })
  await t.db('vid_history').insert({
    vs_id: String(vsId),
    vid,
    acquired_at: '2',
    acquired_height: '2',
  })
}

async function block(height: number, timeNs = 1000) {
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, height, 1_000_000)
  await trx('blocks').insert({ height: String(height), time_ns: String(timeNs), hash: 'h', tx_count: 0, segment: 1 })
  await trx.commit()
}

async function work(
  height: number,
  kind: WorkKind,
  key: string,
  entryId: number | null,
  payload: Partial<WorkPayload> = {},
  entityType: string = ENTITY.VERIFIABLE_SERVICE
) {
  await t.db('resolver_work').insert({
    height: String(height),
    kind,
    entity_type: entityType,
    entity_key: key,
    entry_id: entryId === null ? null : String(entryId),
    payload: JSON.stringify({ fetch: true, ...payload }),
  })
}

async function insertEcosystem() {
  await t.db('ecosystem_v').insert({
    entry_id: '4',
    id: '4',
    valid_from: '1',
    vs_id: '1',
    created: '1',
    archived: false,
    language: 'en',
    active_version: 1,
    modified: '1',
  })
  await t.db('ecosystem_vs_history').insert({ ecosystem_id: '4', vs_id: '1', from_at: '1', from_height: '1' })
}

async function insertSchema(validFrom: number) {
  await t.db('credential_schema_v').insert({
    entry_id: '1',
    valid_from: String(validFrom),
    id: '1',
    ecosystem_id: '4',
    created: '1',
    archived: false,
    issuer_grantor_accreditation_validity_period: 0,
    verifier_grantor_accreditation_validity_period: 0,
    issuer_accreditation_validity_period: 0,
    verifier_accreditation_validity_period: 0,
    holder_accreditation_validity_period: 0,
    issuer_onboarding_mode: 'OPEN',
    verifier_onboarding_mode: 'OPEN',
    verifier_credential_schema_ids: [],
    holder_onboarding_mode: 'OPEN',
    subject_kind: 'SUBJECT_KIND_PERSON',
    presentation_mode: 'NONE',
    credential_format: 'W3C',
    credential_anchoring: 'NONE',
    presentation_validity_period: 0,
    pricing_asset_type: 'COIN',
    pricing_asset: 'uvna',
    digest_algorithm: 'sha384',
    root_accreditation_ids: [],
    json_schema_id: 'x',
    title: 't',
    description: 'd',
    json_schema_digest_sri: 'sha384-AAAA',
    modified: '1',
  })
}

const JSON_SCHEMA = JSON.stringify({ $schema: 'https://json-schema.org/draft/2020-12/schema', type: 'object' })

// a schema with its `json_schema` and its item, at a block that is stored
async function createSchema(height: number) {
  await insertSchema(height)
  await t.db('credential_schema_json').insert({
    schema_id: '1',
    json_schema: JSON_SCHEMA,
    created_height: String(height),
  })
  await t.db('activity_items').insert({
    id: String(height),
    height: String(height),
    time_ns: '1000',
    origin: 'TX',
    entity_type: 'CREDENTIAL_SCHEMA',
    entity_key: '1',
  })
}

// phase 2 of one block, as the applier runs it
async function phase2(height: number, h = hooks()) {
  if (!(await t.db('blocks').where('height', String(height)).first())) await block(height, 1000)
  const runner = new ResolverRunner(t.db, h)
  const prepared = await runner.prepare(height)
  const trx = await t.db.transaction()
  await runner.commit(trx, height, prepared)
  await trx.commit()
  return prepared
}

function service(host: string, claims = { name: host }) {
  const eco = party(world, 'e.example')
  const jsc = publishVtjsc(world, eco, '/jsc.json')
  world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
  const p = party(world, host)
  publishParty(world, p, [
    {
      fragment: SERVICE,
      path: '/vp.json',
      credentials: [selfVtc(world, p, { id: `urn:uuid:${host}`, schemaUrl: jsc, claims })],
    },
  ])
  return { p, eco, jsc }
}

const evaluations = (did?: string) =>
  t
    .db('did_evaluation_v')
    .modify((q) => did && q.where({ did }))
    .orderBy('valid_from')
const pending = () => t.db('resolver_work').where('done', false)

describe('phase 2 of the resolver', () => {
  test('a trigger fetches the DID, stores the material and the evaluation and finishes the work', async () => {
    const { p, jsc } = service('a.example')
    await entry(7, 1, p.did)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await work(10, WORK_KIND.REEVALUATE_ENTRY, '7', 7)
    const prepared = await phase2(10)
    expect(prepared.fetched.fetchedDids).toBe(1)
    const artifacts = await t.db('resolver_artifact').select('url', 'kind', 'fetched_height').orderBy('id')
    expect(artifacts.map((a) => a.kind).sort()).toEqual(['DID_DOCUMENT', 'LINKED_VP', 'VTJSC'])
    expect(artifacts.every((a) => a.fetched_height === '10')).toBe(true)
    expect(await evaluations(p.did)).toHaveLength(1)
    expect(await t.db('vtjsc_record_v').where({ url: jsc })).toHaveLength(1)
    expect(await pending()).toHaveLength(0)
    expect((await t.db('resolver_work').first('done_height'))?.done_height).toBe('10')
  })

  describe('a VTJSC that cannot be fetched', () => {
    const unfetchable = async () => {
      const { p, jsc } = service('a.example')
      world.remove('e.example', '/jsc.json')
      await entry(7, 1, p.did)
      await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
      await phase2(10)
      return jsc
    }

    test('a record that does not resolve marks it', async () => {
      const jsc = await unfetchable()
      const rows = await t.db('vtjsc_record_v').where({ url: jsc })
      expect(rows).toHaveLength(1)
      expect(rows[0]).toMatchObject({ resolves: false })
    })
  })

  test('a replay reads the stored material and fetches nothing', async () => {
    const { p } = service('a.example')
    await entry(7, 1, p.did)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await phase2(10)
    const hitsBefore = world.totalHits
    await work(11, WORK_KIND.REEVALUATE_ENTRY, '7', 7, { fetch: false })
    await phase2(11)
    expect(world.totalHits).toBe(hitsBefore)
    expect(await evaluations(p.did)).toHaveLength(1)
    expect(await pending()).toHaveLength(0)
  })

  test('a block that changes nothing writes no new evaluation; one that changes the document does', async () => {
    const { p } = service('a.example')
    await entry(7, 1, p.did)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await phase2(10)
    await work(12, WORK_KIND.REEVALUATE_ENTRY, '7', 7, { fetch: false })
    await phase2(12)
    expect(await evaluations(p.did)).toHaveLength(1)
    world.setDid('a.example', didDocument({ did: p.did, keys: [{ fragment: 'key-1', key: p.key }] }))
    await work(15, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await phase2(15)
    const rows = await evaluations(p.did)
    expect(rows.map((r: Record<string, unknown>) => [r.valid_from, r.valid_to])).toEqual([
      ['10', '15'],
      ['15', null],
    ])
  })

  test('a corporation work re-evaluates every identifier of its entries, former ones inside their window', async () => {
    const a = service('a.example')
    const b = party(world, 'b.example')
    publishParty(world, b, [])
    const old = party(world, 'c.example')
    publishParty(world, old, [])
    await entry(1, 5, a.p.did)
    await entry(2, 5, b.did, [{ vid: old.did, until: 5000 }])
    await entry(3, 6, party(world, 'd.example').did)
    await work(9, WORK_KIND.FETCH_DID, '1', 1, { did: a.p.did })
    await work(9, WORK_KIND.FETCH_DID, '2', 2, { did: b.did })
    await work(9, WORK_KIND.FETCH_DID, '2', 2, { did: old.did })
    await phase2(9)
    await block(20, 1000)
    await work(20, WORK_KIND.REEVALUATE_CORPORATION, '5', 5, { fetch: false, corporationId: '5' }, ENTITY.CORPORATION)
    const trx = await t.db.transaction()
    const h = hooks()
    const ctxWork = (await trx('resolver_work').where('done', false)).map((r: Record<string, unknown>) => ({
      id: Number(r.id),
      height: Number(r.height),
      kind: r.kind as WorkKind,
      entityType: r.entity_type as string,
      entityKey: r.entity_key as string,
      entryId: r.entry_id === null ? null : Number(r.entry_id),
      payload: r.payload as WorkPayload,
    }))
    const targets = await h.targets(trx, {
      height: 20,
      work: ctxWork,
      fetched: { fetchedDids: 0, records: [], mismatches: [], dids: [], attempted: [], vtjscUrls: [] },
    })
    await trx.rollback()
    expect(targets.map((x) => `${x.vsId}:${x.did}`).sort()).toEqual(
      [`1:${a.p.did}`, `2:${b.did}`, `2:${old.did}`].sort()
    )
  })

  test('the first block at the tip fetches every identifier with no evaluation, and only those', async () => {
    const a = service('a.example')
    const b = party(world, 'b.example')
    publishParty(world, b, [])
    await entry(1, 1, a.p.did)
    await entry(2, 1, b.did)
    await work(10, WORK_KIND.FETCH_DID, '1', 1, { did: a.p.did })
    await phase2(10)
    const hits = world.hitsOf('a.example', '/.well-known/did.json')
    await work(30, WORK_KIND.BOOTSTRAP, '*', null, {}, ENTITY.DID)
    const prepared = await phase2(30)
    expect(prepared.fetched.fetchedDids).toBe(1)
    expect(world.hitsOf('a.example', '/.well-known/did.json')).toBe(hits)
    expect(await evaluations(b.did)).toHaveLength(1)
    expect(await t.db('indexer_state').first('material_from_height')).toMatchObject({ material_from_height: '30' })
  })

  test('an Ecosystem DID fetch fetches again the VTJSCs its credential results reference', async () => {
    const eco = party(world, 'e.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    publishParty(world, eco, [])
    const a = party(world, 'a.example')
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp.json', credentials: [selfVtc(world, a, { schemaUrl: jsc })] },
    ])
    await entry(1, 1, eco.did)
    await entry(2, 2, a.did)
    await insertEcosystem()
    await insertSchema(1)
    await work(10, WORK_KIND.FETCH_DID, '2', 2, { did: a.did })
    await phase2(10)
    expect(await t.db('vtjsc_record_v').where({ url: jsc })).toHaveLength(1)
    expect(await t.db('resolver_artifact').where({ url: jsc })).toHaveLength(1)
    // the record names schema 1 of the indexed VPR: the Ecosystem DID's fetch brings the VTJSC again
    await t.db('vtjsc_record_v').where({ url: jsc }).update({ vpr_schema_id: '1' })
    await work(20, WORK_KIND.FETCH_ECOSYSTEM, '4', 4, { ecosystemId: '4' }, ENTITY.ECOSYSTEM)
    await phase2(20)
    const fetches = await t.db('resolver_artifact').where({ url: jsc }).orderBy('fetched_height')
    expect(fetches.map((r) => r.fetched_height)).toEqual(['10', '20'])
  })

  // IDX-VT-EVAL-12 (L5970): a record names a schema only if it existed at the end of the block of its copy's fetch, and
  // the Ecosystem DID's fetch brings the VTJSC again whatever it named; the listing block is read at that fetch
  test('a schema created after the fetch is named at the next fetch, which also gives the listing block', async () => {
    const eco = party(world, 'e.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const a = party(world, 'a.example')
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp.json', credentials: [selfVtc(world, a, { schemaUrl: jsc })] },
    ])
    await entry(1, 1, eco.did)
    await entry(2, 2, a.did)
    await insertEcosystem()
    await work(10, WORK_KIND.FETCH_DID, '2', 2, { did: a.did })
    await phase2(10)
    expect(await t.db('vtjsc_record_v').where({ url: jsc })).toMatchObject([
      { vpr_ref: 'vpr:verana:vna-test:cs:1', vpr_schema_id: null, listed_from: {} },
    ])
    await insertSchema(15)
    await work(20, WORK_KIND.FETCH_ECOSYSTEM, '4', 4, { ecosystemId: '4' }, ENTITY.ECOSYSTEM)
    await phase2(20)
    const records = await t.db('vtjsc_record_v').where({ url: jsc }).orderBy('valid_from')
    expect(records.map((r) => [r.valid_from, r.vpr_schema_id, r.listed_from, r.proof_valid])).toEqual([
      ['10', null, {}, false],
      ['20', '1', { '4': 20 }, true],
    ])
    // the state a re-evaluation reads: the schema the record names, whether a vtjscs lists it, what an unlisted one fixes
    const state = dbRecordState(t.db, 20)
    expect(await state.namedSchema(jsc)).toBe(1)
    expect(await state.listed(jsc)).toBe(true)
    expect(await dbRecordState(t.db, 19).listed(jsc)).toBe(false)
    expect(await dbRecordState(t.db, 10).namedSchema(jsc)).toBe(1)
    const [credential] = (await new DbMaterialStore(t.db).evaluationAt(a.did, 20))?.credentials ?? []
    expect(await state.unlisted(a.did, credential)).toMatchObject({
      schemaId: '1',
      ecosystemId: '4',
      ecsKind: null,
      public: false,
      schema: { code: 'SCHEMA_NOT_PUBLIC', rule: 'VT-CRED-W3C-LINKED-VP' },
      conformance: { code: 'CREDENTIAL_NOT_CONFORMANT', rule: 'TR-3' },
    })
    // a later fetch keeps the block of the first copy that met the condition
    await work(30, WORK_KIND.FETCH_ECOSYSTEM, '4', 4, { ecosystemId: '4' }, ENTITY.ECOSYSTEM)
    await phase2(30)
    const later = await t.db('vtjsc_record_v').where({ url: jsc }).orderBy('valid_from')
    expect(later.map((r) => [r.valid_from, r.vpr_schema_id, r.listed_from])).toEqual([
      ['10', null, {}],
      ['20', '1', { '4': 20 }],
      ['30', '1', { '4': 20 }],
    ])
  })

  describe('the result of check 3', () => {
    const kept = () => t.db('resolver_conformance').select('*')
    // a credential of `did` that passed under the schema
    const passed = async (did: string, evalFrom: number) => {
      const row = await t
        .db('did_credential')
        .where({ did, eval_from: String(evalFrom) })
        .first('identity_sha256')
      return { identity_sha256: row.identity_sha256, json_schema_sha256: sha256Hex(JSON_SCHEMA), ok: true }
    }
    // the hooks with a check that answers `result`, and how often it was made
    const withCheck = async (
      result: { ok: boolean; undecided?: true },
      run: (h: ReturnType<typeof hooks>, made: () => number) => Promise<void>
    ) => {
      const check = jest.fn(async () => result)
      await jest.isolateModulesAsync(async () => {
        jest.doMock('../../../src/resolver/eval/conformance_thread', () => ({ conformsApart: check }))
        const { materialHooks: isolated } = await import('../../../src/resolver/hooks')
        await run(isolated(settings()), () => check.mock.calls.length)
      })
      jest.dontMock('../../../src/resolver/eval/conformance_thread')
    }

    // phase 2 of a block with no work
    const stream = async (height: number) => {
      const trx = await t.db.transaction()
      await new ResolverRunner(t.db, hooks()).recordStream(trx, [height])
      await trx.commit()
    }

    async function presented() {
      const { p, eco } = service('a.example')
      await entry(1, 1, eco.did)
      await entry(7, 1, p.did)
      await insertEcosystem()
      return { p, eco }
    }

    test('is kept from the fetch of the credential', async () => {
      const { p } = await presented()
      await block(9)
      await createSchema(9)
      await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
      await phase2(10)
      expect(await kept()).toEqual([await passed(p.did, 10)])
    })

    test.each([
      ['its record is listed', true],
      ['no vtjscs lists its record', false],
    ])('is made once: %s', async (_, listed) => {
      const { p, eco } = await presented()
      await block(9)
      await createSchema(9)
      await withCheck({ ok: true }, async (h, made) => {
        if (listed) {
          await work(9, WORK_KIND.FETCH_DID, '1', 1, { did: eco.did })
          await phase2(9, h)
        }
        await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
        await phase2(10, h)
        const unlisted = (await t.db('did_credential').where({ did: p.did }).first('unlisted')).unlisted
        expect(unlisted === null).toBe(listed)
        await work(11, WORK_KIND.REEVALUATE_ENTRY, '7', 7, { fetch: false })
        await phase2(11, h)
        expect(made()).toBe(1)
      })
    })

    test.each([
      ['with no other work', false],
      ['with other work', true],
    ])('of a credential that named a schema before it existed is kept from the block of the schema, %s', async (_, other) => {
      const { p } = await presented()
      const { p: b } = service('b.example', { name: 'b' })
      await entry(8, 1, b.did)
      await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
      await work(10, WORK_KIND.FETCH_DID, '8', 8, { did: b.did })
      await phase2(10)
      // the credential of b is replaced before the schema exists
      service('b.example', { name: 'b again' })
      await work(12, WORK_KIND.FETCH_DID, '8', 8, { did: b.did })
      await phase2(12)
      expect(await kept()).toEqual([])
      await block(15)
      await createSchema(15)
      const versions = await evaluations()
      if (other) {
        await work(15, WORK_KIND.REEVALUATE_ENTRY, '9', 9, { fetch: false })
        await phase2(15)
      } else {
        await stream(15)
      }
      const both = [await passed(p.did, 10), await passed(b.did, 12)]
      expect(await kept()).toHaveLength(2)
      expect(await kept()).toEqual(expect.arrayContaining(both))
      expect(await evaluations()).toEqual(versions)
      // a later block goes over no schema created before it
      await t.db('resolver_conformance').delete()
      await block(16)
      await stream(16)
      expect(await kept()).toEqual([])
    })

    test('a check that comes to no result is made again at the next re-evaluation', async () => {
      const { p } = await presented()
      await block(9)
      await createSchema(9)
      await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
      await withCheck({ ok: false, undecided: true }, async (h) => {
        await phase2(10, h)
      })
      expect(await kept()).toEqual([])
      await work(11, WORK_KIND.REEVALUATE_ENTRY, '7', 7, { fetch: false })
      await phase2(11)
      expect(await kept()).toEqual([await passed(p.did, 10)])
    })
  })

  test('a copy whose issuer is no identifier of the ecosystem entry is not listed from its fetch', async () => {
    const eco = party(world, 'e.example')
    const stranger = party(world, 'd.example')
    const jsc = publishVtjsc(world, stranger, '/jsc.json')
    world.setDid('d.example', didDocument({ did: stranger.did, keys: [{ fragment: 'key-1', key: stranger.key }] }))
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const a = party(world, 'a.example')
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp.json', credentials: [selfVtc(world, a, { schemaUrl: jsc })] },
    ])
    await entry(1, 1, eco.did)
    await entry(2, 2, a.did)
    await entry(3, 3, stranger.did)
    await insertEcosystem()
    await insertSchema(1)
    await work(10, WORK_KIND.FETCH_DID, '2', 2, { did: a.did })
    await work(10, WORK_KIND.FETCH_DID, '3', 3, { did: stranger.did })
    await phase2(10)
    expect(await t.db('vtjsc_record_v').where({ url: jsc })).toMatchObject([{ vpr_schema_id: '1', listed_from: {} }])
  })

  test('digest work re-evaluates the DIDs whose credentials carry the digest', async () => {
    const a = service('a.example')
    await entry(1, 1, a.p.did)
    await work(10, WORK_KIND.FETCH_DID, '1', 1, { did: a.p.did })
    await phase2(10)
    const digest = (await t.db('resolver_digest_did').first('digest')).digest as string
    await work(11, WORK_KIND.REEVALUATE_DIGEST, digest, null, { fetch: false, digest }, ENTITY.DIGEST)
    await phase2(11)
    expect(await pending()).toHaveLength(0)
    const trx = await t.db.transaction()
    const targets = await hooks().targets(trx, {
      height: 11,
      work: [
        {
          id: 1,
          height: 11,
          kind: WORK_KIND.REEVALUATE_DIGEST,
          entityType: ENTITY.DIGEST,
          entityKey: digest,
          entryId: null,
          payload: { fetch: false, digest },
        },
      ],
      fetched: { fetchedDids: 0, records: [], mismatches: [], dids: [], attempted: [], vtjscUrls: [] },
    })
    await trx.rollback()
    expect(targets).toEqual([{ did: a.p.did, vsId: 1 }])
  })

  test('a presentation a fetched DID Document stopped referencing is not in force when named again, on a rerun too', async () => {
    const { p } = service('a.example')
    await entry(7, 1, p.did)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await phase2(10)
    const referencing = world.docs.get('a.example/.well-known/did.json')
    world.setDid('a.example', didDocument({ did: p.did, keys: [{ fragment: 'key-1', key: p.key }] }))
    await work(20, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await phase2(20)
    expect(await t.db('resolver_presentation_drop').select('did', 'from_height')).toEqual([
      { did: p.did, from_height: '20' },
    ])
    if (referencing) world.set('a.example', '/.well-known/did.json', referencing)
    world.remove('a.example', '/vp.json')
    await work(30, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await block(30)
    const runner = new ResolverRunner(t.db, hooks())
    const prepared = await runner.prepare(30)
    const bad = await t.db.transaction()
    await runner.commit(bad, 30, prepared)
    await bad.rollback()
    await phase2(30)
    await work(35, WORK_KIND.REEVALUATE_ENTRY, '7', 7, { fetch: false })
    await phase2(35)
    const [latest] = (await evaluations(p.did)).slice(-1)
    expect(latest.valid_from).toBe('30')
    expect(await t.db('did_linked_vp').where({ did: p.did, eval_from: '30' }).select('fetched', 'error')).toEqual([
      { fetched: false, error: 'UNREACHABLE' },
    ])
    expect(await t.db('did_credential').where({ did: p.did, eval_from: '30' })).toEqual([])
  })

  test('a DID Document of another DID is the failure of the DID fetched, whatever the rounds of the wave', async () => {
    const a = party(world, 'a.example')
    const other = `did:web:%61.example%3A${world.port}`
    world.setDid('a.example', didDocument({ did: a.did, keys: [{ fragment: 'key-1', key: a.key }] }))
    await entry(7, 1, a.did)
    await entry(8, 2, other)
    const rounds = () => materialHooks({ fetch: world.fetchFn(), concurrency: 8, perHost: 4, chunk: 1 })
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: a.did })
    await phase2(10, rounds())
    await work(11, WORK_KIND.FETCH_DID, '8', 8, { did: other })
    await work(11, WORK_KIND.FETCH_DID, '7', 7, { did: a.did })
    await phase2(11, rounds())
    await work(12, WORK_KIND.FETCH_DID, '8', 8, { did: other })
    await phase2(12, rounds())
    const documents = await t.db('resolver_artifact').where({ kind: 'DID_DOCUMENT' }).orderBy('fetched_height')
    expect(documents.map((d) => [d.fetched_height, d.error])).toEqual([
      ['10', null],
      ['11', null],
    ])
    const own = (await evaluations(a.did)).slice(-1)[0]
    expect([own.did_document_fetched_height, own.did_document_error]).toEqual(['11', null])
    const foreign = (await evaluations(other)).slice(-1)[0]
    expect([foreign.valid_from, foreign.did_document_fetched_height, foreign.did_document_error]).toEqual([
      '11',
      null,
      'UNREACHABLE',
    ])
  })

  test('a DID that got the DID Document of another DID is a fetched DID on a replay of its block', async () => {
    const a = party(world, 'a.example')
    const other = `did:web:%61.example%3A${world.port}`
    world.setDid('a.example', didDocument({ did: a.did, keys: [{ fragment: 'key-1', key: a.key }] }))
    await entry(7, 1, a.did)
    await entry(8, 2, other)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: a.did })
    await phase2(10)
    // the DIDs the envelope of the block is told were fetched
    const told: string[][] = []
    const spy = () => {
      const h = hooks()
      const envelopes = h.envelopes.bind(h)
      h.envelopes = async (trx, ctx, outcomes) => {
        told.push(ctx.fetched.dids)
        await envelopes(trx, ctx, outcomes)
      }
      return h
    }
    await work(11, WORK_KIND.FETCH_DID, '8', 8, { did: other })
    const live = await phase2(11, spy())
    expect(live.fetched.dids).toEqual([other])
    expect(await t.db('resolver_artifact').where('fetched_height', '11')).toEqual([])
    expect(await t.db('resolver_did_mismatch').select('did', 'height')).toEqual([{ did: other, height: '11' }])

    await work(11, WORK_KIND.FETCH_DID, '8', 8, { did: other, fetch: false })
    const runner = new ResolverRunner(t.db, spy())
    const prepared = await runner.prepare(11)
    expect(prepared.fetched).toMatchObject({ fetchedDids: 1, dids: [other] })
    const bad = await t.db.transaction()
    await runner.commit(bad, 11, prepared)
    await bad.rollback()
    await phase2(11, spy())
    expect(told).toEqual([[other], [other], [other]])
    expect(await t.db('resolver_did_mismatch').select('did', 'height')).toEqual([{ did: other, height: '11' }])
  })

  test('a failed commit leaves nothing behind and the block can be run again', async () => {
    const { p } = service('a.example')
    await entry(7, 1, p.did)
    await work(10, WORK_KIND.FETCH_DID, '7', 7, { did: p.did })
    await block(10)
    const runner = new ResolverRunner(t.db, hooks())
    const prepared = await runner.prepare(10)
    const bad = await t.db.transaction()
    await runner.commit(bad, 10, prepared)
    await bad.rollback()
    expect(await t.db('resolver_artifact')).toHaveLength(0)
    expect(await pending()).toHaveLength(1)
    await phase2(10)
    expect(await evaluations(p.did)).toHaveLength(1)
    expect(await pending()).toHaveLength(0)
  })
})
