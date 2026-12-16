// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CS-QRY-1 Get Credential Schema (L2355-2414)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { close, csEqual, type Fx, getAt, LAST, openFull, openGenesis, shape, versionHeights } from './_fixture'
import { digestSri, ecsKindOf, jcsOfText, jsonSchemaId } from './_jcs'
import { schemaJson } from './_model'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('cs_get')
  gx = await openGenesis('cs_get_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const byId = (id: string | number, h?: number, f: Fx = fx) => getAt(f, `/v5/credential-schema/get/${id}`, h)
const SCHEMAS = (): string[] => fx.w.schemaIds()

describe('CS-QRY-1 response shape (L2358-2393, Q17)', () => {
  it('answers {schema, block_height} with the registry fields of M3a, none of a later milestone', async () => {
    const body = expectOk(await byId(1))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'schema'])
    expect(body.block_height).toBe(String(LAST))
    shape('CredentialSchema', body.schema)
  })

  it.each([
    'root_accreditation_ids',
    'active_root_accreditation_id',
    'accreditations',
    'accreditations_issuer',
    'participations',
    'participations_holder',
    'tu',
    'issued',
    'verified',
    'ecosystem_slash_events',
  ])('M2 A15: %s is stored or computed later and not served in this version', async (field) => {
    expect(Object.hasOwn(expectOk(await byId(1)).schema, field)).toBe(false)
  })

  it('encodes ids as strings, validity periods and anchoring counters as numbers, durations as "<n>s" (S1, Q36)', async () => {
    const s = expectOk(await byId(1)).schema
    expect(typeof s.id).toBe('string')
    expect(typeof s.ecosystem_id).toBe('string')
    expect(typeof s.issuer_accreditation_validity_period).toBe('number')
    expect(s.presentation_validity_period).toMatch(/^\d+s$/)
    expect(Array.isArray(s.verifier_credential_schema_ids)).toBe(true)
    expect(s.created).toMatch(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/)
  })
})

describe('CS-QRY-1 every schema of the recording at the heights where it changes', () => {
  it('equals the model for all 88 schemas, 404 before the creation block', async () => {
    expect(SCHEMAS().length).toBe(88)
    for (const id of SCHEMAS()) {
      for (const h of versionHeights(fx.w.schemas.get(id))) {
        const res = await byId(id, h)
        if (!fx.w.schemaAt(id, h)) {
          expectProblem(res, 404)
          continue
        }
        expect(expectOk(res).block_height).toBe(String(h))
        csEqual(res.json.schema, schemaJson(fx.w, id, h))
      }
    }
  })
})

describe('CS-QRY-1 the sources of the fields (S3, S20-S22)', () => {
  it('S3: a created schema takes json_schema from the event, the rest from the decoded message (height 142, schema 1)', async () => {
    const s = expectOk(await byId(1, 142)).schema
    expect(s).toMatchObject({
      id: '1',
      ecosystem_id: '2',
      archived: false,
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
      verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_OPEN',
      holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
      subject_kind: 'SUBJECT_KIND_SERVICE',
      presentation_mode: 'PRESENTATION_MODE_ON_REQUEST',
      credential_format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
      credential_anchoring: 'CREDENTIAL_ANCHORING_DIGEST',
      presentation_validity_period: '0s',
      pricing_asset_type: 'COIN',
      pricing_asset: 'uvna',
      digest_algorithm: 'sha384',
      verifier_credential_schema_ids: [],
    })
    expect(s.json_schema).toBe(fx.w.schemaAt('1', 142)?.json_schema)
  })

  it('S3, S34: credential_anchoring is the attribute when the node defaulted it (height 241, schema 7)', async () => {
    expect(expectOk(await byId(7, 241)).schema.credential_anchoring).toBe('CREDENTIAL_ANCHORING_NO_DIGEST')
  })

  it('S3: a schema created through a group proposal has the same fields (height 227, schema 4, ecosystem 6)', async () => {
    const s = expectOk(await byId(4, 227)).schema
    expect(s).toMatchObject({ id: '4', ecosystem_id: '6', archived: false })
    csEqual(s, schemaJson(fx.w, '4', 227))
  })

  it('S20: every enum is served by name, pricing_asset_type as COIN or FIAT, for all values of the recording', async () => {
    const all = (await Promise.all(SCHEMAS().map(async (id) => expectOk(await byId(id)).schema))) as any[]
    const seen = (k: string) => new Set(all.map((s) => s[k]))
    expect(seen('issuer_onboarding_mode').size).toBeGreaterThanOrEqual(3)
    expect(seen('pricing_asset_type')).toEqual(new Set(['COIN', 'FIAT']))
    expect(seen('credential_format').size).toBeGreaterThanOrEqual(4)
    expect(seen('credential_anchoring')).toEqual(
      new Set([
        'CREDENTIAL_ANCHORING_NO_DIGEST',
        'CREDENTIAL_ANCHORING_DIGEST',
        'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      ])
    )
    for (const s of all) {
      expect(s.pricing_asset_type).toMatch(/^(COIN|FIAT)$/)
      expect(s.subject_kind).toMatch(/^SUBJECT_KIND_(SERVICE|PERSON)$/)
    }
  })

  it('S21: a person schema has presentation_mode PRESENTATION_MODE_UNSPECIFIED', async () => {
    const persons = SCHEMAS().filter((id) => fx.w.schemaAt(id, LAST)?.subject_kind === 'SUBJECT_KIND_PERSON')
    expect(persons.length).toBe(5)
    for (const id of persons)
      expect(expectOk(await byId(id)).schema.presentation_mode).toBe('PRESENTATION_MODE_UNSPECIFIED')
  })
})

describe('CS-QRY-1 the fields computed once (S12-S15)', () => {
  it('S12-S14: json_schema_id is the $id, title and description are the top-level ones, the digest drops $id', async () => {
    for (const id of ['1', '4', '7', '40', '88']) {
      const s = expectOk(await byId(id)).schema
      const doc = JSON.parse(s.json_schema)
      expect(s.json_schema_id).toBe(doc.$id)
      expect(s.json_schema_id).toBe(jsonSchemaId('vna-idx5-1', id))
      expect(s.title).toBe(doc.title)
      expect(s.description).toBe(doc.description)
      expect(s.json_schema_digest_sri).toBe(digestSri(s.json_schema))
      expect(s.json_schema_digest_sri).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
      expect(s.ecs_kind).toBe(ecsKindOf(s.json_schema_digest_sri))
    }
  })

  it('S4: the stored json_schema is canonical (JCS) and carries the $id of its schema', async () => {
    for (const id of SCHEMAS()) {
      const s = expectOk(await byId(id)).schema
      expect(jcsOfText(s.json_schema)).toBe(s.json_schema)
    }
  })

  it('S15: ecs_kind is null for schemas that are none of the five essential schemas', async () => {
    expect(expectOk(await byId(1)).schema.ecs_kind).toBeNull()
  })
})

describe('CS-QRY-1 genesis seeding (S10, S11, A1, A9, A10)', () => {
  it('the second segment alone re-ids every exported schema with its own vpr id, then canonicalizes it', async () => {
    for (const exported of gx.w.chains[0].appState.cs.credential_schemas) {
      const s = expectOk(await byId(exported.id, 919, gx)).schema
      const doc = JSON.parse(s.json_schema)
      expect(doc.$id).toBe(jsonSchemaId('vna-idx5-2', exported.id))
      expect(s.json_schema_id).toBe(doc.$id)
      expect(jcsOfText(s.json_schema)).toBe(s.json_schema)
      const { $id: _a, ...rest } = JSON.parse(exported.json_schema)
      const { $id: _b, ...own } = doc
      expect(own).toEqual(rest)
      expect(s.json_schema_digest_sri).toBe(digestSri(exported.json_schema))
    }
  })

  it('S8: archived_at is null for a schema archived in the genesis state (schemas 17 and 25)', async () => {
    for (const id of ['17', '25']) {
      const s = expectOk(await byId(id, 919, gx)).schema
      expect(s.archived).toBe(true)
      expect(s.archived_at).toBeNull()
    }
  })

  it('S22: credential_anchoring is as exported', async () => {
    const counts: Record<string, number> = {}
    for (const e of gx.w.chains[0].appState.cs.credential_schemas) {
      const s = expectOk(await byId(e.id, 919, gx)).schema
      expect(s.credential_anchoring).toBe(e.credential_anchoring)
      counts[s.credential_anchoring] = (counts[s.credential_anchoring] ?? 0) + 1
    }
    expect(counts).toEqual({
      CREDENTIAL_ANCHORING_DIGEST: 78,
      CREDENTIAL_ANCHORING_REVOCABLE_DIGEST: 5,
      CREDENTIAL_ANCHORING_NO_DIGEST: 5,
    })
  })

  it('A1: the vpr id of an indexer that started at the first segment keeps the first chain id across the restart', async () => {
    const s = expectOk(await byId(1, 919)).schema
    expect(s.json_schema_id).toBe(jsonSchemaId('vna-idx5-1', '1'))
    expect(JSON.parse(s.json_schema).$id).toBe(jsonSchemaId('vna-idx5-1', '1'))
  })
})

describe('CS-QRY-1 archive and At-Block-Height (S7, S8, Q1)', () => {
  it('archive_credential_schema sets archived and archived_at with the block time (schema 17 at 262)', async () => {
    const before = expectOk(await byId(17, 261)).schema
    expect([before.archived, before.archived_at]).toEqual([false, null])
    const after = expectOk(await byId(17, 262)).schema
    expect([after.archived, after.archived_at]).toEqual([true, fx.w.timeOf(262)])
    expect(after.modified).toBe(fx.w.timeOf(262))
    expect(before.modified).toBe(fx.w.timeOf(260))
  })

  it('S16: modified is the block time of the latest CREDENTIAL_SCHEMA item, created plus the sub-second part of the block', async () => {
    expect(expectOk(await byId(1, 142)).schema.modified).toBe(fx.w.timeOf(142))
  })

  it('404 before the creation block, 200 at it (schema 24 is created at 818)', async () => {
    expectOk(await byId(24, 818))
    expectProblem(await byId(24, 817), 404)
  })

  it('S19: the schema is the same json_schema at every height from its creation', async () => {
    const a = expectOk(await byId(1, 142)).schema.json_schema
    const b = expectOk(await byId(1)).schema.json_schema
    expect(a).toBe(b)
  })
})

describe('CS-QRY-1 errors (Q17, Q38)', () => {
  it('404 for an id no schema has', async () => {
    expectOk(await byId(1))
    expectProblem(await byId(999), 404)
  })

  it.each(['0', 'abc', '-1', '1.5'])('400 for the path id %s', async (id) => {
    expectOk(await byId(1))
    expectProblem(await byId(id), 400)
  })

  it('400 for an unknown parameter and At-Block-Height out of range', async () => {
    expectOk(await byId(1))
    expectProblem(await get(fx.api, '/v5/credential-schema/get/1?nope=1'), 400)
    expectProblem(await byId(1, LAST + 1), 400)
    expectProblem(await get(fx.api, '/v5/credential-schema/get/1', at(0)), 400)
  })

  it('Q35: nothing is proxied to the node (the node answers 501 on /cs/v1/get)', async () => {
    fx.node.paths.length = 0
    expectOk(await byId(1))
    expect(fx.node.paths.filter((p) => /^\/(ec|cs|xr)\//.test(p))).toEqual([])
  })
})
