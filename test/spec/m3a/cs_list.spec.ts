// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CS-QRY-2 List Credential Schemas (L2416-2444)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { close, csEqual, enc, type Fx, getAt, LAST, notAvailable, openFull, pages, shape } from './_fixture'
import { schemaJson } from './_model'
import { parseNs } from './_recording'

jest.setTimeout(240_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('cs_list')
})
afterAll(async () => {
  await close(fx)
})

const list = (q = '', h?: number) => getAt(fx, `/v5/credential-schema/list${q ? `?${q}` : ''}`, h)
const model = (h: number): any[] =>
  fx.w
    .schemaIds()
    .filter((id) => fx.w.schemaAt(id, h))
    .map((id) => schemaJson(fx.w, id, h))
const desc = (rows: any[]): any[] => [...rows].sort((a, b) => Number(b.id) - Number(a.id))
const ids = (rows: any[]): string[] => rows.map((r) => r.id)
const bad = async (q: string) => {
  expectOk(await list())
  return expectProblem(await list(q), 400)
}

describe('CS-QRY-2 response and pagination (Q20, Q2, Q3, Q41)', () => {
  it('answers {schemas, block_height}, newest id first, 64 by default', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'schemas'])
    expect(body.block_height).toBe(String(LAST))
    expect(ids(body.schemas)).toEqual(ids(desc(model(LAST))).slice(0, 64))
    expect(body.schemas.length).toBe(64)
    for (const s of body.schemas.slice(0, 5)) shape('CredentialSchema', s)
  })

  it('every schema of the list equals the model (all pages)', async () => {
    const all = await pages(fx.api, '/v5/credential-schema/list', 'schemas', '', {}, 30)
    expect(ids(all)).toEqual(ids(desc(model(LAST))))
    const want = desc(model(LAST))
    for (const [i, s] of all.entries()) csEqual(s, want[i])
  })

  it('sort=id and sort=%2Bid are ascending, sort=-id descending', async () => {
    expect(ids(expectOk(await list('sort=id&limit=1024')).schemas)).toEqual(ids(desc(model(LAST))).reverse())
    expect(ids(expectOk(await list('sort=%2Bid&limit=1024')).schemas)).toEqual(ids(desc(model(LAST))).reverse())
    expect(ids(expectOk(await list('sort=-id&limit=3')).schemas)).toEqual(['88', '87', '86'])
  })

  it.each(['sort=created', 'sort=tu', 'sort=title', 'sort='])('400 for %s', async (q) => {
    await bad(q)
  })

  it('min_id inclusive, max_id exclusive, max_id at or below min_id empty', async () => {
    expect(ids(expectOk(await list('min_id=10&max_id=14&sort=id')).schemas)).toEqual(['10', '11', '12', '13'])
    expect(expectOk(await list('min_id=14&max_id=10')).schemas).toEqual([])
  })

  it.each([
    'limit=0',
    'limit=1025',
    'limit=abc',
    'limit=1.5',
    'min_id=x',
    'max_id=-1',
    'nope=1',
  ])('400 for %s', async (q) => {
    await bad(q)
  })

  it('limit=1 and limit=1024 are accepted', async () => {
    expect(expectOk(await list('limit=1')).schemas.length).toBe(1)
    expect(expectOk(await list('limit=1024')).schemas.length).toBe(88)
  })
})

describe('CS-QRY-2 filters (Q18)', () => {
  it('ecosystem_id: the schemas of one ecosystem; unknown ecosystem is empty, not 404', async () => {
    const counts = new Map<string, number>()
    for (const s of model(LAST)) counts.set(s.ecosystem_id, (counts.get(s.ecosystem_id) ?? 0) + 1)
    expect(counts.size).toBeGreaterThan(5)
    for (const [eco, n] of counts) {
      const got = expectOk(await list(`ecosystem_id=${eco}&limit=1024`)).schemas
      expect(got.length).toBe(n)
      expect(ids(got)).toEqual(ids(desc(model(LAST).filter((s) => s.ecosystem_id === eco))))
    }
    expect(expectOk(await list('ecosystem_id=9999')).schemas).toEqual([])
  })

  it.each(['ecosystem_id=0', 'ecosystem_id=abc', 'ecosystem_id=-1'])('400 for %s', async (q) => {
    await bad(q)
  })

  it('archived=true keeps schemas 17 (from 262) and 25 (from 824), false the others', async () => {
    expect(expectOk(await list('archived=true', 261)).schemas).toEqual([])
    expect(ids(expectOk(await list('archived=true', 262)).schemas)).toEqual(['17'])
    expect(ids(expectOk(await list('archived=true', 824)).schemas)).toEqual(['25', '17'])
    expect(expectOk(await list('archived=false&limit=1024')).schemas.length).toBe(86)
    expect(expectOk(await list('limit=1024')).schemas.length).toBe(88)
  })

  it('archived accepts true and false only', async () => {
    await bad('archived=1')
    expectProblem(await list('archived=TRUE'), 400)
  })

  const enums: [string, string][] = [
    ['issuer_onboarding_mode', 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'],
    ['verifier_onboarding_mode', 'VERIFIER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'],
    ['holder_onboarding_mode', 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'],
    ['subject_kind', 'SUBJECT_KIND_PERSON'],
    ['presentation_mode', 'PRESENTATION_MODE_ON_APPROVAL'],
    ['credential_format', 'CREDENTIAL_FORMAT_SD_JWT'],
    ['credential_anchoring', 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'],
  ]

  it.each(enums)('%s=%s keeps exactly the schemas with that value', async (field, value) => {
    const want = desc(model(LAST).filter((s) => s[field] === value))
    expect(want.length).toBeGreaterThan(0)
    expect(ids(expectOk(await list(`${field}=${value}&limit=1024`)).schemas)).toEqual(ids(want))
  })

  it.each(
    enums
  )('%s: an unknown name, a numeric code and a name of another enum are 400 (L2425-2431, Q4)', async (field, value) => {
    await bad(`${field}=NOPE`)
    expectProblem(await list(`${field}=1`), 400)
    expectProblem(await list(`${field}=${value.toLowerCase()}`), 400)
    expectProblem(await list(`${field}=COIN`), 400)
  })

  it('every value of every enum filter agrees with the model', async () => {
    for (const field of [
      'issuer_onboarding_mode',
      'verifier_onboarding_mode',
      'holder_onboarding_mode',
      'subject_kind',
      'presentation_mode',
      'credential_format',
      'credential_anchoring',
    ]) {
      for (const value of new Set(model(LAST).map((s) => s[field]))) {
        expect(ids(expectOk(await list(`${field}=${value}&limit=1024`)).schemas)).toEqual(
          ids(desc(model(LAST).filter((s) => s[field] === value)))
        )
      }
    }
  })

  it('verifier_credential_schema_id: schemas whose list holds the id (none in the recording), 400 for a non-id', async () => {
    expect(expectOk(await list('verifier_credential_schema_id=5')).schemas).toEqual([])
    await bad('verifier_credential_schema_id=abc')
    expectProblem(await list('verifier_credential_schema_id=0'), 400)
  })

  it('json_schema_digest_sri: compared exactly, percent-encoded', async () => {
    const d = model(LAST)[10].json_schema_digest_sri as string
    const want = desc(model(LAST).filter((s) => s.json_schema_digest_sri === d))
    expect(want.length).toBeGreaterThan(0)
    expect(ids(expectOk(await list(`json_schema_digest_sri=${enc(d)}`)).schemas)).toEqual(ids(want))
    const other = `${d.slice(0, -1)}${d.endsWith('A') ? 'B' : 'A'}`
    expect(expectOk(await list(`json_schema_digest_sri=${enc(other)}`)).schemas).toEqual([])
  })

  it.each([
    ['without the prefix', 'AAAA'],
    ['another algorithm', `sha512-${'A'.repeat(64)}`],
    ['too short', `sha384-${'A'.repeat(63)}`],
    ['too long', `sha384-${'A'.repeat(65)}`],
    ['not base64', `sha384-${'!'.repeat(64)}`],
    ['empty', ''],
  ])('A29: 400 for a digest that is not sha384- plus 64 base64 characters: %s', async (_name, value) => {
    await bad(`json_schema_digest_sri=${enc(value)}`)
  })

  it('ecs_kind: a schema that is none of the essential ones has none; an unknown kind is 400', async () => {
    for (const kind of ['SERVICE', 'ORGANIZATION', 'PERSONA', 'USER_AGENT', 'BADGE']) {
      expect(expectOk(await list(`ecs_kind=${kind}`)).schemas).toEqual([])
    }
    await bad('ecs_kind=NOPE')
    expectProblem(await list('ecs_kind=service'), 400)
    expectProblem(await list('ecs_kind=1'), 400)
  })

  it('modified_after is strictly after the modified of the schema', async () => {
    const s = model(LAST)[0] as any
    expect(ids(expectOk(await list(`modified_after=${enc(s.modified)}&limit=1024`)).schemas)).not.toContain(s.id)
    const t = `${new Date(Number(parseNs(s.modified) / 1_000_000n) - 1).toISOString().slice(0, 23)}Z`
    expect(ids(expectOk(await list(`modified_after=${enc(t)}&limit=1024`)).schemas)).toContain(s.id)
    expect(expectOk(await list('modified_after=2100-01-01T00:00:00Z')).schemas).toEqual([])
  })

  it.each([
    'modified_after=2026-12-15T19:31:41+01:00',
    'modified_after=2026-12-15',
    'modified_after=abc',
  ])('400 for %s', async (q) => {
    await bad(q)
  })

  it('filters combine with AND', async () => {
    const want = desc(model(LAST).filter((s) => s.ecosystem_id === '6' && s.archived === false))
    expect(ids(expectOk(await list('ecosystem_id=6&archived=false&limit=1024')).schemas)).toEqual(ids(want))
    expect(expectOk(await list('ecosystem_id=6&archived=true')).schemas).toEqual([])
  })
})

describe('CS-QRY-2 parameters of later milestones answer 400 (Q19, A11)', () => {
  it.each([
    'participant_corporation_id=1',
    'min_accreditations=1',
    'max_accreditations_issuer=1',
    'min_participations=1',
    'max_participations_holder=1',
    'min_tu=1',
    'max_tu=1',
    'min_issued=1',
    'max_verified=1',
    'min_ecosystem_slash_events=1',
  ])('%s', async (q) => {
    expectOk(await list())
    const res = await list(q)
    expectProblem(res, 400)
    expect(res.json.detail).toMatch(notAvailable(q.split('=')[0]))
  })
})

describe('CS-QRY-2 At-Block-Height (Q1, Q5)', () => {
  it.each([
    141, 142, 143, 241, 261, 262, 263, 817, 818, 822, 823, 824, 918, 919, 961,
  ])('the list at %i is the model of that height', async (h) => {
    const got = expectOk(await list('limit=1024', h))
    expect(got.block_height).toBe(String(h))
    const want = desc(model(h))
    expect(ids(got.schemas)).toEqual(ids(want))
    for (const [i, s] of got.schemas.entries()) csEqual(s, want[i])
  })

  it('an empty list before the first schema (141) is 200', async () => {
    expectOk(await list('', 142))
    expect(expectOk(await list('', 141)).schemas).toEqual([])
  })

  it('400 above the last block', async () => {
    expectProblem(await list('', LAST + 1), 400)
    expectProblem(await get(fx.api, '/v5/credential-schema/list', at(0)), 400)
  })
})
