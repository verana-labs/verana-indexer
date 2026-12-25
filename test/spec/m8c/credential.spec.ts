// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// credential_passes_trust_resolution: the credential results of Resolve of the entity for its own entry
import { type CredentialsOfResult, credentialsOf, type State, startWorldApi } from '../m8/_contract'
import { anchoring, cr, DID, ev, HEAD, mkCred, point, single, snapshot, T, timeline, VPR } from '../m8/_world'
import { authorization, body, matrixWorld, PRESENTING, resource } from './_kit'
import { authorize } from './_oracle'

jest.setTimeout(120_000)

const m = matrixWorld()
const CRED = m.schemaIds[1]
const ask = async (state: State, entity = DID.c, over: Record<string, unknown> = {}) => {
  const api = await startWorldApi(single(state), `trqp_cred_${Math.random().toString(36).slice(2, 8)}`)
  try {
    return (await authorization(api, body({ entity_id: entity, action: 'verify', resource: resource(CRED), ...over })))
      .json
  } finally {
    await api.close()
  }
}
const fresh = (): State => structuredClone(m.state)

describe('the credential results the condition reads', () => {
  it('the entity presents a persona credential of its own: schema 3, trusted, no presentedBy', async () => {
    const r = await credentialsOf(point(fresh()), DID.c, '4')
    const p = r.find((x) => x.schemaId === '3')
    expect(p).toMatchObject({ trusted: true })
    expect(p).not.toHaveProperty('presentedBy')
  })

  it('under VS-REQ-4 the issuer identity credential comes back with presentedBy and is not one the entity presents', async () => {
    const r = await credentialsOf(point(fresh()), DID.b, '3')
    const viaA = r.filter((x: CredentialsOfResult) => x.presentedBy === DID.a)
    expect(viaA.length).toBeGreaterThan(0)
  })
})

describe('the condition over HTTP', () => {
  it('a trusted own credential of a schema in the list passes', async () => {
    const r = await ask(fresh())
    expect(r.authorized).toBe(true)
    expect(r.verana.credential_schema_id).toBe('3')
    expect(r.authorized).toBe(
      authorize(
        fresh(),
        VPR,
        HEAD,
        body({ entity_id: DID.c, action: 'verify', resource: resource(CRED) }) as any,
        PRESENTING
      ).authorized
    )
  })

  it('a credential presented by the issuer of the entity (presentedBy) does not count, whatever its schema', async () => {
    const s = fresh()
    s.schemas.find((x) => x.id === CRED)?.verifierCredentialSchemaIds.splice(0, 1, '2')
    const r = await ask(s, DID.b)
    expect(r.authorized).toBe(false)
    expect(r.verana.credential_schema_id).toBeNull()
  })

  it('a schema outside the list does not count', async () => {
    const s = fresh()
    const sc = s.schemas.find((x) => x.id === CRED)
    if (sc) sc.verifierCredentialSchemaIds = ['4']
    expect((await ask(s)).authorized).toBe(false)
  })

  it('a credential whose check fails is not trusted and does not count', async () => {
    const s = fresh()
    cr(s, 'p').proof.ok = false
    expect((await ask(s)).authorized).toBe(false)
  })

  it('a credential whose issuer does not resolve as a verifiable service (check 11) does not count', async () => {
    const s = fresh()
    s.services = s.services.filter((v) => v.id !== '3')
    expect((await ask(s)).authorized).toBe(false)
  })

  it('an undetermined trust (ANCHORING_UNKNOWN) is not true', async () => {
    const s = fresh()
    s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'p').digests?.sha384)
    s.historyComplete = false
    expect((await ask(s)).authorized).toBe(false)
  })

  it('the DID-level trust of the entity is not required: a missing Service credential leaves the condition true', async () => {
    const s = fresh()
    const c = ev(s, DID.c)
    c.credentials = c.credentials.filter((x) => x.key !== 'sc-c')
    expect((await ask(s)).authorized).toBe(true)
  })

  it('an entity with no evaluation in force has no credentials: false, never an error', async () => {
    const s = fresh()
    s.evaluations = s.evaluations.filter((e) => e.did !== DID.c)
    const r = await ask(s)
    expect(r.authorized).toBe(false)
    expect(r.verana.credential_schema_id).toBeNull()
  })

  it('with several passing credentials the lowest schema id is reported', async () => {
    const s = fresh()
    const sc = s.schemas.find((x) => x.id === CRED)
    if (sc) sc.verifierCredentialSchemaIds = ['4', '3']
    const q = mkCred({ key: 'q', issuer: DID.b, subject: DID.c, schema: '4', claims: { note: 'second' } })
    const c = ev(s, DID.c)
    c.credentials.push(q)
    c.presentations.push({
      serviceId: `${DID.c}#vpr-schemas-4-vtc-vp`,
      endpoint: 'https://c.test/vp/4.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: ['q'],
    })
    s.anchorings.push(anchoring(q, '3', '4', 11, null))
    const r = await ask(s)
    expect(r.authorized).toBe(true)
    expect(r.verana.credential_schema_id).toBe('3')
  })

  it('a request at a past block reads the evaluations in force there, not the head', async () => {
    const before = fresh()
    const broken = fresh()
    cr(broken, 'p').proof.ok = false
    const api = await startWorldApi(
      timeline([snapshot(70, before), snapshot(HEAD, broken)], { head: HEAD, firstHeight: 60 }),
      'trqp_cred_past'
    )
    try {
      const req = body({ entity_id: DID.c, action: 'verify', resource: resource(CRED) })
      expect((await authorization(api, req, { 'At-Block-Height': '75' })).json.authorized).toBe(true)
      expect((await authorization(api, req)).json.authorized).toBe(false)
      expect((await authorization(api, { ...req, context: { time: T(75) } })).json.authorized).toBe(true)
    } finally {
      await api.close()
    }
  })
})
