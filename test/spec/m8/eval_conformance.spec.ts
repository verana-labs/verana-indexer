// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// TR-3 (verifiable-trust-spec#94): the credential conforms to the json_schema of its CredentialSchema entry. A check of
// the credential's own evaluation, after check 3, with its own failure code.

import { jsonSchemaDigestSri } from '../../../src/modules/cs/json_schema'
import { clearConformanceCache, conformanceStats } from '../../../src/resolver/eval/conformance'
import { ECS_DIGESTS } from '../m3a/_jcs'
import { resolvedNames, type State } from './_contract'
import { badClaims, goodClaims, KINDS, schemaText, setClaims, useEcs } from './_ecs'
import { failureOf, resolved } from './_expect'
import { baseline, cr, DID, point, resultOf, sch, vtj, withProbe } from './_world'

jest.setTimeout(60_000)

const probe = async (s: State, did = DID.c): Promise<any> => resultOf(await resolved(point(s), { did }), 'p')
const NONCONFORMANT = { rule: 'TR-3', code: 'CREDENTIAL_NOT_CONFORMANT' }

// The probe `p` is a credential of schema 3 that C presents; schema 3 is set to the essential schema of `kind`
function probeOf(kind: (typeof KINDS)[number], claims: Record<string, unknown>): State {
  const s = withProbe()
  useEcs(s, '3', kind)
  setClaims(s, 'p', claims)
  return s
}

describe('the files and the claims of this test', () => {
  it.each(KINDS)('%s: the reference digest is that of the file', (kind) => {
    expect(jsonSchemaDigestSri(schemaText(kind))).toBe(ECS_DIGESTS[kind])
  })
})

describe('check 3: a credential conforms to the json_schema of its schema', () => {
  it.each(KINDS)('%s: a conforming credential passes all the checks', async (kind) => {
    const p = await probe(probeOf(kind, goodClaims(kind)))
    expect(p).toMatchObject({ trusted: true, failure: null, schemaId: '3', ecsKind: kind })
  })

  it.each(
    KINDS
  )('%s: a credential that lacks a required member fails CREDENTIAL_NOT_CONFORMANT (TR-3)', async (kind) => {
    const p = await probe(probeOf(kind, badClaims(kind)))
    expect(failureOf(p)).toEqual(NONCONFORMANT)
    expect(p).toMatchObject({ trusted: false, schemaId: '3', ecsKind: kind })
  })

  it('a member of the wrong type and a bad pattern fail', async () => {
    const wrong = [
      { ...goodClaims('SERVICE'), minimumAgeRequired: 'zero' },
      { ...goodClaims('ORGANIZATION'), registrationAuthorityId: 'XX1' },
    ]
    for (const claims of wrong) {
      const kind = 'registrationAuthorityId' in claims ? 'ORGANIZATION' : 'SERVICE'
      expect(failureOf(await probe(probeOf(kind, claims)))).toEqual(NONCONFORMANT)
    }
  })

  it('format is not checked (L5821): a member that breaks the format its schema names still conforms', async () => {
    const s = withProbe()
    sch(s, '3').jsonSchema =
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"credentialSubject":{"type":"object","properties":{"logoUri":{"type":"string","format":"uri"},"at":{"type":"string","format":"date-time"}}}}}'
    setClaims(s, 'p', { name: 'Probe', logoUri: 'not a uri', at: 'tomorrow' })
    expect(await probe(s)).toMatchObject({ trusted: true, failure: null })
  })

  it('JSON Schema 2020-12 only ([TR-3], L5823): any $schema but exactly the 2020-12 one, or none, validates no credential', async () => {
    const body = '"type":"object","properties":{"credentialSubject":{"type":"object"}}'
    const s = withProbe()
    sch(s, '3').jsonSchema = `{"$schema":"https://json-schema.org/draft/2020-12/schema",${body}}`
    expect((await probe(s)).failure).toBeNull()
    for (const head of [
      '"$schema":"http://json-schema.org/draft/2020-12/schema",',
      '"$schema":"http://json-schema.org/draft/2020-12/schema#",',
      '"$schema":"https://json-schema.org/draft/2020-12/schema#",',
      '"$schema":"http://json-schema.org/draft-07/schema#",',
      '"$schema":"http://json-schema.org/draft-04/schema#",',
      '"$schema":"http://json-schema.org/draft-06/schema#",',
      '"$schema":"https://json-schema.org/draft/2019-09/schema",',
      '',
    ]) {
      const s = withProbe()
      sch(s, '3').jsonSchema = `{${head}${body}}`
      expect(failureOf(await probe(s))).toEqual(NONCONFORMANT)
    }
  })

  it('an organization credential without evidenceBasis, valid under the schema before the pin, now fails', async () => {
    const { evidenceBasis: _drop, ...old } = goodClaims('ORGANIZATION')
    expect(failureOf(await probe(probeOf('ORGANIZATION', old)))).toEqual(NONCONFORMANT)
  })

  it('a credential whose document is not known fails', async () => {
    const s = withProbe()
    cr(s, 'p').document = null
    expect(failureOf(await probe(s))).toEqual(NONCONFORMANT)
  })

  it('a schema that is not a valid JSON Schema accepts no credential', async () => {
    for (const text of [
      'not json',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":7}',
      '{"$ref":"https://x.test/s.json"}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"a":{"pattern":"^(?=x)x$"}}}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"a":{"pattern":"^(a)\\\\1$"}}}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","definitions":{"a":{"type":"object"}},"$ref":"#/definitions/a"}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","multipleOf":0.5}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"a":{"$id":"a.json"}}}',
      '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"a":{"pattern":"^\\\\p{L}+$"}}}',
    ]) {
      const s = withProbe()
      sch(s, '3').jsonSchema = text
      expect(failureOf(await probe(s))).toEqual(NONCONFORMANT)
    }
  })
})

describe('conformance within check 3, in the order of the checks', () => {
  const nonconformant = (): State => probeOf('PERSONA', badClaims('PERSONA'))

  it('check 3 first: a schema that is not public, or a record that does not resolve, is reported before it', async () => {
    const a = nonconformant()
    sch(a, '3').presentationMode = 'PRESENTATION_MODE_ON_REQUEST'
    expect(failureOf(await probe(a))).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SCHEMA_NOT_PUBLIC' })
    const b = nonconformant()
    vtj(b, '3').resolves = false
    expect(failureOf(await probe(b))).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
  })

  it('check 4 after: a VTJSC signed by another DID is reported after it', async () => {
    const s = nonconformant()
    vtj(s, '3').signerDid = DID.a
    expect(failureOf(await probe(s))).toEqual(NONCONFORMANT)
  })

  it('check 2 first: an invalid signature is reported before it', async () => {
    const s = nonconformant()
    cr(s, 'p').proof.ok = false
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-2', code: 'SIGNATURE_INVALID' })
  })

  it('a later failing check is not reported: the digest revoked behind it', async () => {
    const s = nonconformant()
    s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'p').digests?.sha384)
    expect(failureOf(await probe(s))).toEqual(NONCONFORMANT)
  })
})

describe('a credential that fails check 3b is still classified and counted, and its names are not returned', () => {
  const WORLD = (): State => {
    const s = baseline()
    useEcs(s, '1', 'SERVICE')
    useEcs(s, '2', 'ORGANIZATION')
    setClaims(s, 'sc-a', goodClaims('SERVICE'))
    setClaims(s, 'sc-b', { ...goodClaims('SERVICE'), name: 'Beta Service' })
    setClaims(s, 'oc-a', goodClaims('ORGANIZATION'))
    return s
  }
  const names = async (s: State, vsId = '2') => resolvedNames(point(s), vsId)

  it('the conforming world is trusted, with names', async () => {
    const s = WORLD()
    expect((await resolved(point(s), { did: DID.a })).trusted).toBe(true)
    expect(await names(s)).toMatchObject({
      service_name: 'Alpha Service',
      controller_name: 'Alpha Org Ltd',
      controller_kind: 'ORGANIZATION',
      trusted: true,
    })
  })

  it.each([
    ['sc-a', 'SERVICE'],
    ['oc-a', 'ORGANIZATION'],
  ] as const)('%s nonconformant: not trusted, names null, the credential classified %s', async (key, kind) => {
    const s = WORLD()
    setClaims(s, key, badClaims(kind))
    const r = await resolved(point(s), { did: DID.a })
    expect(r.trusted).toBe(false)
    expect(resultOf(r, key)).toMatchObject({ ecsKind: kind, trusted: false, failure: NONCONFORMANT })
    expect(await names(s)).toMatchObject({
      service_name: null,
      controller_name: null,
      controller_kind: null,
    })
  })

  it('the count is unchanged: a nonconformant Service credential next to a conforming one is NOT_UNIQUE', async () => {
    const s = WORLD()
    const extra = structuredClone(cr(s, 'sc-a'))
    extra.key = 'sc-a2'
    extra.id = 'https://creds.test/sc-a2.json'
    extra.digests = { sha384: 'sha384:sc-a2', sha512: 'sha512:sc-a2' }
    extra.claims = badClaims('SERVICE')
    extra.document = undefined
    const a = s.evaluations.find((e) => e.did === DID.a)
    a?.credentials.push(extra)
    a?.presentations[0]?.credentialKeys.push('sc-a2')
    const r = await resolved(point(s), { did: DID.a })
    expect(failureOf(r)).toEqual({ rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_NOT_UNIQUE' })
    expect(resultOf(r, 'sc-a2')).toMatchObject({ ecsKind: 'SERVICE', failure: NONCONFORMANT })
  })

  it('a Service credential that does not conform is the credential d relies on, not a missing one', async () => {
    const s = WORLD()
    setClaims(s, 'sc-a', badClaims('SERVICE'))
    const r = await resolved(point(s), { did: DID.a })
    expect(failureOf(r)?.code).not.toBe('SERVICE_CREDENTIAL_MISSING')
  })
})

describe('compiled validators are cached by schema digest', () => {
  it('the schema is compiled once however many credentials and requests use it', async () => {
    clearConformanceCache()
    const s = withProbe()
    useEcs(s, '3', 'PERSONA')
    setClaims(s, 'p', goodClaims('PERSONA'))
    await probe(s)
    const first = { ...conformanceStats }
    setClaims(s, 'p', { ...goodClaims('PERSONA'), another: 1 })
    await probe(s)
    setClaims(s, 'p', { ...goodClaims('PERSONA'), another: 2 })
    await probe(s)
    expect(first.compiled).toBeGreaterThanOrEqual(1)
    expect(conformanceStats.compiled).toBe(first.compiled)
    expect(conformanceStats.hits).toBeGreaterThan(first.hits)
  })
})
