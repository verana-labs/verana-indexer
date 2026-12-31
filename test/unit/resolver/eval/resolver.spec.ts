// The evaluator over the in-memory world of the spec suite: reads made once, past-block behaviour, library forms

import { createResolver, credentialsOf, resolve } from '../../../../src/resolver/eval'
import type { StateReader } from '../../../../src/resolver/eval/types'
import { contextOf, readerOf } from '../../../helper/m8_seams'
import type { EvalPoint } from '../../../spec/m8/_contract'
import { baseline, cr, DID, ev, mkEvaluation, point, resultOf, vtj, withProbe } from '../../../spec/m8/_world'

const setup = (p: EvalPoint) => ({ reader: readerOf(p), ctx: contextOf(p) })

function counting(reader: StateReader): { reader: StateReader; calls: Map<string, number> } {
  const calls = new Map<string, number>()
  const wrapped = new Proxy(reader, {
    get(target, name: string) {
      const fn = (target as unknown as Record<string, (...a: unknown[]) => unknown>)[name]
      return (...args: unknown[]) => {
        const k = `${name}:${JSON.stringify(args)}`
        calls.set(k, (calls.get(k) ?? 0) + 1)
        return fn.apply(target, args)
      }
    },
  })
  return { reader: wrapped, calls }
}

describe('Resolver', () => {
  it('reads each input once however many results use it', async () => {
    const { reader, calls } = counting(readerOf(point(baseline())))
    const r = createResolver(reader, contextOf(point(baseline())))
    await r.resolve({ did: DID.a, evidence: true })
    await r.resolve({ did: DID.b, evidence: true })
    await r.namesOf('2')
    await r.trustedOf('3')
    expect([...calls.values()].every((n) => n === 1)).toBe(true)
  })

  it('an identifier no entry ever held is not found', async () => {
    const { reader, ctx } = setup(point(baseline()))
    expect(await resolve(reader, ctx, { did: 'did:web:nobody.test' })).toEqual({ kind: 'not_found' })
  })

  it('credentialsOf marks the identity credential of the issuer with presentedBy', async () => {
    const { reader, ctx } = setup(point(baseline()))
    const out = await credentialsOf(reader, ctx, DID.b, '3')
    expect(out.map((c) => [c.id, c.presentedBy ?? null, c.trusted])).toEqual([
      ['https://creds.test/sc-b.json', null, true],
      ['https://creds.test/oc-a.json', DID.a, true],
    ])
  })

  it('a proof that could not be checked fails SIGNATURE_INVALID while the signer document is in force', async () => {
    const s = withProbe()
    cr(s, 'p').proof = { ok: null, verificationMethod: null, key: null }
    const { reader, ctx } = setup(point(s))
    const out = await credentialsOf(reader, ctx, DID.c, '4')
    expect(out.find((c) => c.id === 'https://creds.test/p.json')?.failure?.code).toBe('SIGNATURE_INVALID')
  })

  it('a credential with two proofs fails check 2 once either key is no longer listed (L5934)', async () => {
    const listed = { verificationMethod: `${DID.b}#k1`, key: `${DID.b}#k1` }
    const removed = { verificationMethod: `${DID.b}#k2`, key: `${DID.b}#k2` }
    const run = async (keys: (typeof listed)[]) => {
      const s = withProbe()
      cr(s, 'p').proof = { ok: true, ...listed, keys } as never
      const { reader, ctx } = setup(point(s))
      const out = await credentialsOf(reader, ctx, DID.c, '4')
      return out.find((c) => c.id === 'https://creds.test/p.json')?.failure?.code ?? null
    }
    expect(await run([listed])).toBeNull()
    expect(await run([listed, removed])).toBe('SIGNATURE_INVALID')
  })

  it('an entry whose identifier is not a DID has no names and is not trusted', async () => {
    const s = baseline()
    s.services[0].vids[0].vid = 'urn:uuid:1'
    const { reader, ctx } = setup(point(s))
    const r = createResolver(reader, ctx)
    expect(await r.namesOf('1')).toEqual({
      service_name: null,
      controller_name: null,
      controller_kind: null,
      trusted: null,
    })
    expect(await r.trustedOf('1')).toBe(false)
  })

  it('did:web:a/b is no DID for the evaluator either, as for the fetcher (L5847)', async () => {
    const s = baseline()
    s.services[0].vids[0].vid = 'did:web:a/b'
    const { reader, ctx } = setup(point(s))
    const out = await resolve(reader, ctx, { did: 'did:web:a/b' })
    expect(out.kind === 'ok' && out.body.failure).toMatchObject({ code: 'NOT_A_DID' })
  })

  it('a DID with no stored evaluation has no fetch error, a stored evaluation keeps its own (L5969)', async () => {
    const s = baseline()
    s.services[0].vids[0].vid = 'did:example:abc'
    const { reader, ctx } = setup(point(s))
    const out = await resolve(reader, ctx, { did: 'did:example:abc', evidence: true })
    const evidence = out.kind === 'ok' ? (out.body.evidence as Record<string, unknown>) : {}
    expect(evidence).toMatchObject({ didDocumentFetchedAtBlock: null, didDocumentError: null })

    const stored = baseline()
    stored.services[0].vids[0].vid = 'did:example:abc'
    stored.evaluations.push({
      ...mkEvaluation('did:example:abc', []),
      didDocumentFetchedAtBlock: null,
      didDocumentError: 'UNREACHABLE',
      keys: [],
    })
    const again = setup(point(stored))
    const kept = await resolve(again.reader, again.ctx, { did: 'did:example:abc', evidence: true })
    expect(kept.kind === 'ok' && (kept.body.evidence as { didDocumentError: string }).didDocumentError).toBe(
      'UNREACHABLE'
    )
  })

  it('credential claims and services are returned only on request', async () => {
    const s = baseline()
    ev(s, DID.a).services.push({ id: `${DID.a}#web`, type: 'WebService', serviceEndpoint: 'https://a.test' })
    const { reader, ctx } = setup(point(s))
    const plain = await resolve(reader, ctx, { did: DID.a })
    const full = await resolve(reader, ctx, { did: DID.a, credentialClaims: true, services: true })
    const body = (o: Awaited<ReturnType<typeof resolve>>) => (o.kind === 'ok' ? o.body : {})
    expect(body(plain).services).toBeUndefined()
    expect(body(full).services).toHaveLength(1)
    expect(resultOf(body(full), 'sc-a').claims).toEqual({ name: 'Alpha Service' })
    expect(resultOf(body(plain), 'sc-a').claims).toBeUndefined()
  })
})

// L5799: valid dates are compared as instants at full precision; one before the year 0001 or after the year 9999 is
// returned, and enters `expiresAtTime`, as the first instant of 0001 or the last of 9999
interface Probed {
  trusted: boolean
  failure: { code: string } | null
  expiresAtTime: string | null
  evidence: { validFrom: string | null; validUntil: string | null }
}

describe('dates outside the years 0001 to 9999 (L5799)', () => {
  const secs = (n: string): bigint => BigInt(n) * BigInt(1_000_000_000)
  const YEAR_12026 = secs('317336745600')
  const YEAR_MINUS_4 = secs('-62293536000')
  const FIRST = '0001-01-01T00:00:00Z'
  const LAST = '9999-12-31T23:59:59.999999999Z'

  async function probeWith(dates: { validFrom?: bigint; validUntil?: bigint }, request = {}): Promise<Probed> {
    const world = withProbe()
    const { reader, ctx } = setup(point(world))
    const probe = cr(world, 'p')
    const wrapped: StateReader = {
      ...reader,
      material: async (did) => {
        const m = await reader.material(did)
        return m && { ...m, credentials: m.credentials.map((c) => (c.id === probe.id ? { ...c, ...dates } : c)) }
      },
    }
    const out = await resolve(wrapped, ctx, { did: DID.c, ...request })
    if (out.kind !== 'ok') throw new Error(out.kind)
    return resultOf(out.body, 'p') as Probed
  }

  it('a validUntil after 9999 is after T: the credential passes, and its end is the last instant of 9999', async () => {
    const p = await probeWith({ validUntil: YEAR_12026 }, { evidence: true })
    expect(p).toMatchObject({ trusted: true, failure: null, expiresAtTime: LAST })
    expect(p.evidence.validUntil).toBe(LAST)
  })

  it('a validFrom before 0001 is returned as the first instant of 0001, and is long past', async () => {
    const p = await probeWith({ validFrom: YEAR_MINUS_4 }, { evidence: true })
    expect(p).toMatchObject({ trusted: true, failure: null })
    expect(p.evidence.validFrom).toBe(FIRST)
  })

  it('a validUntil before 0001 has ended: CREDENTIAL_EXPIRED, with the first instant of 0001 as its end', async () => {
    const p = await probeWith({ validUntil: YEAR_MINUS_4 }, { evidence: true })
    expect(p).toMatchObject({ trusted: false, failure: { code: 'CREDENTIAL_EXPIRED' }, expiresAtTime: FIRST })
    expect(p.evidence.validUntil).toBe(FIRST)
  })

  it('a date inside the range keeps its full precision', async () => {
    const at = BigInt('1771000000123456789')
    const p = await probeWith(
      { validUntil: at + BigInt(86400) * BigInt(1_000_000_000) * BigInt(365) },
      { evidence: true }
    )
    expect(p.evidence.validUntil).toMatch(/\.[0-9]{9}Z$/)
  })
})

describe('the kept result of check 3', () => {
  const REQUIRES_MORE = JSON.stringify({
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    required: ['absent'],
  })

  // the failure of the probe and its own failure, with the result kept for it under the `json_schema` of its schema
  async function failures(kept: boolean | null, jsonSchema?: string) {
    const world = withProbe()
    const { reader, ctx } = setup(point(world))
    const probe = (await reader.material(DID.c))?.credentials.find((c) => c.id === cr(world, 'p').id)
    const wrapped: StateReader = {
      ...reader,
      jsonSchema: async (id) => (id === '3' && jsonSchema !== undefined ? jsonSchema : reader.jsonSchema(id)),
      conformance: async (key, text) => (key === probe?.key && text === (await wrapped.jsonSchema('3')) ? kept : null),
    }
    const out = await resolve(wrapped, ctx, { did: DID.c, evidence: true })
    if (out.kind !== 'ok') throw new Error(out.kind)
    const p = resultOf(out.body, 'p') as unknown as Record<'failure' | 'ownFailure', { code: string } | null>
    return [p.failure?.code ?? null, p.ownFailure?.code ?? null]
  }
  const NOT_CONFORMANT = ['CREDENTIAL_NOT_CONFORMANT', 'CREDENTIAL_NOT_CONFORMANT']

  it('is the result, and the check is not made again', async () => {
    expect(await failures(false)).toEqual(NOT_CONFORMANT)
    expect(await failures(true, REQUIRES_MORE)).toEqual([null, null])
  })

  it('none kept: the check is made', async () => {
    expect(await failures(null)).toEqual([null, null])
    expect(await failures(null, REQUIRES_MORE)).toEqual(NOT_CONFORMANT)
  })
})

// L5970: the schema a record names for a credential is the one it names at H when it is the one stored with the
// credential, and none otherwise; credentialsOf follows
describe('the schema of a credential and its stored schema (L5970)', () => {
  const failureOf = async (s: ReturnType<typeof withProbe>) => {
    const { reader, ctx } = setup(point(s))
    const out = await credentialsOf(reader, ctx, DID.c, '4')
    return out.find((c) => c.id === 'https://creds.test/p.json')
  }

  it('the record names the stored schema: the credential is read under it', async () => {
    const s = withProbe()
    cr(s, 'p').vtjscSchemaId = '3'
    expect(await failureOf(s)).toMatchObject({ schemaId: '3', trusted: true })
  })

  it('the record names another schema than the stored one: SCHEMA_NOT_RESOLVED, no schema, not read under the other', async () => {
    const s = withProbe()
    cr(s, 'p').vtjscSchemaId = '2'
    expect(await failureOf(s)).toMatchObject({
      schemaId: null,
      trusted: false,
      failure: { code: 'SCHEMA_NOT_RESOLVED' },
    })
  })

  it('nothing stored for the credential: SCHEMA_NOT_RESOLVED', async () => {
    const s = withProbe()
    cr(s, 'p').vtjscSchemaId = null
    expect(await failureOf(s)).toMatchObject({ schemaId: null, failure: { code: 'SCHEMA_NOT_RESOLVED' } })
  })

  it('a record that names a schema that did not exist at its fetch names none', async () => {
    const s = withProbe()
    vtj(s, '3').vprSchemaId = null
    expect(await failureOf(s)).toMatchObject({ schemaId: null, failure: { code: 'SCHEMA_NOT_RESOLVED' } })
  })
})
