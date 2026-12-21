// The evaluator over the in-memory world of the spec suite: reads made once, past-block behaviour, library forms

import { createResolver, credentialsOf, resolve } from '../../../../src/resolver/eval'
import type { StateReader } from '../../../../src/resolver/eval/types'
import { contextOf, readerOf } from '../../../helper/m8_seams'
import type { EvalPoint } from '../../../spec/m8/_contract'
import { baseline, cr, DID, ev, mkEvaluation, point, resultOf, withProbe } from '../../../spec/m8/_world'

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
