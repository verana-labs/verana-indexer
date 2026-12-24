import { describe, expect, test } from '@jest/globals'
import { serialize } from '../../../../src/api/framework/envelope'
import { trustDataOf } from '../../../../src/api/verifiable-trust/envelope'
import { createResolver } from '../../../../src/resolver/eval'
import { contextOf, readerOf } from '../../../helper/m8_seams'
import { baseline, cr, DID, ev, point } from '../../../spec/m8/_world'

const resolver = () => {
  const p = point(baseline())
  return createResolver(readerOf(p), contextOf(p))
}
const all = new Set(['identity', 'reasons', 'services', 'evidence'] as const)

describe('trust_data envelope', () => {
  test('core fields only', async () => {
    const data = await trustDataOf(resolver(), '2', { full: false, sections: new Set(), serviceTypes: null })
    expect(Object.keys(data ?? {}).sort()).toEqual([
      'corporationId',
      'did',
      'evaluatedAtBlock',
      'evaluatedAtTime',
      'expiresAtTime',
      'failure',
      'trusted',
      'vsId',
    ])
    expect(data).toMatchObject({ vsId: '2', corporationId: '2', trusted: true, failure: null })
  })

  test('full adds the credentials; the sections add their members', async () => {
    const data = await trustDataOf(resolver(), '2', { full: true, sections: all, serviceTypes: null })
    expect(Array.isArray(data?.credentials)).toBe(true)
    const identity = data?.identity as Record<string, { id: string } | null>
    expect(identity.service?.id).toBe('https://creds.test/sc-a.json')
    expect(identity.controller?.id).toBe('https://creds.test/oc-a.json')
    expect(data?.reasons).toEqual({ credentials: [] })
    expect(data?.presentations).toBeDefined()
    expect(data?.evidence).toBeDefined()
  })

  test('the controller credential is the one of the issuer even when the DID presents it too', async () => {
    const state = baseline()
    const b = ev(state, DID.b)
    b.credentials.push(structuredClone(cr(state, 'oc-a')))
    b.presentations.push({
      serviceId: `${DID.b}#vpr-schemas-2-vtc-vp`,
      endpoint: 'https://b.test/vp/2.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: ['oc-a'],
    })
    const p = point(state)
    const data = await trustDataOf(createResolver(readerOf(p), contextOf(p)), '3', {
      full: true,
      sections: new Set(['identity']),
      serviceTypes: null,
    })
    const identity = data?.identity as Record<string, { id: string; presentedBy?: string; trusted: boolean } | null>
    expect(identity.controller).toMatchObject({ id: 'https://creds.test/oc-a.json', presentedBy: DID.a, trusted: true })
  })

  test('services are narrowed by type, presentations are not', async () => {
    const none = await trustDataOf(resolver(), '2', {
      full: false,
      sections: new Set(['services']),
      serviceTypes: ['X'],
    })
    expect(none?.services).toEqual([])
    expect((none?.presentations as unknown[]).length).toBeGreaterThan(0)
  })

  test('an entry that does not exist has no envelope', async () => {
    expect(await trustDataOf(resolver(), '99', { full: false, sections: new Set(), serviceTypes: null })).toBeNull()
  })

  test('the claims and the services of third-party JSON are served with plain JSON numbers', async () => {
    const state = baseline()
    cr(state, 'sc-a').claims = { name: 'Alpha Service', n: 12345678901234567000 }
    ev(state, DID.a).services.push({ id: `${DID.a}#s`, type: 'X', serviceEndpoint: { n: 1e30 } })
    const p = point(state)
    const data = await trustDataOf(createResolver(readerOf(p), contextOf(p)), '2', {
      full: false,
      sections: new Set(['identity', 'services']),
      serviceTypes: null,
      claims: true,
    })
    const text = serialize({ trust_data: data })
    expect(text).toContain('"n":12345678901234567000')
    expect(text).toContain('"n":1e+30')
    expect(() => serialize({ trust_data: data, other: 2 ** 60 })).toThrow('number at "other" is not a safe value')
  })
})
