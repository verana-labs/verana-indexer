import { describe, expect, test } from '@jest/globals'
import { trustDataOf } from '../../../../src/api/verifiable-trust/envelope'
import { createResolver } from '../../../../src/resolver/eval'
import { contextOf, readerOf } from '../../../helper/m8_seams'
import { baseline, point } from '../../../spec/m8/_world'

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
})
