import type { ActivityItem } from '../../../src/core/types'
import { hasStreamSource } from '../../../src/resolver/work'

const item = (origin: ActivityItem['origin'], module: string, type: string): ActivityItem =>
  ({
    origin,
    txHash: null,
    msgIndex: null,
    eventModule: module,
    eventType: type,
    attributes: {},
  }) as unknown as ActivityItem

describe('end-block sweeps as stream sources', () => {
  const sweep = [item('END_BLOCK', 'ac', 'revoke_accreditation')]
  const expiry = [item('END_BLOCK', 'ac', 'expire_accreditation')]
  const tx = [item('TX', 'ac', 'revoke_accreditation')]

  it('an event of an end-block sweep is a source, an expired accreditation included and an expired digest not', () => {
    expect(hasStreamSource(sweep)).toBe(true)
    expect(hasStreamSource(expiry)).toBe(true)
    expect(hasStreamSource([item('END_BLOCK', 'di', 'expire_digest')])).toBe(false)
    expect(hasStreamSource(tx)).toBe(true)
  })
})
