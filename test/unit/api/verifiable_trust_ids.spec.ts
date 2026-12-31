import { describe, expect, test } from '@jest/globals'
import { idParam, isId, schemaIdList } from '../../../src/api/verifiable-trust/params'
import { parseResolveBody } from '../../../src/api/verifiable-trust/request'

const TOP = '9223372036854775807'

describe('ids of the verifiable trust routes', () => {
  test('an id above the stored range is passed on as the top of the range', () => {
    expect(idParam('9223372036854775808')).toBe(TOP)
    expect(idParam('18446744073709551615')).toBe(TOP)
    expect(idParam('42')).toBe('42')
    expect(schemaIdList('1,9223372036854775808,9223372036854775809')).toEqual(['1', TOP, TOP])
  })

  test('an id above 2^64-1 is refused', () => {
    expect(isId('18446744073709551616')).toBe(false)
    expect(() => idParam('18446744073709551616')).toThrow(/2\^64-1/)
    expect(() => schemaIdList('1,18446744073709551616')).toThrow(/2\^64-1/)
  })

  test('the schema ids of a Resolve body follow the same rule', () => {
    const body = (extra: object) => JSON.stringify({ did: 'did:web:a.test', ...extra })
    const parsed = parseResolveBody(body({ issuerAuthorizations: { schemaIds: ['7', '9223372036854775808'] } }))
    expect(parsed.issuerAuthorizations).toEqual({ schemaIds: ['7', TOP] })
    const acc = parseResolveBody(body({ accreditations: { schemaIds: ['9223372036854775808'] } }))
    expect(acc.accreditations).toMatchObject({ schemaIds: [TOP] })
    expect(() => parseResolveBody(body({ issuerAuthorizations: { schemaIds: ['18446744073709551616'] } }))).toThrow()
  })
})
