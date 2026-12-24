import { describe, expect, test } from '@jest/globals'
import type { ApiError } from '../../../../src/api/framework/errors'
import { defineRoute } from '../../../../src/api/framework/route'
import { parseResolveBody } from '../../../../src/api/verifiable-trust/request'

const status = (text: string | null): number => {
  try {
    parseResolveBody(text)
  } catch (e) {
    return (e as ApiError).status
  }
  return 0
}

describe('Resolve body', () => {
  test('only the DID given: no section, no flag', () => {
    expect(parseResolveBody('{"did":"did:web:a.test"}')).toEqual({
      did: 'did:web:a.test',
      credentialClaims: false,
      evidence: false,
      presentations: false,
      services: false,
      statistics: false,
      corporation: false,
      accreditations: false,
      issuerAuthorizations: false,
      ecosystems: false,
    })
  })

  test('true selects a section with its defaults', () => {
    const body = parseResolveBody('{"did":"did:web:a.test","accreditations":true,"corporation":true,"ecosystems":true}')
    expect(body.accreditations).toEqual({ states: ['ACTIVE'], roles: null, schemaIds: null })
    expect(body.corporation).toEqual({ governanceFramework: false })
    expect(body.ecosystems).toEqual({ includeArchived: false, governanceFramework: false, credentialSchemas: false })
  })

  test('options are kept', () => {
    const body = parseResolveBody(
      JSON.stringify({
        did: 'did:web:a.test',
        vsId: '2',
        accreditations: { states: ['EXPIRED'], roles: ['ISSUER'], schemaIds: ['3'] },
        ecosystems: { credentialSchemas: { includeArchived: true } },
        issuerAuthorizations: { schemaIds: ['4'] },
      })
    )
    expect(body.vsId).toBe('2')
    expect(body.accreditations).toEqual({ states: ['EXPIRED'], roles: ['ISSUER'], schemaIds: ['3'] })
    expect(body.ecosystems).toMatchObject({ credentialSchemas: { includeArchived: true } })
    expect(body.issuerAuthorizations).toEqual({ schemaIds: ['4'] })
  })

  test('a body that is not JSON or not the schema is 400', () => {
    expect(status(null)).toBe(400)
    expect(status('nope')).toBe(400)
    expect(status('[]')).toBe(400)
    expect(status('{}')).toBe(400)
    expect(status('{"did":"abc"}')).toBe(400)
    expect(status('{"did":"did:web:a.test","other":1}')).toBe(400)
    expect(status('{"did":"did:web:a.test","issuerAuthorizations":true}')).toBe(400)
  })
})

describe('Resolve body nested deep', () => {
  const deep = `${'['.repeat(20_000)}${']'.repeat(20_000)}`
  const body = (items: string): string => `{"did":"did:web:a.test","accreditations":{"schemaIds":[${items}]}}`

  test('one deep item is a 400', () => {
    expect(status(body(`"1",${deep}`))).toBe(400)
  })

  test('two equal deep items are a 400', () => {
    expect(status(body(`${deep},${deep}`))).toBe(400)
  })
})

describe('raw body routes', () => {
  const base = { response: 'X', handler: () => ({}) }
  test('a route reads the body itself only when it says so', () => {
    expect(defineRoute({ ...base, path: '/v5/x/y' }).rawBody).toBe(false)
    expect(defineRoute({ ...base, path: '/v5/x/y', methods: ['POST'], rawBody: true }).rawBody).toBe(true)
  })
})
