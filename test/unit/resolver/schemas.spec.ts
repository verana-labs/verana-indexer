import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { defaultSchemaDir, loadVtSchemas, VT_SCHEMA_FILES, vtSchemas } from '../../../src/resolver/schemas'

describe('vendored resolver schemas', () => {
  test('every file of the folder is loaded, and the pin names the commit', () => {
    expect(readdirSync(defaultSchemaDir()).sort()).toEqual([...VT_SCHEMA_FILES])
    const pin = readFileSync(path.join(defaultSchemaDir(), '..', '..', 'SOURCE'), 'utf8')
    expect(pin).toMatch(/commit c3584b5/)
  })

  test('all files compile, cross-file references included', () => {
    const set = loadVtSchemas()
    for (const file of VT_SCHEMA_FILES) expect(typeof set.validator(file)).toBe('function')
    const listChanges = set.validator('list-changes.schema.json')
    expect(listChanges({ fromBlock: '1', vsAccounts: [] })).toBe(true)
    expect(listChanges({ fromBlock: 'x' })).toBe(false)
  })

  test('List Indexed DIDs takes dids and vsAccounts', () => {
    const body = vtSchemas().validator('list-indexed-dids.schema.json')
    expect(body({ dids: ['did:web:a'], vsAccounts: [], corporationId: '1', match: 'FORMER' })).toBe(true)
    expect(body({ dids: 'did:web:a' })).toBe(false)
    expect(body({ unknown: 1 })).toBe(false)
  })

  test('definitions are addressable and a missing one is named', () => {
    const set = vtSchemas()
    expect(set.validator('response.schema.json', 'Height')('12')).toBe(true)
    expect(() => set.validator('response.schema.json', 'Nope')).toThrow(/not found/)
  })

  test('a Resolve request needs a DID and nothing else is allowed', () => {
    const request = vtSchemas().validator('request.schema.json')
    expect(request({ did: 'did:web:a.example', evidence: true })).toBe(true)
    expect(request({})).toBe(false)
    expect(request({ did: 'did:web:a.example', extra: 1 })).toBe(false)
  })
})
