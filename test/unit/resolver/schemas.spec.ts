import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import Ajv2020 from 'ajv/dist/2020'
import addFormats from 'ajv-formats'
import { defaultSchemaDir, loadVtSchemas, VT_SCHEMA_FILES, vtSchemas } from '../../../src/resolver/schemas'

describe('vendored resolver schemas', () => {
  test('every file of the folder is loaded, and the pin names the commit', () => {
    expect(readdirSync(defaultSchemaDir()).sort()).toEqual([...VT_SCHEMA_FILES])
    const pin = readFileSync(path.join(defaultSchemaDir(), '..', '..', 'SOURCE'), 'utf8')
    expect(pin).toMatch(/commit 3ce1f15/)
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

  describe('uniqueItems', () => {
    const file = path.join(defaultSchemaDir(), 'request.schema.json')
    const stock = () => {
      const ajv = new Ajv2020({ strict: true, strictTypes: false, strictRequired: false, allErrors: true })
      addFormats(ajv)
      const schema = JSON.parse(readFileSync(file, 'utf8')) as { $id: string }
      for (const name of VT_SCHEMA_FILES.filter((f) => f !== 'request.schema.json')) {
        ajv.addSchema(JSON.parse(readFileSync(path.join(defaultSchemaDir(), name), 'utf8')))
      }
      ajv.addSchema(schema)
      return ajv.getSchema(`${schema.$id}#/$defs/AccreditationsOptions`)
    }
    const request = () => vtSchemas().validator('request.schema.json', 'AccreditationsOptions')

    test('answers and errors are those of the keyword of Ajv', () => {
      const want = stock()
      const got = request()
      const lists = [
        [],
        ['1'],
        ['1', '2', '3'],
        ['1', '2', '1'],
        ['1', '1', '2', '2'],
        ['1', 1],
        ['x', 'x', 'x'],
        ['1', '2', '1', 'a', '2'],
        [{ a: 1 }, { a: 1 }],
        [
          [1, 2],
          [1, 2],
          [2, 1],
        ],
        [
          { a: 1, b: 2 },
          { b: 2, a: 1 },
        ],
      ]
      for (const schemaIds of lists) {
        for (const body of [{ schemaIds }, { states: schemaIds }, { roles: schemaIds }]) {
          expect({ body, ok: got(body), errors: got.errors }).toEqual({ body, ok: want?.(body), errors: want?.errors })
        }
      }
    })

    test('a list of 80,000 items is checked in linear time', () => {
      const ids = Array.from({ length: 80_000 }, (_, i) => String(i + 1))
      const started = Date.now()
      expect(request()({ schemaIds: ids })).toBe(true)
      expect(request()({ states: Array.from({ length: 80_000 }, () => 'ACTIVE') })).toBe(false)
      expect(Date.now() - started).toBeLessThan(1500)
    })
  })
})
