import { describe, expect, test } from '@jest/globals'
import { formatErrors, loadSchemas, SCHEMA_FILES, schemaFilesOnDisk, schemas } from '../../helper/schemas'

describe('pinned JSON schemas', () => {
  test('every schema file on disk is loaded', () => {
    expect(schemaFilesOnDisk()).toEqual([...SCHEMA_FILES, 'trqp/profile.json'].sort())
  })

  test('all files compile with ajv 2020 and ajv-formats, cross-file refs included', () => {
    const set = loadSchemas()
    for (const file of SCHEMA_FILES) expect(typeof set.validator(file)).toBe('function')
    // list-changes refers to subscribe.schema.json
    const listChanges = set.validator('vt/list-changes.schema.json')
    expect(listChanges({ fromBlock: '1' })).toBe(true)
    expect(listChanges({ fromBlock: 'x' })).toBe(false)
    expect(listChanges({})).toBe(false)
  })

  test('definitions are addressable', () => {
    const set = schemas()
    const height = set.validator('vt/response.schema.json', 'Height')
    expect(height('12')).toBe(true)
    expect(height(12)).toBe(false)
    const txHash = set.validator('vt/changes.schema.json', 'TxHash')
    expect(txHash('1BD0186238316057611D33D2101F0030FD5585260CFED7262E89ACC074735A9E')).toBe(true)
    expect(txHash('1bd0186238316057611d33d2101f0030fd5585260cfed7262e89acc074735a9e')).toBe(false)
    expect(() => set.validator('vt/response.schema.json', 'Nope')).toThrow(/not found/)
  })

  test('formats are enforced and errors are readable', () => {
    const set = schemas()
    const ts = set.validator('vt/response.schema.json', 'Timestamp')
    expect(ts('2026-12-01T06:40:00Z')).toBe(true)
    expect(ts('2026-12-01T06:40:00.123Z')).toBe(true)
    expect(ts('2026-12-01 06:40:00')).toBe(false)
    expect(formatErrors(ts.errors)).toMatch(/pattern/)
    expect(formatErrors(null)).toBe('')
  })

  test('the TRQP profile is the pinned document', () => {
    const profile = schemas().trqpProfile
    expect(profile.$id).toBe('https://verana.io/schemas/v5/trqp/profile.json')
    expect(profile.profile_version).toBe('verana-trqp/spec-v5')
  })
})
