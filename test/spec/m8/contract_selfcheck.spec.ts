// The fixtures themselves: the pinned schemas and the world builders (no implementation needed)
import { createHash } from 'node:crypto'
import { PINNED, readSchemaFile, validator } from './_schemas'
import { baseline, listWorld, withNonEcsProbe, withProbe } from './_world'

describe('pinned schemas', () => {
  it.each(Object.entries(PINNED))('%s is the file of the spec pin', (rel, sha) => {
    expect(createHash('sha256').update(readSchemaFile(rel)).digest('hex')).toBe(sha)
  })
})

describe('the deviations from the spec copies', () => {
  const text = (rel: string): string => readSchemaFile(rel).toString('utf8')

  it('no schema the indexer sends rejects extra members: unevaluatedProperties is gone', () => {
    for (const rel of Object.keys(PINNED).filter((r) => r.startsWith('vt/'))) {
      expect([rel, text(rel).includes('unevaluatedProperties')]).toEqual([rel, false])
    }
  })

  it('a response with a member the schema does not name is valid', () => {
    const v = validator('response', 'Failure')
    expect(v({ rule: 'TR-3', code: 'CREDENTIAL_NOT_CONFORMANT', extra: 1 })).toBe(true)
  })

  it('the failure code of the schema conformance check is in the enum', () => {
    expect(validator('response', 'Failure')({ rule: 'TR-3', code: 'CREDENTIAL_NOT_CONFORMANT' })).toBe(true)
    expect(validator('response', 'Failure')({ rule: 'TR-3', code: 'SCHEMA_OTHER' })).toBe(false)
  })
})

describe('worlds', () => {
  const worlds = { baseline, withProbe, withNonEcsProbe, listWorld }
  it.each(Object.entries(worlds))('%s has unique ids and consistent references', (_n, build) => {
    const s = build()
    const unique = (ids: string[]): void => expect(new Set(ids).size).toBe(ids.length)
    unique(s.services.map((v) => v.id))
    unique(s.corporations.map((c) => c.id))
    unique(s.ecosystems.map((e) => e.id))
    unique(s.schemas.map((x) => x.id))
    unique(s.accreditations.map((a) => a.id))
    for (const v of s.services) expect(s.corporations.map((c) => c.id)).toContain(v.corporationId)
    for (const a of s.accreditations) expect(s.services.map((v) => v.id)).toContain(a.vsId)
  })

  it('builders return independent copies', () => {
    const a = baseline()
    a.services[0].issued += 1
    expect(baseline().services[0].issued).not.toBe(a.services[0].issued)
  })
})
