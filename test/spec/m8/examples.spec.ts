// Every JSON example of the spec that the vendored schemas cover validates against them (spec 70385d7)
import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { ValidateFunction } from 'ajv/dist/2020'
import { readSchemaFile, validator } from './_schemas'

interface Example {
  line: number
  schema: string
  def?: string
  each?: boolean
  example: unknown
}

const examples = JSON.parse(
  readFileSync(path.join(process.cwd(), 'test', 'fixtures', 'v5', 'examples', 'spec-70385d7.json'), 'utf8')
) as Example[]

const find = (line: number): Example => {
  const e = examples.find((x) => x.line === line)
  if (!e) throw new Error(`no example at L${line}`)
  return e
}
const copy = <T>(v: T): T => structuredClone(v)
const check = (v: ValidateFunction, value: unknown): boolean => v(value) === true

describe('the JSON examples of the spec', () => {
  it.each(
    examples.map((e) => [`L${e.line} ${e.schema}${e.def ? `#${e.def}` : ''}`, e] as const)
  )('%s validates', (_name, e) => {
    const v = validator(e.schema, e.def)
    const items = e.each ? (e.example as unknown[]) : [e.example]
    expect(items.length).toBeGreaterThan(0)
    for (const item of items) {
      v(item)
      expect(v.errors ?? []).toEqual([])
    }
  })

  it('covers the Resolve request and response, the change stream messages and the lists', () => {
    expect(examples.map((e) => `${e.schema}#${e.def ?? ''}`).sort()).toEqual(
      [
        'request#',
        'response#',
        'response#Statistics',
        'response#DidEvidence',
        'response#VtjscRecord',
        'response#CredentialResult',
        'changes#ReadyMessage',
        'subscribe#',
        'changes#SubscribedMessage',
        'changes#ErrorMessage',
        'changes#BlockMessage',
        'changes#BlockMessage',
        'changes#ListChangesResponse',
        'changes#BlockMessage',
        'changes#ListChangesResponse',
        'response#ListIndexedDidsResponse',
        'response#ListPresentedCredentialsResponse',
      ].sort()
    )
  })

  it('the vendored schemas carry no `examples` member to validate', () => {
    for (const rel of ['changes', 'list-changes', 'list-indexed-dids', 'request', 'response', 'subscribe'])
      expect([rel, readSchemaFile(`vt/${rel}.schema.json`).toString('utf8').includes('"examples"')]).toEqual([
        rel,
        false,
      ])
  })
})

describe('what the 70385d7 schemas add', () => {
  const block = (): any => copy(find(6917).example)

  it('a block message names the first block of the WL-ECS version in force (L7092)', () => {
    const v = validator('changes', 'BlockMessage')
    expect(check(v, block())).toBe(true)
    const without = block()
    delete without.ecsWhitelistFromHeight
    expect(check(v, without)).toBe(false)
    expect(check(v, { ...block(), ecsWhitelistFromHeight: 1 })).toBe(false)
    expect(check(v, { ...block(), ecsWhitelistFromHeight: null })).toBe(false)
  })

  it('each block of a List Changes response names it too (L7124)', () => {
    const v = validator('changes', 'ListChangesResponse')
    const page = copy(find(7035).example) as any
    expect(check(v, page)).toBe(true)
    delete page.blocks[0].ecsWhitelistFromHeight
    expect(check(v, page)).toBe(false)
  })

  it('a presentation carries the block and time of its fetch, null when it was not fetched (L6241)', () => {
    const v = validator('response', 'Presentation')
    const fetched = copy((find(6287).example as any).presentations[0])
    expect(check(v, fetched)).toBe(true)
    for (const member of ['fetchedAtBlock', 'fetchedAtTime']) {
      const missing = copy(fetched)
      delete missing[member]
      expect([member, check(v, missing)]).toEqual([member, false])
    }
    expect(check(v, { ...fetched, fetchedAtBlock: null })).toBe(false)
    expect(check(v, { ...fetched, fetchedAtTime: null })).toBe(false)
    const notFetched = {
      ...fetched,
      fetched: false,
      fetchedAtBlock: null,
      fetchedAtTime: null,
      signatureValid: null,
      verificationMethods: null,
      credentialIds: [],
      error: 'UNREACHABLE',
    }
    expect(check(v, notFetched)).toBe(true)
    expect(check(v, { ...notFetched, fetchedAtBlock: '10001' })).toBe(false)
    expect(check(v, { ...notFetched, fetchedAtTime: '2026-12-01T13:53:20Z' })).toBe(false)
  })

  it('the failure codes of checks 3 and 6 are in the enum', () => {
    const v = validator('response', 'Failure')
    for (const code of [
      'SCHEMA_NOT_RESOLVED',
      'SCHEMA_NOT_PUBLIC',
      'CREDENTIAL_NOT_CONFORMANT',
      'CREDENTIAL_DATE_INVALID',
    ])
      expect([code, check(v, { rule: 'TR-3', code })]).toEqual([code, true])
    expect(check(v, { rule: 'TR-2', code: 'CREDENTIAL_DATE_OTHER' })).toBe(false)
  })

  it('match is null when the entry held the DID and no longer matches it (L6778)', () => {
    const v = validator('changes', 'TrustChange')
    const trust = copy(find(6917).example as any).changes.find((c: any) => c.trust && c.trust.match === undefined).trust
    expect(check(v, trust)).toBe(true)
    expect(check(v, { ...trust, match: null })).toBe(true)
    expect(check(v, { ...trust, match: null, transitionUntil: '2026-12-02T00:00:00Z' })).toBe(false)
    expect(check(v, { ...trust, match: 'FORMER' })).toBe(false)
    expect(check(v, { ...trust, match: 'FORMER', transitionUntil: '2026-12-02T00:00:00Z' })).toBe(true)
    expect(check(v, { ...trust, match: 'CURRENT' })).toBe(false)
  })
})
