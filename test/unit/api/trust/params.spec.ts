import { describe, expect, test } from '@jest/globals'
import { type Params, ParseError } from '../../../../src/api/framework'
import { filterParams, trustParams, trustRequestOf } from '../../../../src/api/trust'

const parserOf = (name: string) => {
  const p = [...trustParams, ...filterParams].find((x) => x.name === name)
  if (!p) throw new Error(name)
  return p.parse
}

describe('trust parameters', () => {
  test('trust_data is summary or full', () => {
    expect(parserOf('trust_data')('summary')).toBe('summary')
    expect(parserOf('trust_data')('full')).toBe('full')
    for (const bad of ['', 'FULL', 'true', 'none']) expect(() => parserOf('trust_data')(bad)).toThrow(ParseError)
  })

  test('trust_sections is a non-empty list of known sections without repeats', () => {
    expect(parserOf('trust_sections')('identity,services')).toEqual(['identity', 'services'])
    for (const bad of ['', 'x', 'identity,identity', 'Identity', 'identity,'])
      expect(() => parserOf('trust_sections')(bad)).toThrow(ParseError)
  })

  test('trust_service_types holds 1 to 16 non-empty types and drops duplicates', () => {
    expect(parserOf('trust_service_types')('A,B,A')).toEqual(['A', 'B'])
    const many = Array.from({ length: 17 }, (_, i) => `t${i}`).join(',')
    for (const bad of ['', 'A,,B', many]) expect(() => parserOf('trust_service_types')(bad)).toThrow(ParseError)
    expect(parserOf('trust_service_types')(many.split(',').slice(0, 16).join(','))).toHaveLength(16)
  })

  test('q is 2 to 64 code points', () => {
    expect(parserOf('q')('ab')).toBe('ab')
    expect(parserOf('q')('😀😀')).toBe('😀😀')
    expect(parserOf('q')('x'.repeat(64))).toBe('x'.repeat(64))
    for (const bad of ['', 'a', 'x'.repeat(65)]) expect(() => parserOf('q')(bad)).toThrow(ParseError)
  })

  test('trusted is a boolean in lower case', () => {
    expect(parserOf('trusted')('true')).toBe(true)
    expect(parserOf('trusted')('false')).toBe(false)
    for (const bad of ['', 'TRUE', '1', 'yes']) expect(() => parserOf('trusted')(bad)).toThrow(ParseError)
  })

  test('the sections and the types need trust_data, the types need the services section', () => {
    expect(trustRequestOf({})).toBeNull()
    expect(() => trustRequestOf({ trust_sections: ['identity'] } as Params)).toThrow(/trust_data/)
    expect(() => trustRequestOf({ trust_service_types: ['A'] } as Params)).toThrow(/trust_data/)
    expect(() => trustRequestOf({ trust_data: 'full', trust_service_types: ['A'] } as Params)).toThrow(/services/)
    expect(
      trustRequestOf({ trust_data: 'full', trust_sections: ['services'], trust_service_types: ['A'] } as Params)
    ).toEqual({ full: true, sections: new Set(['services']), serviceTypes: ['A'] })
    expect(trustRequestOf({ trust_data: 'summary' } as Params)).toEqual({
      full: false,
      sections: new Set(),
      serviceTypes: null,
    })
  })
})
