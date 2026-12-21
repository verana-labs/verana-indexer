import { describe, expect, test } from '@jest/globals'
import { type Derived, queryMatcher } from '../../../../src/api/trust/cache'
import { matchesQuery } from '../../../../src/resolver/eval'

const NAMES = [
  null,
  '',
  'Acme Ltd',
  'ACME-Straße GmbH',
  'Zoë café',
  'Ångström Labs',
  'ǅungla 7',
  'ΣΊΣΥΦΟΣ ς',
  'ﬁne ſtuff',
  'a b c',
  '漢字 test',
]
const VIDS = ['did:web:acme.example', 'did:web:Straße.example', 'did:web:k1.h02.rts.test', '', 'did:web:x']
const QUERIES = [
  'ac',
  'acme',
  'ACME ltd',
  'strasse',
  'Straße',
  'zoe cafe',
  'zoë',
  'angstrom',
  'sisyfos',
  'fine stuff',
  'ﬁne',
  'a b',
  'b c a',
  '7',
  'did:web:x',
  'h02',
  '漢字',
  'ltd gmbh',
  '--',
  'x y z',
  'rts.test',
]

const derived = (service: string | null, controller: string | null, vid: string | null): Derived => ({
  trusted: true,
  names: { service_name: service, controller_name: controller, controller_kind: null, trusted: null },
  vid,
})

describe('queryMatcher', () => {
  test('answers as matchesQuery does, for every name, identifier and query', () => {
    let compared = 0
    for (const service of NAMES)
      for (const controller of NAMES)
        for (const vid of [...VIDS, null])
          for (const q of QUERIES) {
            const d = derived(service, controller, vid)
            const expected = matchesQuery(q, { service, controller }, vid ?? '')
            expect(queryMatcher(q)(d)).toBe(expected)
            // the words of the names are kept: a second call answers the same
            expect(queryMatcher(q)(d)).toBe(expected)
            compared++
          }
    expect(compared).toBe(NAMES.length * NAMES.length * (VIDS.length + 1) * QUERIES.length)
  })
})
