import { matchesQuery, normaliseWords } from '../../../../src/resolver/eval/query'

describe('normaliser', () => {
  it('folds the letters that fold to more than one letter or to another', () => {
    expect(normaliseWords('Straße ẞ ς ſ')).toEqual(['strasse', 'ss', 'σ', 's'])
  })
  it('words are runs of letters and digits of any script', () => {
    expect(normaliseWords('東京 2024-ABC_x')).toEqual(['東京', '2024', 'abc', 'x'])
  })
  it('a string with no letter or digit has no words', () => {
    expect(normaliseWords('--  !!')).toEqual([])
  })
})

describe('match of a query', () => {
  const names = { service: 'Gamma Service', controller: null }
  it('a query with no word matches only through the vid', () => {
    expect(matchesQuery('--', names, 'did:web:g.test')).toBe(false)
    expect(matchesQuery('--', names, 'urn:a--b')).toBe(true)
  })
  it('each word needs a word of either name that starts with it', () => {
    expect(matchesQuery('gam serv', names, 'x:y')).toBe(true)
    expect(matchesQuery('gam org', names, 'x:y')).toBe(false)
  })
  it('names that are null match nothing', () => {
    expect(matchesQuery('gam', { service: null, controller: null }, 'x:y')).toBe(false)
  })
})
