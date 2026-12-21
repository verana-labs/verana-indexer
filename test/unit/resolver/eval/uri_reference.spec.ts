// RFC 3986: section 4.1 (URI-reference) and section 5.4 (reference resolution examples)
import { isUriReference, resolveReference } from '../../../../src/resolver/eval/uri_reference'

describe('URI-reference (RFC 3986 section 4.1)', () => {
  it.each([
    'vpr:verana:vna-test-1:cs:7',
    'https://example.com/a/b?q=1#frag',
    'item.json',
    '#/$defs/a',
    '#',
    '',
    '../up/x',
    '//host:8080/p',
    'urn:uuid:5cdf83ed-ffd1-4109-9ee2-b3c87569b1cb',
    'a%20b',
    'http://[2001:db8::1]/x',
    'http://user:pw@host/p',
    'x/y:z',
  ])('%j is one', (text) => expect(isUriReference(text)).toBe(true))

  it.each([
    '%zz',
    'a b',
    'é',
    '%',
    'a%2',
    'http://[::1/x',
    '1a:b',
    ':a',
    'a#b#c',
    'http://host:80a/x',
    '<a>',
    'a\\b',
    'a|b',
    'a{b}',
    'a"b',
  ])('%j is not', (text) => expect(isUriReference(text)).toBe(false))
})

describe('resolving a reference (RFC 3986 section 5.4)', () => {
  const base = 'http://a/b/c/d;p?q'
  it.each([
    ['g:h', 'g:h'],
    ['g', 'http://a/b/c/g'],
    ['./g', 'http://a/b/c/g'],
    ['g/', 'http://a/b/c/g/'],
    ['/g', 'http://a/g'],
    ['//g', 'http://g'],
    ['?y', 'http://a/b/c/d;p?y'],
    ['g?y', 'http://a/b/c/g?y'],
    ['#s', 'http://a/b/c/d;p?q#s'],
    ['g#s', 'http://a/b/c/g#s'],
    ['g?y#s', 'http://a/b/c/g?y#s'],
    [';x', 'http://a/b/c/;x'],
    ['g;x', 'http://a/b/c/g;x'],
    ['g;x?y#s', 'http://a/b/c/g;x?y#s'],
    ['', 'http://a/b/c/d;p?q'],
    ['.', 'http://a/b/c/'],
    ['./', 'http://a/b/c/'],
    ['..', 'http://a/b/'],
    ['../', 'http://a/b/'],
    ['../g', 'http://a/b/g'],
    ['../..', 'http://a/'],
    ['../../', 'http://a/'],
    ['../../g', 'http://a/g'],
    ['../../../g', 'http://a/g'],
    ['../../../../g', 'http://a/g'],
    ['/./g', 'http://a/g'],
    ['/../g', 'http://a/g'],
    ['g.', 'http://a/b/c/g.'],
    ['.g', 'http://a/b/c/.g'],
    ['g..', 'http://a/b/c/g..'],
    ['..g', 'http://a/b/c/..g'],
    ['./../g', 'http://a/b/g'],
    ['./g/.', 'http://a/b/c/g/'],
    ['g/./h', 'http://a/b/c/g/h'],
    ['g/../h', 'http://a/b/c/h'],
    ['g;x=1/./y', 'http://a/b/c/g;x=1/y'],
    ['g;x=1/../y', 'http://a/b/c/y'],
    ['g?y/./x', 'http://a/b/c/g?y/./x'],
    ['g?y/../x', 'http://a/b/c/g?y/../x'],
    ['g#s/./x', 'http://a/b/c/g#s/./x'],
    ['g#s/../x', 'http://a/b/c/g#s/../x'],
    ['http:g', 'http:g'],
  ])('%j against the base is %j', (reference, expected) => expect(resolveReference(base, reference)).toBe(expected))

  it('a base with no components gives the reference itself', () => {
    expect(resolveReference('', '#/$defs/a')).toBe('#/$defs/a')
    expect(resolveReference('', 'item.json')).toBe('item.json')
  })

  it('the vpr scheme resolves like any other', () => {
    expect(resolveReference('vpr:verana:x:cs:1', '#/a')).toBe('vpr:verana:x:cs:1#/a')
    expect(resolveReference('vpr:verana:x:cs:1', 'item.json')).toBe('vpr:item.json')
  })
})
