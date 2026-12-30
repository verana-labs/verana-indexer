// The DID to HTTPS transformation of did:webvh 1.0
import { describe, expect, test } from '@jest/globals'
import { webvhLogUrl } from '../../../../src/resolver/material/did_webvh'

const SCID = 'QmfGEUAcMpzo25kF2Rhn8L5FAXysfGnkzjwdKoNPi615XQ'
const url = (rest: string) => webvhLogUrl(`did:webvh:${SCID}:${rest}`)

describe('the URL of the log', () => {
  test.each([
    ['example.com', 'https://example.com/.well-known/did.jsonl'],
    ['issuer.EXAMPLE.com', 'https://issuer.example.com/.well-known/did.jsonl'],
    ['example.com:dids:issuer', 'https://example.com/dids/issuer/did.jsonl'],
    ['example.com%3A3000:dids:issuer', 'https://example.com:3000/dids/issuer/did.jsonl'],
    ['example.com%3a3000', 'https://example.com:3000/.well-known/did.jsonl'],
    [
      'jp%E7%B4%8D%E8%B1%86.%E4%BE%8B.jp:%E7%94%A8%E6%88%B7',
      'https://xn--jp-cd2fp15c.xn--fsq.jp/%E7%94%A8%E6%88%B7/did.jsonl',
    ],
    ['xn--fsq.jp', 'https://xn--fsq.jp/.well-known/did.jsonl'],
    ['STRA%E1%BA%9EE.example', 'https://xn--strae-oqa.example/.well-known/did.jsonl'],
    ['%E1%82%A0.example.com', 'https://xn--rkj.example.com/.well-known/did.jsonl'],
    ['%CE%A3%CE%91%CE%A3-1.example', 'https://xn---1-b9b5eb.example/.well-known/did.jsonl'],
    ['example.com:a%20b:%28x%29', 'https://example.com/a%20b/%28x%29/did.jsonl'],
    ['example.com:%2541', 'https://example.com/%2541/did.jsonl'],
  ])('%s', (rest, expected) => {
    expect(url(rest)).toBe(expected)
  })

  test.each([
    'localhost',
    'example.com.',
    'example..com',
    'example.com%2E',
    '127.0.0.1',
    '0x7f.0.0.1',
    '127.1',
    '2130706433.0',
    'a.123',
    '%31%32%37.0.0.1',
    '%5B::1%5D',
    'example.com%3A0',
    'example.com%3A65536',
    'example.com%3A123456',
    'example.com%3A80%3A80',
    'example.com%3Ax',
    'ex%253Aample.com',
    'example%2Fx.com',
    'exa%20mple.com',
    'example%.com',
    'example%FF.com',
    'a_b.com',
    '-a.com',
    'a-.com',
    'xn--zz.com',
    'xn--kta160l.example',
    '%C3%A4b--c.example',
    'xn--b--c-koa.example',
    '%E1%9C%95a.example',
    '%D9%85%D9%80%D8%B1.example',
    '%E1%84%80.example',
    'a%F0%9D%85%A5.example',
    '%E2%98%95.example',
    `${'a'.repeat(64)}.com`,
    `${'abcdefgh.'.repeat(29)}com`,
    'jp納豆.例.jp',
    'example.com:',
    'example.com::x',
    'example.com:.',
    'example.com:%2E%2E',
    'example.com:a%2Fb',
    'example.com:a%5Cb',
    'example.com:a%00',
    'example.com:%20a',
    'example.com:a%C2%A0',
    'example.com:a%2',
    'example.com:a/b',
    'example.com:a~b',
  ])('%s maps to none', (rest) => {
    expect(url(rest)).toBeNull()
  })

  test('a domain far over the length of a name is refused before it is decoded', () => {
    const started = performance.now()
    expect(url(`${'e%CC%81'.repeat(500_000)}.example`)).toBeNull()
    expect(performance.now() - started).toBeLessThan(100)
  })

  test('the SCID is 46 base58btc characters', () => {
    for (const did of [`did:webvh:${SCID.slice(1)}:example.com`, `did:webvh:${SCID.slice(1)}0:example.com`])
      expect(webvhLogUrl(did)).toBeNull()
    expect(webvhLogUrl(`did:web:${SCID}:example.com`)).toBeNull()
  })
})
