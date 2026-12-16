import { nodeUrlMap, parseProxyConfig } from '../../../../src/core/proxy/config'

describe('parseProxyConfig', () => {
  it('X7 reads NODE_REST_URL and trims trailing slashes', () => {
    expect(parseProxyConfig({ NODE_REST_URL: 'http://n:1317/' })).toEqual({ currentUrl: 'http://n:1317', urls: {} })
  })

  it('X7 reads NODE_REST_URLS as chain id to URL', () => {
    const c = parseProxyConfig({ NODE_REST_URLS: '{"a":"http://a/","b":"http://b"}' })
    expect(c.urls).toEqual({ a: 'http://a', b: 'http://b' })
    expect(c.currentUrl).toBeUndefined()
  })

  it('X7 treats empty variables as unset', () => {
    expect(parseProxyConfig({ NODE_REST_URL: ' ', NODE_REST_URLS: '' })).toEqual({ currentUrl: undefined, urls: {} })
  })

  it('X7 rejects malformed NODE_REST_URLS', () => {
    expect(() => parseProxyConfig({ NODE_REST_URLS: '{' })).toThrow(/not valid JSON/)
    expect(() => parseProxyConfig({ NODE_REST_URLS: '[]' })).toThrow(/JSON object/)
    expect(() => parseProxyConfig({ NODE_REST_URLS: '{"a":1}' })).toThrow(/must be a string/)
  })

  it('X7 maps the current chain to NODE_REST_URL over the same key in NODE_REST_URLS', () => {
    const c = parseProxyConfig({ NODE_REST_URL: 'http://cur', NODE_REST_URLS: '{"old":"http://old","cur":"http://x"}' })
    expect(nodeUrlMap(c, 'cur')).toEqual({ old: 'http://old', cur: 'http://cur' })
    expect(nodeUrlMap(c, undefined)).toEqual({ old: 'http://old', cur: 'http://x' })
  })
})
