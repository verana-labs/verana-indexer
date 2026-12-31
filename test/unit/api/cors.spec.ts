import { describe, expect, test } from '@jest/globals'
import { corsHeaders } from '../../../src/api/framework/pipeline'
import { buildCorsSettings } from '../../../src/services/api/cors_settings'

const allowed = (origins: string, origin?: string) =>
  corsHeaders(buildCorsSettings({ CORS_ORIGINS: origins }), origin)['Access-Control-Allow-Origin']

describe('allowed origins', () => {
  const list = 'https://app.example,https://*.verana.network'

  test.each([
    'https://app.example',
    'https://explorer.verana.network',
    'https://a.b.verana.network',
  ])('%s is allowed', (origin) => {
    expect(allowed(list, origin)).toBe(origin)
  })

  test.each([
    'https://verana.network',
    'http://explorer.verana.network',
    'https://evil-verana.network',
    'https://explorer.veranaXnetwork',
    'https://explorer.verana.network.evil.example',
    'https://explorer.verana.network:8443',
    'https://app.exam',
    'https://app.example.evil.example',
    'null',
  ])('%s is refused', (origin) => {
    expect(allowed(list, origin)).toBeUndefined()
  })

  test('a star stands for a port, and an entry can hold more than one', () => {
    expect(allowed('http://localhost:*', 'http://localhost:5173')).toBe('http://localhost:5173')
    expect(allowed('http://localhost:*', 'http://localhost')).toBeUndefined()
    expect(allowed('https://*.verana.*', 'https://app.verana.network')).toBe('https://app.verana.network')
    expect(allowed('https://*.aa.*.aa.org', 'https://x.aa.org')).toBeUndefined()
  })

  test('case does not count, nor does a slash at the end of an entry', () => {
    expect(allowed('HTTPS://App.Example/', 'https://app.example')).toBe('https://app.example')
    expect(allowed('app://MyApp', 'app://MyApp')).toBe('app://MyApp')
  })

  test('a long origin against many stars takes no time', () => {
    const started = performance.now()
    expect(allowed('https://*a*a*a*a*a*b', `https://${'a'.repeat(16_000)}`)).toBeUndefined()
    expect(performance.now() - started).toBeLessThan(500)
  })

  test('with a list, every answer varies by origin', () => {
    const vary = (origins: string, origin?: string) =>
      corsHeaders(buildCorsSettings({ CORS_ORIGINS: origins }), origin).Vary
    expect(vary(list, 'https://app.example')).toBe('Origin')
    expect(vary(list, 'https://other.example')).toBe('Origin')
    expect(vary(list)).toBe('Origin')
    expect(vary('*', 'https://other.example')).toBeUndefined()
  })
})
