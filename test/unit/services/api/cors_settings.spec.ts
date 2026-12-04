import { buildCorsSettings } from '../../../../src/services/api/cors_settings'

describe('buildCorsSettings', () => {
  it('allows every origin with GET, POST and OPTIONS when nothing is set', () => {
    expect(buildCorsSettings({})).toEqual({ origin: '*', methods: ['GET', 'POST', 'OPTIONS'] })
  })

  it.each(['false', '0', 'no', ' FALSE '])('is off when CORS_ENABLED is %p', (value) => {
    expect(buildCorsSettings({ CORS_ENABLED: value })).toBeUndefined()
  })

  it('stays on when CORS_ENABLED is true or empty', () => {
    expect(buildCorsSettings({ CORS_ENABLED: 'true' })).toBeDefined()
    expect(buildCorsSettings({ CORS_ENABLED: '' })).toBeDefined()
  })

  it('reads a comma separated list of origins', () => {
    expect(buildCorsSettings({ CORS_ORIGINS: 'https://a.example, https://*.b.example' })?.origin).toEqual([
      'https://a.example',
      'https://*.b.example',
    ])
  })

  it('treats a list holding the wildcard as every origin', () => {
    expect(buildCorsSettings({ CORS_ORIGINS: 'https://a.example,*' })?.origin).toBe('*')
  })

  it('reads and upper-cases the methods', () => {
    expect(buildCorsSettings({ CORS_METHODS: 'get, delete' })?.methods).toEqual(['GET', 'DELETE'])
  })

  it('falls back to the defaults on blank lists', () => {
    expect(buildCorsSettings({ CORS_ORIGINS: ' , ', CORS_METHODS: ',' })).toEqual({
      origin: '*',
      methods: ['GET', 'POST', 'OPTIONS'],
    })
  })
})
