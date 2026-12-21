import { describe, expect, test } from '@jest/globals'
import { resolverSettings } from '../../../src/resolver/settings'
import { parseEcsWhitelist } from '../../../src/resolver/whitelist'

describe('resolver settings', () => {
  test('defaults: no whitelist, no private addresses', () => {
    expect(resolverSettings({})).toEqual({
      ecsWhitelist: [],
      allowPrivate: false,
      allowPrivateHosts: [],
      fetchConcurrency: 32,
      fetchPerHost: 4,
    })
  })

  test('ECS_WHITELIST is a list of distinct Ecosystem ids in ascending order, split on commas and white space', () => {
    expect(parseEcsWhitelist(' 10,2\n 10 ,, 1')).toEqual(['1', '2', '10'])
    expect(parseEcsWhitelist('007, 7')).toEqual(['7'])
    expect(parseEcsWhitelist('')).toEqual([])
    expect(parseEcsWhitelist(undefined)).toEqual([])
  })

  test('ECS_WHITELIST refuses what is not an Ecosystem id: a DID, a sign, a fraction', () => {
    for (const bad of ['did:web:eco.test', '1,did:web:eco.test', '-1', '1.5', '0x10', 'a']) {
      expect(() => parseEcsWhitelist(bad)).toThrow(/ECS_WHITELIST/)
      expect(() => resolverSettings({ ECS_WHITELIST: bad })).toThrow()
    }
  })

  test('the local-network switch and the caps', () => {
    expect(
      resolverSettings({
        RESOLVER_ALLOW_PRIVATE: 'true',
        RESOLVER_FETCH_CONCURRENCY: '8',
        RESOLVER_FETCH_PER_HOST: '2',
      })
    ).toMatchObject({ allowPrivate: true, fetchConcurrency: 8, fetchPerHost: 2 })
    expect(resolverSettings({ RESOLVER_ALLOW_PRIVATE: '0' }).allowPrivate).toBe(false)
  })

  test('private host suffixes are a lower-cased list, off by default', () => {
    expect(resolverSettings({ RESOLVER_ALLOW_PRIVATE_HOSTS: '.RTS.test, h1.example' }).allowPrivateHosts).toEqual([
      '.rts.test',
      'h1.example',
    ])
    expect(resolverSettings({ RESOLVER_ALLOW_PRIVATE_HOSTS: '' }).allowPrivateHosts).toEqual([])
  })

  test('a value that is not valid is refused', () => {
    expect(() => resolverSettings({ RESOLVER_ALLOW_PRIVATE: 'yes' })).toThrow()
    expect(() => resolverSettings({ RESOLVER_FETCH_CONCURRENCY: '0' })).toThrow()
    expect(() => resolverSettings({ RESOLVER_FETCH_PER_HOST: 'many' })).toThrow()
  })
})
