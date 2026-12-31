import { describe, expect, test } from '@jest/globals'
import { resolverSettings } from '../../../src/resolver/settings'
import { parseEcsWhitelist } from '../../../src/resolver/whitelist'

describe('resolver settings', () => {
  test('defaults: no whitelist, no private addresses', () => {
    expect(resolverSettings({})).toEqual({
      ecsWhitelist: [],
      allowPrivate: false,
      allowPrivateHosts: [],
      fetchConcurrency: 64,
      fetchPerHost: 16,
    })
  })

  test('ECS_WHITELIST holds ID@TIME items in ascending order of id, split on commas and white space', () => {
    expect(
      parseEcsWhitelist(
        ' 10@2026-01-01T00:00:00Z,2@2026-01-02T00:00:00\n 10@2026-01-01T00:00:00Z ,, 1@2026-01-03T00:00:00Z'
      )
    ).toEqual([
      { id: '1', listed: '2026-01-03T00:00:00Z' },
      { id: '2', listed: '2026-01-02T00:00:00' },
      { id: '10', listed: '2026-01-01T00:00:00Z' },
    ])
    expect(parseEcsWhitelist('007@2026-01-01T00:00:00Z, 7@2026-01-01T00:00:00Z')).toEqual([
      { id: '7', listed: '2026-01-01T00:00:00Z' },
    ])
    expect(parseEcsWhitelist('')).toEqual([])
    expect(parseEcsWhitelist(undefined)).toEqual([])
  })

  test('an item with no time, or with an empty one, is an entry with no listing time (void, L5775)', () => {
    expect(parseEcsWhitelist('3, 4@')).toEqual([
      { id: '3', listed: null },
      { id: '4', listed: null },
    ])
  })

  test('an item is kept as written: an invalid time is not refused here, the entry is void', () => {
    expect(parseEcsWhitelist('1@tomorrow')).toEqual([{ id: '1', listed: 'tomorrow' }])
  })

  test('an id listed with two times is refused', () => {
    expect(() => parseEcsWhitelist('1@2026-01-01T00:00:00Z 1@2026-01-02T00:00:00Z')).toThrow(/ECS_WHITELIST/)
  })

  test('ECS_WHITELIST refuses what is not an Ecosystem id: a DID, a sign, a fraction', () => {
    for (const bad of ['did:web:eco.test', '1,did:web:eco.test', '-1', '1.5', '0x10', 'a', '@2026-01-01T00:00:00Z']) {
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
