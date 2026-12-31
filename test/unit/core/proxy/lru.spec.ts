import { LruCache } from '../../../../src/core/proxy/lru'

describe('LruCache', () => {
  it('X8 evicts the least recently used key and refreshes on read', () => {
    const c = new LruCache<number>(2)
    c.set('a', 1)
    c.set('b', 2)
    c.get('a')
    c.set('c', 3)
    expect(c.get('b')).toBeUndefined()
    expect(c.get('a')).toBe(1)
    expect(c.size).toBe(2)
  })

  it('X8 stores nothing with a zero bound', () => {
    const c = new LruCache<number>(0)
    c.set('a', 1)
    expect(c.size).toBe(0)
  })
})
