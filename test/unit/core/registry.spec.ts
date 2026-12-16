import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import {
  buildRegistry,
  defaultLayout,
  discoverModuleFiles,
  loadRegistry,
  topologicalOrder,
} from '../../../src/core/registry'
import type { EntityDef } from '../../../src/core/types'
import { entity, mod, noop } from '../../fixtures/modules/make'

const fixtures = path.join(__dirname, '..', '..', 'fixtures', 'modules')
const layout = (name: string) => ({ dir: path.join(fixtures, name), ext: '.ts' as const })

describe('module discovery', () => {
  test('finds index files by glob, sorted, skipping _ and . directories', () => {
    expect(discoverModuleFiles(layout('ok')).map((m) => m.name)).toEqual(['alpha', 'beta', 'gamma'])
  })

  test('a missing directory is an empty set', () => {
    expect(discoverModuleFiles({ dir: path.join(fixtures, 'nope'), ext: '.ts' })).toEqual([])
  })

  test('a module directory without an index is an error', () => {
    expect(() => discoverModuleFiles(layout('no_index'))).toThrow(/module alpha: no index\.ts/)
  })

  test('layout follows NODE_ENV', () => {
    expect(defaultLayout({ NODE_ENV: 'production' } as NodeJS.ProcessEnv, '/app')).toEqual({
      dir: '/app/dist/src/modules',
      ext: '.js',
    })
    expect(defaultLayout({ NODE_ENV: 'test' } as NodeJS.ProcessEnv, '/app')).toEqual({
      dir: '/app/src/modules',
      ext: '.ts',
    })
  })
})

describe('loadRegistry', () => {
  test('loads the fixture modules and indexes them', async () => {
    const registry = await loadRegistry(layout('ok'))

    expect(registry.modules.map((m) => m.name)).toEqual(['alpha', 'beta', 'gamma'])
    expect(registry.entity('ALPHA')?.table).toBe('alpha_item')
    expect(registry.handler('alpha/make_alpha')).toBeDefined()
    expect(registry.skips.has('bank/transfer')).toBe(true)
  })

  test('seed order has dependencies first and only modules with a seeder', async () => {
    const registry = await loadRegistry(layout('ok'))

    expect(registry.seedOrder.map((m) => m.name)).toEqual(['alpha', 'beta'])
  })

  test('a handler registered by two modules fails', async () => {
    await expect(loadRegistry(layout('dup_handler'))).rejects.toThrow(/handler x\/dup registered by one and two/)
  })

  test('a definition named differently from its directory fails', async () => {
    await expect(loadRegistry(layout('name_mismatch'))).rejects.toThrow(/named "other"/)
  })

  test('a module without a default export fails', async () => {
    await expect(loadRegistry(layout('no_default'))).rejects.toThrow(/no default export/)
  })

  test('an empty set builds an empty registry', async () => {
    const registry = await loadRegistry({ dir: path.join(fixtures, 'nope'), ext: '.ts' })

    expect(registry.modules).toEqual([])
    expect(registry.seedOrder).toEqual([])
  })
})

describe('buildRegistry validation', () => {
  test('rejects a module name used twice', () => {
    expect(() => buildRegistry([mod('a'), mod('a')])).toThrow(/module a registered twice/)
  })

  test('rejects an entity type or table defined twice', () => {
    expect(() =>
      buildRegistry([mod('a', { entities: [entity('T', 'ta')] }), mod('b', { entities: [entity('T', 'tb')] })])
    ).toThrow(/entity type T defined in a and b/)
    expect(() =>
      buildRegistry([mod('a', { entities: [entity('T1', 't')] }), mod('b', { entities: [entity('T2', 't')] })])
    ).toThrow(/table t used by a and b/)
  })

  test('rejects a handler key that is not module/type', () => {
    expect(() => buildRegistry([mod('a', { handlers: { bad: noop } })])).toThrow(/handler key "bad"/)
    expect(() => buildRegistry([mod('a', { handlers: { 'x/': noop } })])).toThrow(/handler key "x\/"/)
  })

  test('rejects an event both handled and skipped', () => {
    expect(() => buildRegistry([mod('a', { handlers: { 'x/y': noop } }), mod('b', { skips: ['x/y'] })])).toThrow(
      /skipped by b and handled by a/
    )
  })

  test('rejects seedAfter naming an unknown module', () => {
    expect(() => buildRegistry([mod('a', { seedAfter: ['ghost'] })])).toThrow(/unknown module ghost/)
  })
})

describe('seeder order', () => {
  const seed = () => []

  test('orders by seedAfter, ties by name', () => {
    const order = topologicalOrder([
      mod('c', { seedAfter: ['a'], seed }),
      mod('b', { seedAfter: ['a'], seed }),
      mod('a', { seed }),
      mod('d', { seedAfter: ['b', 'c'], seed }),
    ])

    expect(order.map((m) => m.name)).toEqual(['a', 'b', 'c', 'd'])
  })

  test('an order through a module without a seeder holds', () => {
    const registry = buildRegistry([
      mod('x', { seedAfter: ['y'], seed }),
      mod('y', { seedAfter: ['z'] }),
      mod('z', { seed }),
    ])

    expect(registry.seedOrder.map((m) => m.name)).toEqual(['z', 'x'])
  })

  test('a cycle is an error naming it', () => {
    expect(() =>
      buildRegistry([
        mod('a', { seedAfter: ['b'], seed }),
        mod('b', { seedAfter: ['c'], seed }),
        mod('c', { seedAfter: ['a'], seed }),
      ])
    ).toThrow(/seedAfter cycle: a -> b -> c -> a/)
  })

  test('a module after itself is a cycle', () => {
    expect(() => buildRegistry([mod('a', { seedAfter: ['a'], seed })])).toThrow(/seedAfter cycle: a -> a/)
  })
})

describe('shared entity types', () => {
  const single = (type: string, table: string, singleton: string): EntityDef => ({
    ...entity(type, table),
    key: { kind: 'singleton', parts: [], reusable: false, singleton },
  })
  const shared = () =>
    buildRegistry([
      mod('a', { entities: [single('P', 'p_a', 'a')] }),
      mod('b', { entities: [single('P', 'p_b', 'b')] }),
      mod('c', { entities: [entity('Q', 'q')] }),
    ])

  test('singleton defs share an entity type and defFor resolves them by key', () => {
    const registry = shared()

    expect(registry.defFor('P', 'a')?.table).toBe('p_a')
    expect(registry.defFor('P', 'b')?.table).toBe('p_b')
    expect(registry.entities.get('P')).toHaveLength(2)
  })

  test('defFor is undefined for a key no singleton def owns and for an unknown type', () => {
    const registry = shared()

    expect(registry.defFor('P', 'z')).toBeUndefined()
    expect(registry.defFor('NOPE', 'a')).toBeUndefined()
  })

  test('a def without a singleton matches any key, and entity() still resolves it', () => {
    const registry = shared()

    expect(registry.defFor('Q', 'anything')?.table).toBe('q')
    expect(registry.entity('Q')?.table).toBe('q')
  })

  test('entity() fails on a shared type', () => {
    expect(() => shared().entity('P')).toThrow(/shared by 2 defs/)
  })

  test('two defs of one singleton key fail the build', () => {
    expect(() =>
      buildRegistry([
        mod('a', { entities: [single('P', 'p_a', 'x')] }),
        mod('b', { entities: [single('P', 'p_b', 'x')] }),
      ])
    ).toThrow(/entity type P singleton x defined twice/)
  })

  test('a singleton def and a plain def of one type fail the build', () => {
    expect(() =>
      buildRegistry([mod('a', { entities: [single('P', 'p_a', 'a')] }), mod('b', { entities: [entity('P', 'p_b')] })])
    ).toThrow(/entity type P defined in a and b/)
    expect(() =>
      buildRegistry([mod('a', { entities: [entity('P', 'p_a')] }), mod('b', { entities: [single('P', 'p_b', 'b')] })])
    ).toThrow(/entity type P defined in a and b/)
  })
})
