import path from 'node:path'
import { expect, test } from '@jest/globals'
import { loadRegistry } from '../../../../src/core/registry'

test('the m1a test modules load through a registry layout override', async () => {
  const registry = await loadRegistry({
    dir: path.join(__dirname, '..', '..', '..', 'fixtures', 'modules_m1a'),
    ext: '.ts',
  })
  expect(registry.modules.map((m) => m.name)).toEqual(['fx_core'])
  expect(registry.entity('FX_NUMERIC')?.seeded).toBe(true)
  expect(registry.handler('vs/fx_create')).toBeDefined()
  expect(registry.skips.has('vs/fx_skip')).toBe(true)
})
