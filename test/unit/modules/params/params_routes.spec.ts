import { describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadFieldRegistry } from '../../../helper/registry_shape'

const PATHS: Record<string, string> = {
  VsParams: '/v5/verifiable-service/params',
  CsParams: '/v5/credential-schema/params',
  AcParams: '/v5/accreditation/params',
  TdParams: '/v5/trust-deposit/params',
  DsParams: '/v5/distribution/params',
  XrParams: '/v5/exchange-rate/params',
}

describe('the six params methods', () => {
  test('are discovered, take no parameter and read the response block', async () => {
    const routes = await loadRoutes()
    for (const [object, path] of Object.entries(PATHS)) {
      const route = routes.find((r) => r.path === path)
      expect(route).toBeDefined()
      expect(route?.response).toBe(object)
      expect(route?.params).toEqual([])
      expect(route?.pagination).toBe('none')
      expect(route?.atBlockHeight).toBe(true)
      expect(route?.echoBlockHeight).toBe(true)
      expect(loadFieldRegistry().has(object)).toBe(true)
    }
  })
})
