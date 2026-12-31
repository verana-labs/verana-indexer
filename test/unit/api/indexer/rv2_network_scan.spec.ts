import { describe, expect, test } from '@jest/globals'
import type { OwnerQuery, RoutingResolver } from '../../../../src/api/indexer/routing'
import { resolveFilter } from '../../../../src/api/indexer/selection'
import type { Db } from '../../../../src/core/types'

describe('network selection cost', () => {
  test('network=true does not load every entry of the network', async () => {
    const asked: OwnerQuery[] = []
    const spy: RoutingResolver = {
      async owners(_db, query) {
        asked.push(query)
        return []
      },
    }
    await resolveFilter({} as Db, { network: true }, [spy])
    expect(asked.filter((q) => q.all)).toEqual([])
  })
})
