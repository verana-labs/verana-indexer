import { describe, expect, test } from '@jest/globals'
import { itemOfRow, renderIndexerEvent } from '../../../../src/api/indexer/indexer_event'
import { matches, NO_RESOLUTION, routedOfRow } from '../../../../src/api/indexer/selection'

const row = (over: Record<string, unknown>): Record<string, unknown> => ({
  id: '1',
  origin: 'GENESIS',
  height: '10',
  time_ns: '1764597200123456789',
  entity_type: 'GROUP',
  entity_key: '2',
  attributes: {},
  changes: {},
  previous: {},
  vs_ids: [],
  corporation_ids: ['5'],
  corp_all: true,
  vid_refs: [],
  accounts: [],
  network: false,
  ...over,
})

describe('network is computed from the entries linked at the block', () => {
  test('an event is served with network true when its expanded vs_ids are empty, whatever is stored', () => {
    const empty = renderIndexerEvent(itemOfRow(row({})), { vsIds: [], vids: [], corporationIds: ['5'] })
    expect([empty.vs_ids, empty.network]).toEqual([[], true])
    const linked = renderIndexerEvent(itemOfRow(row({ network: true })), {
      vsIds: ['9'],
      vids: [],
      corporationIds: ['5'],
    })
    expect([linked.vs_ids, linked.network]).toEqual([['9'], false])
  })

  test('the network filter does not select an event of a corporation as a whole', () => {
    expect(matches(routedOfRow(row({ height: '9' })), { network: true }, NO_RESOLUTION)).toBe(false)
    expect(matches(routedOfRow(row({ height: '10' })), { network: true }, NO_RESOLUTION)).toBe(false)
  })

  test('an event with a direct entry is never network, one of no corporation always is', () => {
    expect(matches(routedOfRow(row({ vs_ids: ['3'] })), { network: true }, NO_RESOLUTION)).toBe(false)
    expect(matches(routedOfRow(row({ corp_all: false, corporation_ids: [] })), { network: true }, NO_RESOLUTION)).toBe(
      true
    )
  })
})
