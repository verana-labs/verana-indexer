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
  test('an event of no entry and no corporation is served with network true, whatever is stored', () => {
    const empty = renderIndexerEvent(itemOfRow(row({ corp_all: false, corporation_ids: [] })), {
      vsIds: [],
      vids: [],
      corporationIds: [],
    })
    expect([empty.vs_ids, empty.network]).toEqual([[], true])
    const linked = renderIndexerEvent(itemOfRow(row({ network: true })), {
      vsIds: ['9'],
      vids: [],
      corporationIds: ['5'],
    })
    expect([linked.vs_ids, linked.network]).toEqual([['9'], false])
  })

  test('an event of a corporation that owns no entry has vs_ids [] and network false, and reaches it by id', () => {
    const own = renderIndexerEvent(itemOfRow(row({})), { vsIds: [], vids: [], corporationIds: ['5'] })
    expect([own.vs_ids, own.corporation_ids, own.network]).toEqual([[], ['5'], false])
    const routed = routedOfRow(row({}))
    expect(matches(routed, { corporationId: '5' }, NO_RESOLUTION)).toBe(true)
    expect(matches(routed, { corporationIds: ['5'] }, NO_RESOLUTION)).toBe(true)
    expect(matches(routed, { corporationId: '6' }, NO_RESOLUTION)).toBe(false)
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
