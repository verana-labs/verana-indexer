import { describe, expect, test } from '@jest/globals'
import { type ActivityRow, renderActivityItem } from '../../../../src/api/indexer/activity'
import { itemOfRow, renderIndexerEvent } from '../../../../src/api/indexer/indexer_event'

const ROW: ActivityRow = {
  id: '1027',
  origin: 'TX',
  height: '10001',
  time_ns: '1764597200123456789',
  tx_hash: 'AB12',
  msg_index: 0,
  proposal_id: null,
  msg: 'MsgSlashParticipationTrustDeposit',
  msg_type_url: '/verana.td.v1.MsgSlashParticipationTrustDeposit',
  msg_type: 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
  message: { a: 1 },
  signer: 'verana1x',
  corporation_id: '4',
  event_module: 'vs',
  event_type: 'rotate_verifiable_identifier',
  attributes: { vs_id: '7' },
  entity_type: 'VERIFIABLE_SERVICE',
  entity_key: '7',
  changes: { vid: 'did:x' },
  previous: { vid: 'did:y' },
}

const EXPANSION = { vsIds: ['7'], vids: ['did:x'], corporationIds: ['4'] }
const routed = {
  vs_ids: [],
  corporation_ids: [],
  corp_all: false,
  vid_refs: [],
  accounts: ['verana1x'],
  network: false,
}

describe('indexer event rendering', () => {
  test('the ActivityItem part is the one renderActivityItem gives, after the type and before the routing fields', () => {
    const event = renderIndexerEvent(itemOfRow({ ...ROW, ...routed }), EXPANSION)
    expect(JSON.stringify(event)).toBe(
      JSON.stringify({
        type: 'indexer-event',
        ...renderActivityItem(ROW),
        vs_ids: ['7'],
        vids: ['did:x'],
        corporation_ids: ['4'],
        accounts: ['verana1x'],
        exchange_id: null,
        network: false,
      })
    )
  })

  test('accounts are the stored ones only, the signer is not added', () => {
    const event = renderIndexerEvent(itemOfRow({ ...ROW, ...routed, accounts: [] }), EXPANSION)
    expect(event.signer).toBe('verana1x')
    expect(event.accounts).toEqual([])
  })

  test('a genesis item has null fields and empty objects', () => {
    const genesis = { ...ROW, origin: 'GENESIS', tx_hash: null, msg: null, msg_type: null, message: null }
    const event = renderIndexerEvent(
      itemOfRow({ ...genesis, event_module: null, event_type: null, ...routed }),
      EXPANSION
    )
    expect(event).toMatchObject({ event: null, tx_hash: null, msg_type: null, message: null })
  })
})
