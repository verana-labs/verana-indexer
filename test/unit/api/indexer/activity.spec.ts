import { describe, expect, test } from '@jest/globals'
import { ACTIVITY_COLUMNS, type ActivityRow, renderActivityItem } from '../../../../src/api/indexer/activity'
import { expectRegistryShape } from '../../../helper/registry_shape'

const BASE: ActivityRow = {
  id: '1027',
  origin: 'PROPOSAL',
  height: '10001',
  time_ns: '1764597200123456789',
  tx_hash: 'ab12',
  msg_index: 0,
  proposal_id: '2',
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

const GENESIS: ActivityRow = {
  ...BASE,
  origin: 'GENESIS',
  tx_hash: null,
  msg_index: null,
  proposal_id: null,
  msg: null,
  msg_type_url: null,
  msg_type: null,
  message: null,
  signer: null,
  corporation_id: null,
  event_module: null,
  event_type: null,
  attributes: {},
  previous: {},
}

describe('ActivityItem rendering (L940-1000)', () => {
  test('L949-967 a transaction item has every field of the table, in the table order, and no other', () => {
    const item = renderActivityItem(BASE)
    expect(Object.keys(item)).toEqual([
      'id',
      'origin',
      'height',
      'time',
      'tx_hash',
      'msg_index',
      'proposal_id',
      'msg',
      'msg_type_url',
      'msg_type',
      'message',
      'signer',
      'corporation_id',
      'event',
      'attributes',
      'entity_type',
      'entity_key',
      'changes',
      'previous',
    ])
    expect(item).toMatchObject({
      id: '1027',
      height: '10001',
      msg_index: 0,
      msg_type: 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
      event: { module: 'vs', type: 'rotate_verifiable_identifier' },
    })
    expectRegistryShape('ActivityItem', item, { milestone: 'M1b', closed: true })
  })

  test('the routing columns are not selected and a row that carries them does not leak them', () => {
    for (const name of [
      'vs_ids',
      'vids',
      'vid_refs',
      'corporation_ids',
      'corp_all',
      'accounts',
      'exchange_id',
      'network',
    ]) {
      expect(ACTIVITY_COLUMNS as readonly string[]).not.toContain(name)
    }
    const leaky = {
      ...BASE,
      vs_ids: ['7'],
      corporation_ids: ['4'],
      accounts: ['verana1x'],
      exchange_id: 'e',
      network: true,
      type: 'indexer-event',
    }
    const item = renderActivityItem(leaky)
    for (const name of ['vs_ids', 'vids', 'corporation_ids', 'accounts', 'exchange_id', 'network', 'type']) {
      expect(item).not.toHaveProperty(name)
    }
  })

  test('E3 the time keeps the sub-second part of the block time, 0/3/6/9 digits', () => {
    const at = (ns: string) => renderActivityItem({ ...BASE, time_ns: ns }).time
    expect(at('1764597200000000000')).toBe('2025-12-01T13:53:20Z')
    expect(at('1764597200120000000')).toBe('2025-12-01T13:53:20.120Z')
    expect(at('1764597200123456000')).toBe('2025-12-01T13:53:20.123456Z')
    expect(at('1764597200123456789')).toBe('2025-12-01T13:53:20.123456789Z')
    expect(at('1764597200123456789')).toMatch(/^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{9})Z$/)
  })

  test('E14 the transaction hash is upper case hex', () => {
    expect(renderActivityItem(BASE).tx_hash).toBe('AB12')
  })

  test('L950 GENESIS has no transaction, message, event or attributes; previous is empty', () => {
    const item = renderActivityItem(GENESIS)
    expect(item).toMatchObject({
      origin: 'GENESIS',
      tx_hash: null,
      msg_index: null,
      proposal_id: null,
      msg: null,
      msg_type_url: null,
      msg_type: null,
      message: null,
      signer: null,
      corporation_id: null,
      event: null,
      attributes: {},
      previous: {},
    })
    expectRegistryShape('ActivityItem', item, { milestone: 'M1b', closed: true })
  })

  test('A17 msg_type is null when the message has no MsgType value, and when there is no message', () => {
    expect(renderActivityItem({ ...BASE, msg: 'MsgCreateCorporation', msg_type: null }).msg_type).toBeNull()
    expect(renderActivityItem({ ...BASE, msg: null, msg_type: 'MSG_TYPE_X' }).msg_type).toBeNull()
  })

  test('L962 an end-block item with an event has msg fields null and its event', () => {
    const item = renderActivityItem({ ...GENESIS, origin: 'END_BLOCK', event_module: 'td', event_type: 'close_epoch' })
    expect(item.event).toEqual({ module: 'td', type: 'close_epoch' })
    expect(item.msg).toBeNull()
  })

  test('L966 changes and previous pass through as stored, a deletion included', () => {
    const marker = {
      deleted: true,
      deleted_at: '2026-01-01T00:00:00Z',
      deleted_height: '150',
      swept_height: null,
      end_reason: 'REPLACED',
      deleted_tx_hash: 'AB',
    }
    const item = renderActivityItem({ ...BASE, changes: marker, previous: { deleted: false } })
    expect(item.changes).toEqual(marker)
    expect(item.previous).toEqual({ deleted: false })
  })

  test('ids and heights are decimal strings whatever the driver returns', () => {
    const item = renderActivityItem({ ...BASE, id: 5, height: BigInt(9) })
    expect(item.id).toBe('5')
    expect(item.height).toBe('9')
  })
})
