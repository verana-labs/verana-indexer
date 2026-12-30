import { describe, expect, test } from '@jest/globals'
import { CLOSES, closes, closingOf, eventKeyOf } from '../../../../src/core/batch/closes'
import { veranaCodecs } from '../../../../src/core/decode/verana_modules'
import { splitEventKey } from '../../../../src/core/types'
import { ev, grp, msg, vpr } from '../../../fixtures/core/batch/build'
import tableSources from '../../../fixtures/core/batch/event_table_sources.json'

const verana = [...veranaCodecs().keys()]

describe('closing event table', () => {
  test('every Verana Msg has a closing event', () => {
    const missing = verana.filter((url) => !CLOSES[url])

    expect(missing).toEqual([])
  })

  test('L1201-1205 the parameter updates of co, de, di and ec close on update_module_parameters', () => {
    for (const mod of ['co', 'de', 'di', 'ec']) {
      expect(CLOSES[`/verana.${mod}.v1.MsgUpdateParams`]?.event).toBe(`${mod}/update_module_parameters`)
    }
  })

  test('L1376 a rescale closes on its event, matched by the rate id', () => {
    const closing = CLOSES['/verana.xr.v1.MsgRescaleExchangeRate']

    expect(closing.event).toBe('xr/rescale_exchange_rate')
    expect(closing.keys).toEqual([{ field: 'id', attr: 'xr_id' }])
  })

  test('the table has no entry for a Verana message the package does not know', () => {
    const known = new Set(verana)
    const strays = Object.keys(CLOSES).filter((url) => url.startsWith('/verana.') && !known.has(url))

    expect(strays).toEqual([])
  })

  test('L1217-1352 each entry is the Source of its Event table row', () => {
    const fromTable = tableSources as Record<string, string[]>

    for (const [url, keys] of Object.entries(fromTable)) expect([url, CLOSES[url]?.event]).toEqual([url, keys[0]])
    const verana = Object.keys(CLOSES).filter((url) => url.startsWith('/verana.'))
    expect(verana.filter((url) => !(url in fromTable))).toEqual([])
  })

  test('every closing event is a <module>/<type> key', () => {
    for (const closing of Object.values(CLOSES)) expect(splitEventKey(closing.event)).not.toBeNull()
  })

  test('every key pair names a field of the message and an attribute of the event', () => {
    for (const [url, closing] of Object.entries(CLOSES)) {
      for (const pair of closing.keys) expect([url, pair.field, pair.attr].every((s) => s.length > 0)).toBe(true)
    }
  })

  test('L1207 the x/group messages close on their SDK events', () => {
    expect(CLOSES['/cosmos.group.v1.MsgUpdateGroupMembers'].event).toBe('group/cosmos.group.v1.EventUpdateGroup')
    expect(CLOSES['/cosmos.group.v1.MsgUpdateGroupPolicyAdmin'].event).toBe(
      'group/cosmos.group.v1.EventUpdateGroupPolicy'
    )
    expect(CLOSES['/cosmos.group.v1.MsgLeaveGroup'].event).toBe('group/cosmos.group.v1.EventLeaveGroup')
  })

  test('an execution closes on its EventExec', () => {
    const submit = msg('/cosmos.group.v1.MsgSubmitProposal', { exec: 1 })
    const plain = msg('/cosmos.group.v1.MsgSubmitProposal', { exec: 0 })

    expect(closingOf(submit)?.event).toBe('group/cosmos.group.v1.EventExec')
    expect(closingOf(plain)?.event).toBe('group/cosmos.group.v1.EventSubmitProposal')
    expect(closingOf(msg('/cosmos.group.v1.MsgVote', { exec: 'EXEC_TRY' }))?.event).toBe(
      'group/cosmos.group.v1.EventExec'
    )
    expect(closingOf(msg('/cosmos.group.v1.MsgVote', {}))?.event).toBe('group/cosmos.group.v1.EventVote')
    expect(closingOf(msg('/cosmos.bank.v1beta1.MsgSend', {}))).toBeNull()
  })
})

describe('event keys', () => {
  test('L1176 an event is identified by its module attribute and type', () => {
    expect(eventKeyOf(ev('close_epoch', { module: 'td' }))).toBe('td/close_epoch')
    expect(eventKeyOf(vpr('ds', 'close_epoch'))).toBe('ds/close_epoch')
  })

  test('L1176 poa events carry no module and are (poa, type)', () => {
    expect(eventKeyOf(ev('add_validator', { validator: 'v' }))).toBe('poa/add_validator')
  })

  test('x/group events are in the group module and other SDK events are their type', () => {
    expect(eventKeyOf(grp('EventExec'))).toBe('group/cosmos.group.v1.EventExec')
    expect(eventKeyOf(ev('coin_spent'))).toBe('coin_spent')
  })
})

describe('closes', () => {
  const closing = CLOSES['/verana.cs.v1.MsgUpdateCredentialSchema']
  const m = (id: string) => msg('/verana.cs.v1.MsgUpdateCredentialSchema', { id })
  const e = (id: string) => vpr('cs', 'update_credential_schema', { schema_id: id })

  test('L1205 the key of the message must equal the attribute', () => {
    expect(closes(closing, m('5'), e('5'))).toBe(true)
    expect(closes(closing, m('5'), e('6'))).toBe(false)
  })

  test('the module of the event must be the closing module', () => {
    expect(closes(closing, m('5'), vpr('ec', 'update_credential_schema', { schema_id: '5' }))).toBe(false)
  })

  test('a Long-like id, a camelCase field and a number all compare as text', () => {
    expect(closes(closing, msg('/x', { id: { toString: () => '5' } }), e('5'))).toBe(true)
    expect(
      closes(
        CLOSES['/verana.xr.v1.MsgGrantExchangeRateAuthorization'],
        msg('/x', { xrId: 4, feeder: 'verana1A' }),
        vpr('xr', 'grant_exchange_rate_authorization', { xr_id: '4', feeder: 'verana1a' })
      )
    ).toBe(true)
  })

  test('a key unset in the message (0 or absent) does not exclude', () => {
    expect(closes(closing, m('0'), e('9'))).toBe(true)
    expect(closes(closing, msg('/x', {}), e('9'))).toBe(true)
  })

  test('x/group attribute values are unquoted before comparing', () => {
    const c = CLOSES['/cosmos.group.v1.MsgUpdateGroupMembers']
    const group = msg('/cosmos.group.v1.MsgUpdateGroupMembers', { group_id: '3' })

    expect(closes(c, group, grp('EventUpdateGroup', { group_id: 3 }))).toBe(true)
    expect(closes(c, group, grp('EventUpdateGroup', { group_id: 4 }))).toBe(false)
  })

  test('digest bytes compare as base64 with the event attribute', () => {
    const c = CLOSES['/verana.di.v1.MsgStoreDigest']
    const bytes = msg('/verana.di.v1.MsgStoreDigest', { digest: new Uint8Array([1, 2, 3]) })

    expect(closes(c, bytes, vpr('di', 'store_digest', { digest: 'AQID' }))).toBe(true)
    expect(closes(c, bytes, vpr('di', 'store_digest', { digest: 'AQIE' }))).toBe(false)
  })
})
