import { describe, expect, test } from '@jest/globals'
import { dispatchKey, moduleOfEvent, VPR_MODULES, withModule } from '../../../../src/core/apply/event_key'
import type { ChainEvent } from '../../../../src/core/types'

const ev = (type: string, module: string | null = null): ChainEvent => ({
  type,
  attrs: {},
  msgIndex: 0,
  mode: null,
  module,
  seq: 0,
})

describe('dispatch key', () => {
  test('VPR events use their module attribute', () => {
    expect(dispatchKey(ev('create_corporation', 'co'))).toBe('co/create_corporation')
  })

  test('R24 SDK and poa events get the module the spec names', () => {
    expect(dispatchKey(ev('cosmos.group.v1.EventExec'))).toBe('group/cosmos.group.v1.EventExec')
    expect(dispatchKey(ev('use_feegrant'))).toBe('feegrant/use_feegrant')
    expect(dispatchKey(ev('transfer'))).toBe('bank/transfer')
    expect(dispatchKey(ev('complete_unbonding'))).toBe('staking/complete_unbonding')
    expect(dispatchKey(ev('slash'))).toBe('slashing/slash')
    expect(dispatchKey(ev('add_validator'))).toBe('poa/add_validator')
  })

  test('the baseapp message event is never an event of the module it names', () => {
    expect(dispatchKey(ev('message', 'co'))).toBe('sdk/message')
    expect(withModule(ev('message', 'co')).module).toBe('co')
  })

  test('other SDK events fall back to their package or sdk', () => {
    expect(moduleOfEvent(ev('cosmos.authz.v1beta1.EventGrant'))).toBe('authz')
    expect(moduleOfEvent(ev('tx'))).toBe('sdk')
  })

  test('A12 the VPR modules are the eleven plus poa', () => {
    expect([...VPR_MODULES].sort()).toEqual(['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'poa', 'td', 'vs', 'xr'])
  })

  test('withModule fills the module of a SDK event', () => {
    expect(withModule(ev('transfer')).module).toBe('bank')
  })
})
