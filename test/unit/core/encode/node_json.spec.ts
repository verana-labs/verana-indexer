import { describe, expect, it } from '@jest/globals'
import { renderNodeJson } from '../../../../src/core/encode'

describe('renderNodeJson', () => {
  it('emits defaults, unset nullable fields as null and enums by name', () => {
    expect(
      renderNodeJson('/verana.de.v1.MsgGrantDelegateAuthorization', {
        corporation: 'c',
        signer: 's',
        grantee: 'g',
        msgTypes: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      })
    ).toEqual({
      corporation: 'c',
      signer: 's',
      grantee: 'g',
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      expiration: null,
      authz_spend_limit: [],
      authz_spend_limit_period: null,
      feegrant_spend_limit: [],
      feegrant_spend_limit_period: null,
    })
  })

  it('renders a transition as text and an unset one as null', () => {
    const base = { corporation: 'c', signer: 's', id: '3', vsId: '5' }
    expect(renderNodeJson('/verana.ec.v1.MsgUpdateEcosystem', base)).toEqual({
      corporation: 'c',
      signer: 's',
      id: '3',
      vs_id: '5',
      transition: null,
    })
    expect(renderNodeJson('/verana.ec.v1.MsgUpdateEcosystem', { ...base, transition: '120s' })).toMatchObject({
      transition: '120s',
    })
  })

  it('renders an unset nullable decimal as null and a set one as given', () => {
    const base = { corporation: 'c', signer: 's', role: 'ISSUER', vsId: '8' }
    expect(renderNodeJson('/verana.ac.v1.MsgStartOnboarding', base)).toMatchObject({ vua_reward_rate: null })
    expect(
      renderNodeJson('/verana.ac.v1.MsgStartOnboarding', { ...base, vuaRewardRate: '0.100000000000000000' })
    ).toMatchObject({ vua_reward_rate: '0.100000000000000000' })
  })

  it('keeps the plain rendering for a type outside the schema', () => {
    expect(renderNodeJson('/unknown.v1.Msg', { fooBar: 1n })).toEqual({ foo_bar: '1' })
  })
})
