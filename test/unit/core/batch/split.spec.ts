import { describe, expect, test } from '@jest/globals'
import { splitBlock } from '../../../../src/core/batch/split'
import {
  action,
  authzExec,
  block,
  ev,
  exec,
  groupExec,
  grp,
  lookupOf,
  msg,
  POLICY,
  SIGNER,
  submit,
  tx,
  types,
  vote,
  vpr,
} from '../../../fixtures/core/batch/build'

const STORE = '/verana.di.v1.MsgStoreDigest'
const UPDATE_SCHEMA = '/verana.cs.v1.MsgUpdateCredentialSchema'
const ARCHIVE_EC = '/verana.ec.v1.MsgArchiveEcosystem'
const UPDATE_CORP = '/verana.co.v1.MsgUpdateCorporation'
const GRANT = '/verana.de.v1.MsgGrantDelegateAuthorization'
const SLASH = '/verana.ac.v1.MsgSlashParticipationTrustDeposit'
const REVOKE_ACC = '/verana.ac.v1.MsgRevokeAccreditation'
const ISSUE = '/verana.ac.v1.MsgRecordCredentialIssuance'

const storeMsg = (digest: string, vs = '5') => msg(STORE, { signer: POLICY, digest, vs_id: vs })
const storeEv = (digest: string, vs = '5', i = 0) => vpr('di', 'store_digest', { digest, vs_id: vs }, i)
const schemaMsg = (id: string) => msg(UPDATE_SCHEMA, { signer: POLICY, id })
const schemaEv = (id: string, i = 0) => vpr('cs', 'update_credential_schema', { schema_id: id }, i)
const none = lookupOf()

describe('block buckets', () => {
  test('L1197 order: PreBlock only when not empty, BeginBlock, transactions, EndBlock', () => {
    const pre = ev('pre', {}, null)
    const begin = ev('slash', {}, null, { mode: 'BeginBlock' })
    const end = ev('close_epoch', {}, null, { mode: 'EndBlock', module: 'td' })
    const b = block([tx([schemaMsg('5')], [schemaEv('5')])], { preBlock: [pre], beginBlock: [begin], endBlock: [end] })

    const out = splitBlock(b, none)

    expect(out.map((x) => [x.origin, x.msg?.typeUrl ?? null, x.events.length])).toEqual([
      ['END_BLOCK', null, 1],
      ['END_BLOCK', null, 1],
      ['TX', UPDATE_SCHEMA, 1],
      ['END_BLOCK', null, 1],
    ])
    expect(out[0].events[0]).toBe(pre)
    expect(out[1].events[0]).toBe(begin)
    expect(out[3].events[0]).toBe(end)
    for (const i of [0, 1, 3]) {
      expect(out[i]).toMatchObject({
        txIndex: null,
        txHash: null,
        msgIndex: null,
        signer: null,
        ante: false,
        failed: false,
      })
    }
  })

  test('an empty block has the BeginBlock and EndBlock batches and no PreBlock batch', () => {
    const out = splitBlock(block(), none)

    expect(out).toHaveLength(2)
    expect(out.every((x) => x.events.length === 0 && x.origin === 'END_BLOCK')).toBe(true)
  })
})

describe('transactions', () => {
  test('L954 ante events (no msg_index) form one batch before the messages, with no msg and no signer', () => {
    const fee = ev('tx', { fee: '5uvna', fee_payer: SIGNER }, null)
    const t = tx([schemaMsg('5'), storeMsg('D1')], [fee, schemaEv('5', 0), storeEv('D1', '5', 1)])

    const out = splitBlock(block([t]), none).slice(1, -1)

    expect(out.map((x) => [x.ante, x.msgIndex, x.msg?.typeUrl ?? null, x.origin, x.signer])).toEqual([
      [true, null, null, 'TX', null],
      [false, 0, UPDATE_SCHEMA, 'TX', POLICY],
      [false, 1, STORE, 'TX', POLICY],
    ])
    expect(out[0]).toMatchObject({ txIndex: 0, txHash: t.hash, failed: false })
    expect(out[0].events).toEqual([fee])
  })

  test('L3791 a failed transaction keeps only its ante events, flagged failed', () => {
    const t = tx(
      [storeMsg('D1')],
      [
        ev('use_feegrant', { granter: 'verana1g', grantee: SIGNER }, null),
        ev('tx', { fee: '5uvna', fee_payer: 'verana1g' }, null),
      ],
      { code: 1121, feeGranter: 'verana1g' }
    )

    const out = splitBlock(block([t]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ ante: true, failed: true, msg: null, msgIndex: null, origin: 'TX', txHash: t.hash })
    expect(types(out)).toEqual([['use_feegrant', 'tx']])
  })

  test('L3791 events of a failed transaction that carry a msg_index get no message batch', () => {
    const t = tx([storeMsg('D1')], [ev('tx', { fee: '5uvna' }, null), storeEv('D1')], { code: 3 })

    const out = splitBlock(block([t]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(types(out)).toEqual([['tx']])
  })

  test('a failed transaction without events still yields its flagged ante batch', () => {
    const out = splitBlock(block([tx([storeMsg('D1')], [], { code: 11 })]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ ante: true, failed: true })
  })

  test('messages of one transaction get one batch each, in msg_index order', () => {
    const t = tx([schemaMsg('5'), schemaMsg('6')], [schemaEv('6', 1), schemaEv('5', 0)])

    const out = splitBlock(block([t]), none).slice(1, -1)

    expect(out.map((x) => x.msgIndex)).toEqual([0, 1])
    expect(out.map((x) => x.events[0].attrs.schema_id)).toEqual(['5', '6'])
  })

  test('transactions keep block order and carry their own index and hash', () => {
    const a = tx([schemaMsg('5')], [schemaEv('5')], { hash: 'AA'.repeat(32) })
    const b = tx([schemaMsg('6')], [schemaEv('6')], { hash: 'BB'.repeat(32) })

    const out = splitBlock(block([a, b]), none).slice(1, -1)

    expect(out.map((x) => [x.txIndex, x.txHash])).toEqual([
      [0, a.hash],
      [1, b.hash],
    ])
  })
})

describe('authz MsgExec', () => {
  test('L1203 three inner messages with distinct closing events get one batch each, origin TX', () => {
    const inner = [storeMsg('D1'), schemaMsg('7'), msg(ARCHIVE_EC, { signer: POLICY, id: '3' })]
    const events = [
      action('/cosmos.authz.v1beta1.MsgExec'),
      vpr('de', 'grant_fee_allowance', { grantee: 'x' }),
      storeEv('D1'),
      schemaEv('7'),
      vpr('ec', 'archive_ecosystem', { ecosystem_id: '3' }),
    ]

    const out = splitBlock(block([tx([authzExec(...inner)], events)]), none).slice(1, -1)

    expect(out.map((x) => x.msg?.typeUrl)).toEqual([STORE, UPDATE_SCHEMA, ARCHIVE_EC])
    expect(types(out)).toEqual([
      ['message', 'grant_fee_allowance', 'store_digest'],
      ['update_credential_schema'],
      ['archive_ecosystem'],
    ])
    for (const x of out) expect(x).toMatchObject({ origin: 'TX', proposalId: null, msgIndex: 0, signer: POLICY })
  })

  test('L1205 a closing event closes the first remaining inner message with the same type and key', () => {
    const inner = [schemaMsg('5'), schemaMsg('6'), schemaMsg('6')]

    const out = splitBlock(block([tx([authzExec(...inner)], [schemaEv('6'), schemaEv('6')])]), none).slice(1, -1)

    expect(out).toHaveLength(2)
    expect(out[0].msg).toBe(inner[1])
    expect(out[1].msg).toBe(inner[2])
  })

  test('L1205 inner messages passed over emitted nothing and get no batch', () => {
    const noop = msg(UPDATE_CORP, { signer: POLICY, corporation: 'verana1c', vs_id: '9' })
    const inner = [noop, storeMsg('D1')]

    const out = splitBlock(block([tx([authzExec(...inner)], [storeEv('D1')])]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0].msg).toBe(inner[1])
  })

  test('L1205 the key tells apart same-type messages whose events are in message order', () => {
    const inner = [storeMsg('D1'), storeMsg('D2'), storeMsg('D3')]

    const out = splitBlock(block([tx([authzExec(...inner)], [storeEv('D2'), storeEv('D3')])]), none).slice(1, -1)

    expect(out.map((x) => x.msg)).toEqual([inner[1], inner[2]])
  })

  test('a key absent from the message matches by type only', () => {
    const inner = [msg(UPDATE_CORP, { signer: POLICY, corporation: 'verana1c' })]
    const e = vpr('co', 'update_corporation', { corporation_id: '4', former_vs_id: '1', vs_id: '2' })

    const out = splitBlock(block([tx([authzExec(...inner)], [e])]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0].msg).toBe(inner[0])
  })

  describe('two MsgUpdateCorporation in one transaction', () => {
    const corpMsg = (corporation: string, vs: string) => msg(UPDATE_CORP, { signer: POLICY, corporation, vs_id: vs })
    const corpEv = (corporation: string, vs: string) =>
      vpr('co', 'update_corporation', { corporation_id: corporation, former_vs_id: '1', vs_id: vs })
    const a = corpMsg('verana1a', '10')
    const b = corpMsg('verana1b', '20')

    test.each([
      ['both emit', [a, b], [corpEv('1', '10'), corpEv('2', '20')], [a, b]],
      ['the first is a no-op', [a, b], [corpEv('2', '20')], [b]],
      ['the second is a no-op', [a, b], [corpEv('1', '10')], [a]],
      ['the order is reversed and the second is a no-op', [b, a], [corpEv('1', '10')], [a]],
      ['the order is reversed and the first is a no-op', [b, a], [corpEv('2', '20')], [b]],
    ])('%s', (_name, inner, events, want) => {
      const out = splitBlock(block([tx([authzExec(...inner)], events)]), none).slice(1, -1)

      expect(out.map((x) => x.msg)).toEqual(want)
    })
  })

  test('L1207 events no rule assigns stay in a batch with no msg', () => {
    const events = [storeEv('D1'), ev('mystery', {}, 0)]

    const out = splitBlock(block([tx([authzExec(storeMsg('D1'))], events)]), none).slice(1, -1)

    expect(out.map((x) => x.msg?.typeUrl ?? null)).toEqual([STORE, null])
    expect(types(out)).toEqual([['store_digest'], ['mystery']])
    expect(out[1]).toMatchObject({ origin: 'TX', msgIndex: 0, signer: null })
  })

  test('L1207 an x/group inner message closes on its own SDK event', () => {
    const members = msg('/cosmos.group.v1.MsgUpdateGroupMembers', { admin: POLICY, group_id: '3' })
    const events = [grp('EventUpdateGroup', { group_id: 3 }), storeEv('D1')]

    const out = splitBlock(block([tx([authzExec(members, storeMsg('D1'))], events)]), none).slice(1, -1)

    expect(out.map((x) => x.msg)).toEqual([members, expect.objectContaining({ typeUrl: STORE })])
    // R114: the signer is the field of the `cosmos.msg.v1.signer` option
    expect(out[0].signer).toBe(POLICY)
    expect(types(out)).toEqual([['cosmos.group.v1.EventUpdateGroup'], ['store_digest']])
  })

  test('L1207 MsgUpdateGroupMembers is matched by group id', () => {
    const a = msg('/cosmos.group.v1.MsgUpdateGroupMembers', { admin: POLICY, group_id: '3' })
    const b = msg('/cosmos.group.v1.MsgUpdateGroupMembers', { admin: POLICY, group_id: '4' })

    const out = splitBlock(block([tx([authzExec(a, b)], [grp('EventUpdateGroup', { group_id: 4 })])]), none).slice(
      1,
      -1
    )

    expect(out).toHaveLength(1)
    expect(out[0].msg).toBe(b)
  })

  test('A23 an authz execution by a policy keeps origin TX and no proposal id', () => {
    const e = vpr('di', 'store_digest', { digest: 'D1', vs_id: '5', msg: '{"digest":"D1"}' })

    const out = splitBlock(block([tx([authzExec(storeMsg('D1'))], [e])]), none).slice(1, -1)

    expect(out[0]).toMatchObject({ origin: 'TX', proposalId: null })
  })

  test('nested authz executions are flattened: every batch names its innermost message', () => {
    const inner = [storeMsg('D1'), authzExec(schemaMsg('7'), storeMsg('D2'))]
    const events = [storeEv('D1'), schemaEv('7'), storeEv('D2')]

    const out = splitBlock(block([tx([authzExec(...inner)], events)]), none).slice(1, -1)

    expect(out.map((x) => x.msg?.typeUrl)).toEqual([STORE, UPDATE_SCHEMA, STORE])
  })
})

describe('trailing events', () => {
  const slashMsg = msg(SLASH, { signer: POLICY, vs_id: '1', schema_id: '2', role: 1 })
  const slashEv = vpr('ac', 'slash_participation_trust_deposit', { vs_id: '1', schema_id: '2', role: 'ISSUER' })
  const revokeEv = (acc: string, vs = '1') =>
    vpr('ac', 'revoke_accreditation', { accreditation_id: acc, vs_id: vs, schema_id: '2', role: 'ISSUER' })

  test('L1206 revoke_accreditation after slash_participation_trust_deposit stays with the slash', () => {
    const events = [slashEv, ev('coin_spent', {}, 0), revokeEv('11'), revokeEv('12')]

    const out = splitBlock(block([tx([authzExec(slashMsg, storeMsg('D1'))], [...events, storeEv('D1')])]), none).slice(
      1,
      -1
    )

    expect(types(out)).toEqual([
      ['slash_participation_trust_deposit', 'coin_spent', 'revoke_accreditation', 'revoke_accreditation'],
      ['store_digest'],
    ])
    expect(out[0].msg).toBe(slashMsg)
  })

  test('L1206 a revoke of another participation after a slash closes the next revoke message', () => {
    const revokeMsg = msg(REVOKE_ACC, { signer: POLICY, id: '99' })

    const events = [slashEv, revokeEv('11'), revokeEv('99', '7')]
    const out = splitBlock(block([tx([authzExec(slashMsg, revokeMsg)], events)]), none).slice(1, -1)

    expect(types(out)).toEqual([
      ['slash_participation_trust_deposit', 'revoke_accreditation'],
      ['revoke_accreditation'],
    ])
    expect(out[1].msg).toBe(revokeMsg)
  })

  test.each([
    ['another role', { role: 'VERIFIER' }],
    ['another schema', { schema_id: '3' }],
  ])('L1206 a revoke of the same service with %s is not the slash trailer', (_name, change) => {
    const other = vpr('ac', 'revoke_accreditation', {
      accreditation_id: '99',
      vs_id: '1',
      schema_id: '2',
      role: 'ISSUER',
      ...change,
    })

    const out = splitBlock(
      block([tx([authzExec(slashMsg, storeMsg('D1'))], [slashEv, other, storeEv('D1')])]),
      none
    ).slice(1, -1)

    expect(types(out)).toEqual([['slash_participation_trust_deposit'], ['revoke_accreditation', 'store_digest']])
  })

  test('L1206 a later revoke message of the same participation closes its own event, not the slash trailer', () => {
    const revokeMsg = msg(REVOKE_ACC, { signer: POLICY, id: '99' })
    const events = [slashEv, revokeEv('11'), revokeEv('99')]

    const out = splitBlock(block([tx([authzExec(slashMsg, revokeMsg)], events)]), none).slice(1, -1)

    expect(types(out)).toEqual([
      ['slash_participation_trust_deposit', 'revoke_accreditation'],
      ['revoke_accreditation'],
    ])
    expect(out[1].msg).toBe(revokeMsg)
    expect(out[1].events[0].attrs.accreditation_id).toBe('99')
  })

  test('L1206 expire_digest of the issued digest after credential_issuance stays with the issuance', () => {
    const issue = msg(ISSUE, { signer: POLICY, schema_id: '2' })
    const issued = vpr('ac', 'credential_issuance', { exchange_id: 'x', credential_digest: 'D1' })
    const expired = (digest: string) => vpr('di', 'expire_digest', { digest, vs_id: '5', expires: 't' })
    const events = [issued, expired('D1'), expired('D2'), storeEv('D2')]

    const out = splitBlock(block([tx([authzExec(issue, storeMsg('D2'))], events)]), none).slice(1, -1)

    expect(types(out)).toEqual([
      ['credential_issuance', 'expire_digest'],
      ['expire_digest', 'store_digest'],
    ])
    expect(out[0].events[1].attrs.digest).toBe('D1')
    expect(out[1].msg?.typeUrl).toBe(STORE)
  })
})

describe('proposal executions', () => {
  const grantMsg = msg(GRANT, { signer: POLICY, corporation: 'verana1c', grantee: 'verana1d' })
  const grantEv = vpr('de', 'grant_delegate_authorization', { corporation_id: '4', delegate: 'verana1d', msg: '{}' })
  const pruned = (id: number) => grp('EventProposalPruned', { proposal_id: id, status: 'PROPOSAL_STATUS_ACCEPTED' })

  test('L1190 MsgSubmitProposal with EXEC_TRY: own events stay on the submit, inner messages are PROPOSAL batches', () => {
    const noop = msg(UPDATE_CORP, { signer: POLICY, corporation: 'verana1c', vs_id: '9' })
    const m = submit([noop, grantMsg])
    const events = [
      action(m.typeUrl),
      grp('EventSubmitProposal', { proposal_id: 9 }),
      grp('EventVote', { proposal_id: 9 }),
      grantEv,
      pruned(9),
      exec(9),
    ]

    const out = splitBlock(block([tx([m], events)]), none).slice(1, -1)

    expect(out.map((x) => [x.origin, x.proposalId, x.msg === m ? 'submit' : x.msg?.typeUrl])).toEqual([
      ['TX', null, 'submit'],
      ['PROPOSAL', '9', GRANT],
      ['TX', null, 'submit'],
    ])
    expect(types(out)).toEqual([
      ['message', 'cosmos.group.v1.EventSubmitProposal', 'cosmos.group.v1.EventVote'],
      ['grant_delegate_authorization'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
    ])
    expect(out[1]).toMatchObject({ signer: POLICY, msgIndex: 0 })
    // R114: the first proposer signs
    expect(out[0].signer).toBe(SIGNER)
  })

  test('L1190 MsgVote with EXEC_TRY runs the proposal captured by an earlier block', () => {
    const lookup = lookupOf({ '12': [grantMsg] })
    const events = [grp('EventVote', { proposal_id: 12 }), grantEv, pruned(12), exec(12)]

    const out = splitBlock(block([tx([vote(12)], events)]), lookup).slice(1, -1)

    expect(out.map((x) => [x.origin, x.proposalId, x.msg?.typeUrl])).toEqual([
      ['TX', null, '/cosmos.group.v1.MsgVote'],
      ['PROPOSAL', '12', GRANT],
      ['TX', null, '/cosmos.group.v1.MsgVote'],
    ])
  })

  test('L1190 group MsgExec has no own leading events; the closing events of its messages are PROPOSAL batches', () => {
    const lookup = lookupOf({ '5': [storeMsg('D1'), grantMsg] })
    const events = [action('/cosmos.group.v1.MsgExec'), storeEv('D1'), grantEv, pruned(5), exec(5)]

    const out = splitBlock(block([tx([groupExec(5)], events)]), lookup).slice(1, -1)

    expect(out.map((x) => [x.origin, x.proposalId, x.msg?.typeUrl])).toEqual([
      ['PROPOSAL', '5', STORE],
      ['PROPOSAL', '5', GRANT],
      ['TX', null, '/cosmos.group.v1.MsgExec'],
    ])
    expect(types(out)[0]).toEqual(['message', 'store_digest'])
  })

  test('L1190 a proposal captured earlier in the same block is found without the lookup', () => {
    const submitTx = tx([submit([grantMsg], false)], [grp('EventSubmitProposal', { proposal_id: 20 })])
    const execTx = tx([groupExec(20)], [grantEv, pruned(20), exec(20)])

    const out = splitBlock(block([submitTx, execTx]), none)

    expect(out.filter((x) => x.origin === 'PROPOSAL').map((x) => [x.proposalId, x.msg])).toEqual([['20', grantMsg]])
  })

  test('L1209 a failed proposal execution yields no message batches', () => {
    const lookup = lookupOf({ '5': [grantMsg] })
    const events = [action('/cosmos.group.v1.MsgExec'), exec(5, 'FAILURE')]

    const out = splitBlock(block([tx([groupExec(5)], events)]), lookup).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ origin: 'TX', proposalId: null })
    expect(out[0].msg?.typeUrl).toBe('/cosmos.group.v1.MsgExec')
  })

  test('L1209 a submit whose proposal did not run (NOT_RUN) stays one TX batch', () => {
    const m = submit([grantMsg])
    const events = [
      grp('EventSubmitProposal', { proposal_id: 9 }),
      grp('EventVote', { proposal_id: 9 }),
      exec(9, 'NOT_RUN'),
    ]

    const out = splitBlock(block([tx([m], events)]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ origin: 'TX', proposalId: null })
    expect(out[0].msg).toBe(m)
  })

  test('a MsgSubmitProposal without execution is one batch', () => {
    const m = submit([grantMsg], false)

    const out = splitBlock(block([tx([m], [grp('EventSubmitProposal', { proposal_id: 9 })])]), none).slice(1, -1)

    expect(out).toHaveLength(1)
    expect(out[0].msg).toBe(m)
  })

  test('a proposal that ran but is unknown fails loudly', () => {
    const events = [grantEv, exec(77)]

    expect(() => splitBlock(block([tx([groupExec(77)], events)]), none)).toThrow(/proposal 77 .* not known/)
  })

  test('A3 nested execution: the inner submit splits recursively, its messages carry the nearest EventExec', () => {
    const innerSubmit = submit([grantMsg])
    const lookup = lookupOf({ '1': [innerSubmit, storeMsg('D1')] })
    const events = [
      action('/cosmos.group.v1.MsgExec'),
      grp('EventSubmitProposal', { proposal_id: 2 }),
      grp('EventVote', { proposal_id: 2 }),
      grantEv,
      pruned(2),
      exec(2),
      storeEv('D1'),
      pruned(1),
      exec(1),
    ]

    const out = splitBlock(block([tx([groupExec(1)], events)]), lookup).slice(1, -1)

    expect(out.map((x) => [x.origin, x.proposalId, x.msg === innerSubmit ? 'inner submit' : x.msg?.typeUrl])).toEqual([
      ['PROPOSAL', '1', 'inner submit'],
      ['PROPOSAL', '2', GRANT],
      ['PROPOSAL', '1', 'inner submit'],
      ['PROPOSAL', '1', STORE],
      ['TX', null, '/cosmos.group.v1.MsgExec'],
    ])
    expect(types(out)).toEqual([
      ['message', 'cosmos.group.v1.EventSubmitProposal', 'cosmos.group.v1.EventVote'],
      ['grant_delegate_authorization'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
      ['store_digest'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
    ])
  })

  test('authz inside a proposal: the inner batches are PROPOSAL with the proposal id', () => {
    const lookup = lookupOf({ '3': [authzExec(storeMsg('D1'), schemaMsg('7'))] })
    const events = [storeEv('D1'), schemaEv('7'), pruned(3), exec(3)]

    const out = splitBlock(block([tx([groupExec(3)], events)]), lookup).slice(1, -1)

    expect(out.slice(0, 2).map((x) => [x.origin, x.proposalId, x.msg?.typeUrl])).toEqual([
      ['PROPOSAL', '3', STORE],
      ['PROPOSAL', '3', UPDATE_SCHEMA],
    ])
  })

  test('R114 the signer of a PROPOSAL batch is the executing policy named by the message', () => {
    const lookup = lookupOf({
      '5': [msg('/verana.poa.v1.MsgAddValidator', { authority: POLICY, validator_address: 'verana1v' })],
    })
    const events = [ev('add_validator', { validator: 'verana1v', tokens: '1' }, 0), exec(5)]

    const out = splitBlock(block([tx([groupExec(5)], events)]), lookup).slice(1, -1)

    expect(out[0]).toMatchObject({ origin: 'PROPOSAL', signer: POLICY })
  })

  describe('L960 the signer of a PROPOSAL batch is the executing group policy', () => {
    const OTHER = 'verana1otherpolicy'
    const bare = msg(GRANT, { corporation: 'verana1c', grantee: 'verana1d' })
    const members = msg('/cosmos.group.v1.MsgUpdateGroupMembers', { admin: OTHER, group_id: '3' })
    const membersEv = grp('EventUpdateGroup', { group_id: 3 })
    const proposalSigners = (out: ReturnType<typeof splitBlock>) =>
      out.filter((x) => x.origin === 'PROPOSAL').map((x) => x.signer)

    test('a message with no signer, authority or validator_address field gets the policy', () => {
      const out = splitBlock(
        block([tx([groupExec(5)], [grantEv, pruned(5), exec(5)])]),
        lookupOf({ '5': [bare] }, POLICY)
      )

      expect(out.find((x) => x.origin === 'PROPOSAL')).toMatchObject({ proposalId: '5', signer: POLICY })
    })

    test('an x/group message (admin field) gets the policy', () => {
      const out = splitBlock(
        block([tx([groupExec(5)], [membersEv, pruned(5), exec(5)])]),
        lookupOf({ '5': [members] }, POLICY)
      )

      expect(out.find((x) => x.origin === 'PROPOSAL')).toMatchObject({ proposalId: '5', signer: POLICY })
    })

    test('the policy wins over a signer field of the inner message', () => {
      const out = splitBlock(
        block([tx([groupExec(5)], [grantEv, pruned(5), exec(5)])]),
        lookupOf({ '5': [msg(GRANT, { signer: OTHER, corporation: 'verana1c', grantee: 'verana1d' })] }, POLICY)
      )

      expect(proposalSigners(out)).toEqual([POLICY])
    })

    test('an unknown policy falls back to the message signer fields', () => {
      const out = splitBlock(
        block([tx([groupExec(5)], [grantEv, pruned(5), exec(5)])]),
        lookupOf({ '5': [msg(GRANT, { signer: OTHER, corporation: 'verana1c', grantee: 'verana1d' })] })
      )

      expect(proposalSigners(out)).toEqual([OTHER])
    })

    test('a TX batch keeps the message signer', () => {
      const second = vpr('de', 'grant_delegate_authorization', { corporation_id: '4', delegate: 'verana1d' }, 1)
      const out = splitBlock(block([tx([storeMsg('D1'), bare], [storeEv('D1'), second])]), none)

      expect(out.filter((x) => x.msg).map((x) => [x.origin, x.signer])).toEqual([
        ['TX', POLICY],
        ['TX', null],
      ])
    })

    test('every inner message of a proposal gets the policy', () => {
      const events = [grantEv, membersEv, pruned(5), exec(5)]
      const out = splitBlock(block([tx([groupExec(5)], events)]), lookupOf({ '5': [bare, members] }, POLICY))

      expect(proposalSigners(out)).toEqual([POLICY, POLICY])
    })

    test('an authz MsgExec inside a proposal: its inner messages carry the policy', () => {
      const lookup = lookupOf({ '3': [authzExec(storeMsg('D1'), bare)] }, OTHER)
      const events = [storeEv('D1'), grantEv, pruned(3), exec(3)]

      const out = splitBlock(block([tx([groupExec(3)], events)]), lookup)

      expect(proposalSigners(out)).toEqual([OTHER, OTHER])
    })

    test('a nested proposal: its messages carry its own policy, the outer ones the outer policy', () => {
      const nested = msg(
        '/cosmos.group.v1.MsgSubmitProposal',
        { group_policy_address: OTHER, proposers: [SIGNER], exec: 1 },
        [bare]
      )
      const lookup = lookupOf({ '1': [nested, storeMsg('D1')] }, POLICY)
      const events = [
        action('/cosmos.group.v1.MsgExec'),
        grp('EventSubmitProposal', { proposal_id: 2 }),
        grp('EventVote', { proposal_id: 2 }),
        grantEv,
        pruned(2),
        exec(2),
        storeEv('D1'),
        pruned(1),
        exec(1),
      ]

      const out = splitBlock(block([tx([groupExec(1)], events)]), lookup).slice(1, -1)

      expect(out.map((x) => [x.origin, x.proposalId, x.signer])).toEqual([
        ['PROPOSAL', '1', POLICY],
        ['PROPOSAL', '2', OTHER],
        ['PROPOSAL', '1', POLICY],
        ['PROPOSAL', '1', POLICY],
        ['TX', null, SIGNER],
      ])
    })

    test('a proposal submitted and executed in the same transaction takes the policy of its submit', () => {
      const m = msg(
        '/cosmos.group.v1.MsgSubmitProposal',
        { group_policy_address: OTHER, proposers: [SIGNER], exec: 1 },
        [bare]
      )
      const events = [
        grp('EventSubmitProposal', { proposal_id: 9 }),
        grp('EventVote', { proposal_id: 9 }),
        grantEv,
        pruned(9),
        exec(9),
      ]

      const out = splitBlock(block([tx([m], events)]), none)

      expect(out.find((x) => x.origin === 'PROPOSAL')).toMatchObject({ proposalId: '9', signer: OTHER })
    })
  })
})
