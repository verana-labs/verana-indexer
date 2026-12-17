import { describe, expect, test } from '@jest/globals'
import { captureProposals } from '../../../../src/core/batch/capture'
import { splitBlock } from '../../../../src/core/batch/split'
import { loadBlock, loadProposals, lookupOf, types } from '../../../fixtures/core/batch/build'

const none = lookupOf()
const middle = <T>(list: T[]): T[] => list.slice(1, -1)

describe('recorded blocks (smoke chain, node 8c248077)', () => {
  test('block 292: authz MsgExec of a MsgStoreDigest is one TX batch, the end block events follow', () => {
    const out = splitBlock(loadBlock('authz_store_digest_292'), none)

    expect(out.map((b) => [b.origin, b.ante, b.msg?.typeUrl ?? null])).toEqual([
      ['END_BLOCK', false, null],
      ['TX', true, null],
      ['TX', false, '/verana.di.v1.MsgStoreDigest'],
      ['END_BLOCK', false, null],
    ])
    expect(types(out)[2]).toEqual(['message', 'store_digest'])
    expect(types(out)[3]).toEqual(['pay_validator', 'coin_spent', 'burn', 'close_epoch', 'close_epoch'])
    expect(out[3].events.every((e) => e.mode === 'EndBlock')).toBe(true)
  })

  test('block 377: group MsgExec of proposal 50 runs its slash as a PROPOSAL batch', () => {
    const proposals = loadProposals()

    const out = middle(splitBlock(loadBlock('group_exec_377'), lookupOf(proposals)))

    expect(out.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl ?? null, b.ante])).toEqual([
      ['TX', null, null, true],
      ['PROPOSAL', '50', '/verana.td.v1.MsgSlashTrustDeposit', false],
      ['TX', null, '/cosmos.group.v1.MsgExec', false],
    ])
    expect(types(out).slice(1)).toEqual([
      ['message', 'slash_trust_deposit'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
    ])
    expect(out[1].signer).toBe(JSON.parse(out[1].events[1].attrs.msg).signer)
  })

  test('blocks 100 and 101: a submit (NOT_RUN) is captured, the later vote executes it', () => {
    const submitBlock = loadBlock('submit_exec_not_run_100')
    const first = middle(splitBlock(submitBlock, none))
    expect(first.filter((b) => !b.ante).map((b) => [b.origin, b.msg?.typeUrl])).toEqual([
      ['TX', '/cosmos.group.v1.MsgSubmitProposal'],
    ])

    const captured = captureProposals(submitBlock)
    const lookup = { proposal: (id: string) => captured.get(id) ?? null }
    const out = middle(splitBlock(loadBlock('vote_exec_101'), lookup)).filter((b) => !b.ante)

    expect(out.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl])).toEqual([
      ['TX', null, '/cosmos.group.v1.MsgVote'],
      ['PROPOSAL', '12', '/verana.de.v1.MsgGrantDelegateAuthorization'],
      ['TX', null, '/cosmos.group.v1.MsgVote'],
    ])
    expect(types(out)).toEqual([
      ['message', 'cosmos.group.v1.EventVote'],
      ['grant_delegate_authorization'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
    ])
  })

  test('block 281: a vote runs a MsgRegisterVerifiableService; the bank events before its event stay with it', () => {
    const out = middle(splitBlock(loadBlock('vote_exec_281'), lookupOf(loadProposals()))).filter((b) => !b.ante)

    expect(out.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl])).toEqual([
      ['TX', null, '/cosmos.group.v1.MsgVote'],
      ['PROPOSAL', '38', '/verana.vs.v1.MsgRegisterVerifiableService'],
      ['TX', null, '/cosmos.group.v1.MsgVote'],
    ])
    expect(types(out)[1]).toEqual(['coin_spent', 'coin_received', 'transfer', 'message', 'register_verifiable_service'])
  })

  test('block 19: a submit with EXEC_TRY that did not run (NOT_RUN) is one TX batch', () => {
    const out = middle(splitBlock(loadBlock('submit_exec_not_run_19'), none)).filter((b) => !b.ante)

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ origin: 'TX', proposalId: null })
    expect(out[0].msg?.typeUrl).toBe('/cosmos.group.v1.MsgSubmitProposal')
  })

  test('block 31: a group MsgExec whose execution failed yields no message batches', () => {
    const out = middle(splitBlock(loadBlock('group_exec_failed_31'), none)).filter((b) => !b.ante)

    expect(out).toHaveLength(1)
    expect(out[0].msg?.typeUrl).toBe('/cosmos.group.v1.MsgExec')
    expect(types(out)[0]).toEqual(['message', 'cosmos.group.v1.EventExec'])
  })

  test('block 337: a failed transaction paid by a fee granter has only its flagged ante batch', () => {
    const b = loadBlock('failed_tx_fee_granter_337')
    expect(b.txs[0].code).toBe(1121)

    const out = middle(splitBlock(b, none))

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ ante: true, failed: true, msg: null, origin: 'TX' })
    expect(out[0].events.map((e) => e.type)).toContain('use_feegrant')
  })

  test('block 664: two MsgCreateCorporation get one batch each with their group events first', () => {
    const out = middle(splitBlock(loadBlock('two_corporations_664'), none)).filter((b) => !b.ante)

    expect(out.map((b) => b.msgIndex)).toEqual([0, 1])
    for (const b of out) {
      expect(b.msg?.typeUrl).toBe('/verana.co.v1.MsgCreateCorporation')
      expect(b.events[b.events.length - 1].type).toBe('create_corporation')
      expect(b.events.map((e) => e.type)).toContain('cosmos.group.v1.EventCreateGroup')
    }
  })

  test('blocks 27, 28 and 37: council proposal nesting (a submit inside a submit, a vote inside a submit)', () => {
    const b27 = loadBlock('nested_submit_27')
    const captured = captureProposals(b27)
    expect([...captured.keys()]).toEqual(['2', '3'])
    expect(captured.get('3')?.messages.map((m) => m.typeUrl)).toEqual(['/verana.vs.v1.MsgUpdateParams'])

    const out27 = middle(splitBlock(b27, none)).filter((b) => !b.ante)
    expect(out27.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl])).toEqual([
      ['TX', null, '/cosmos.group.v1.MsgSubmitProposal'],
      ['PROPOSAL', '2', '/cosmos.group.v1.MsgSubmitProposal'],
      ['TX', null, '/cosmos.group.v1.MsgSubmitProposal'],
    ])
    expect(types(out27)).toEqual([
      ['message', 'cosmos.group.v1.EventSubmitProposal', 'cosmos.group.v1.EventVote'],
      ['cosmos.group.v1.EventSubmitProposal'],
      ['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'],
    ])

    const out28 = middle(splitBlock(loadBlock('submit_inner_vote_28'), none)).filter((b) => !b.ante)
    expect(out28.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl])).toEqual([
      ['TX', null, '/cosmos.group.v1.MsgSubmitProposal'],
      ['PROPOSAL', '4', '/cosmos.group.v1.MsgVote'],
      ['TX', null, '/cosmos.group.v1.MsgSubmitProposal'],
    ])
    expect(types(out28)[1]).toEqual(['cosmos.group.v1.EventVote'])

    const lookup = { proposal: (id: string) => captured.get(id) ?? null }
    const out37 = middle(splitBlock(loadBlock('group_exec_update_params_37'), lookup)).filter((b) => !b.ante)
    expect(out37.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl])).toEqual([
      ['PROPOSAL', '3', '/verana.vs.v1.MsgUpdateParams'],
      ['TX', null, '/cosmos.group.v1.MsgExec'],
    ])
    expect(types(out37)[0]).toEqual(['message', 'update_module_parameters'])
  })
})
