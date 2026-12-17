import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import {
  allEvents,
  archiveSchema,
  batchBySeq,
  block,
  deepFreeze,
  EXEC_TRY,
  endEv,
  ev,
  msg,
  NO_PROPOSALS,
  sdk,
  T,
  tx,
  types,
  USER,
  updateVs,
  vpr,
  withEvents,
} from './_fixtures'
import { under } from './_stubs'

const split = (b: ReturnType<typeof block>) => under.splitBlock(b, NO_PROPOSALS)

describe('splitBlock: batches per (tx, msg_index)', () => {
  test('L1197 one batch per msg_index, each carrying its top-level message', () => {
    const messages = [updateVs(7), archiveSchema(3)]
    const e0 = vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)
    const e1 = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 1)
    const out = withEvents(split(block({ txs: [tx({ messages, events: [e0, e1] })] })))

    expect(out).toHaveLength(2)
    expect(out.map((b) => b.msgIndex)).toEqual([0, 1])
    expect(out[0].msg).toEqual(messages[0])
    expect(out[1].msg).toEqual(messages[1])
    for (const b of out) {
      expect(b.origin).toBe('TX')
      expect(b.ante).toBe(false)
      expect(b.failed).toBe(false)
      expect(b.txIndex).toBe(0)
      expect(b.proposalId).toBeNull()
    }
  })

  test('L1197 the batch carries the hash and index of its transaction', () => {
    const t = tx({
      index: 3,
      messages: [updateVs(7)],
      events: [vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)],
    })
    const [b] = withEvents(split(block({ txs: [t] })))

    expect(b.txIndex).toBe(3)
    expect(b.txHash).toBe(t.hash)
  })

  test('L1197 events of one message stay in one batch in emission order', () => {
    const a = vpr('ac', 'revoke_accreditation', { accreditation_id: '4' }, 0)
    const b = vpr('ac', 'slash_participation_trust_deposit', { vs_id: '7' }, 0)
    const c = vpr('ac', 'revoke_accreditation', { accreditation_id: '5' }, 0)
    const out = withEvents(split(block({ txs: [tx({ messages: [msg(T.slash)], events: [b, a, c] })] })))

    expect(out).toHaveLength(1)
    expect(out[0].events.map((e) => e.seq)).toEqual([b.seq, a.seq, c.seq])
  })

  test('L1197 child events come before the event that carries the entity id and stay in its batch', () => {
    const events = [
      sdk('cosmos.group.v1.EventCreateGroup', { group_id: '"3"' }, 0),
      sdk('cosmos.group.v1.EventCreateGroupPolicy', { address: '"verana1p"' }, 0),
      sdk('transfer', { amount: '5uvna' }, 0),
      vpr('co', 'create_corporation', { corporation_id: '9' }, 0),
    ]
    const out = withEvents(split(block({ txs: [tx({ messages: [msg(T.createCorporation)], events })] })))

    expect(out).toHaveLength(1)
    expect(types(out[0])).toEqual(events.map((e) => e.type))
  })

  test('L1197 a message that emitted nothing yields no events batch, the others keep their msg_index', () => {
    const messages = [updateVs(1), updateVs(2), archiveSchema(3)]
    const e = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 2)
    const out = withEvents(split(block({ txs: [tx({ messages, events: [e] })] })))

    expect(out).toHaveLength(1)
    expect(out[0].msgIndex).toBe(2)
    expect(out[0].msg).toEqual(messages[2])
  })

  test('L1197 a later msg_index never joins an earlier batch', () => {
    const e0 = sdk('transfer', {}, 0)
    const e1 = vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 1)
    const e2 = sdk('transfer', {}, 1)
    const out = split(block({ txs: [tx({ messages: [msg(T.send), updateVs(7)], events: [e0, e1, e2] })] }))

    expect(batchBySeq(out, e0).msgIndex).toBe(0)
    expect(batchBySeq(out, e1)).toBe(batchBySeq(out, e2))
    expect(batchBySeq(out, e1).msgIndex).toBe(1)
  })

  test('L960 the batch signer is the signer, authority or validator_address of the message', () => {
    const signerOf = (typeUrl: string, value: Record<string, unknown>) => {
      const m = msg(typeUrl, value)
      const out = withEvents(split(block({ txs: [tx({ messages: [m], events: [sdk('some_event', {}, 0)] })] })))
      return out[0].signer
    }
    const account = toBech32('verana', new Uint8Array(20).fill(1))
    const valoper = toBech32('veranavaloper', new Uint8Array(20).fill(2))

    expect([
      signerOf('/verana.ac.v1.MsgRenewOnboarding', { signer: account }),
      signerOf('/cosmos.bank.v1beta1.MsgUpdateParams', { authority: account }),
      signerOf('/cosmos.distribution.v1beta1.MsgWithdrawValidatorCommission', { validatorAddress: valoper }),
    ]).toEqual([account, account, toBech32('verana', new Uint8Array(20).fill(2))])
  })
})

describe('splitBlock: ante events (L954-956)', () => {
  const feeEvents = () => [
    sdk('use_feegrant', { granter: 'verana1g', grantee: 'verana1u' }),
    sdk('tx', { fee: '100uvna', fee_payer: 'verana1g' }),
  ]

  test('L954 events with no msg_index form an ante batch of origin TX with no message', () => {
    const t = tx({
      index: 2,
      messages: [updateVs(7)],
      events: [...feeEvents(), vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)],
    })
    const out = split(block({ txs: [t] }))
    const ante = out.filter((b) => b.ante)

    expect(ante).toHaveLength(1)
    expect(ante[0].origin).toBe('TX')
    expect(ante[0].msgIndex).toBeNull()
    expect(ante[0].msg).toBeNull()
    expect(ante[0].txIndex).toBe(2)
    expect(ante[0].txHash).toBe(t.hash)
    expect(ante[0].failed).toBe(false)
    expect(types(ante[0])).toEqual(['use_feegrant', 'tx'])
  })

  test('L955 the ante batch has no signer and no proposal', () => {
    const out = split(block({ txs: [tx({ messages: [updateVs(7)], events: feeEvents() })] }))
    const ante = out.find((b) => b.ante)

    expect(ante?.signer).toBeNull()
    expect(ante?.proposalId).toBeNull()
  })

  test('L956 the ante batch comes before the message batches of its transaction', () => {
    const t = tx({
      messages: [updateVs(7), archiveSchema(3)],
      events: [
        ...feeEvents(),
        vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0),
        vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 1),
      ],
    })
    const out = withEvents(split(block({ txs: [t] })))

    expect(out.map((b) => [b.ante, b.msgIndex])).toEqual([
      [true, null],
      [false, 0],
      [false, 1],
    ])
  })

  test('L954 a message batch never holds an event without msg_index', () => {
    const fee = feeEvents()
    const t = tx({
      messages: [updateVs(7)],
      events: [...fee, vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)],
    })
    const out = split(block({ txs: [t] }))

    for (const e of fee) expect(batchBySeq(out, e).ante).toBe(true)
  })
})

describe('splitBlock: processing order (L797, L5167)', () => {
  const full = () => {
    const pre = ev('pre_event', {}, { mode: null })
    const begin = ev('begin_event', {}, { mode: 'BeginBlock' })
    const a0 = sdk('tx', { fee: '1uvna' })
    const m0 = vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)
    const m1 = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 1)
    const b0 = sdk('tx', { fee: '2uvna' })
    const n0 = vpr('vs', 'update_verifiable_service', { vs_id: '8' }, 0)
    const end = endEv('close_epoch', { epoch: '1' }, 'td')
    const blk = block({
      preBlock: [pre],
      beginBlock: [begin],
      endBlock: [end],
      txs: [
        tx({ index: 0, messages: [updateVs(7), archiveSchema(3)], events: [a0, m0, m1] }),
        tx({ index: 1, messages: [updateVs(8)], events: [b0, n0] }),
      ],
    })
    return { blk, pre, begin, a0, m0, m1, b0, n0, end }
  }

  test('L797 per transaction: ante, then the messages in msg_index order; then the next transaction', () => {
    const { blk } = full()
    const out = withEvents(split(blk)).filter((b) => b.origin === 'TX')

    expect(out.map((b) => [b.txIndex, b.ante, b.msgIndex])).toEqual([
      [0, true, null],
      [0, false, 0],
      [0, false, 1],
      [1, true, null],
      [1, false, 0],
    ])
  })

  test('L5167 end-block events come after every transaction batch', () => {
    const { blk, end } = full()
    const out = split(blk)
    const at = out.findIndex((b) => b.events.some((e) => e.seq === end.seq))

    expect(at).toBe(out.length - 1)
    expect(out.slice(0, at).every((b) => !b.events.some((e) => e.type === 'close_epoch'))).toBe(true)
  })

  test('L1197 the end-block batch has origin END_BLOCK and no tx, message or signer', () => {
    const { blk, end } = full()
    const b = batchBySeq(split(blk), end)

    expect(b.origin).toBe('END_BLOCK')
    expect(b.txIndex).toBeNull()
    expect(b.txHash).toBeNull()
    expect(b.msgIndex).toBeNull()
    expect(b.msg).toBeNull()
    expect(b.signer).toBeNull()
    expect(b.proposalId).toBeNull()
    expect(b.ante).toBe(false)
    expect(b.failed).toBe(false)
  })

  test('L1197 end-block events keep their emission order', () => {
    const e1 = endEv('close_epoch', { epoch: '1' }, 'td')
    const e2 = endEv('pay_validator', { epoch: '1' }, 'ds')
    const e3 = endEv('close_epoch', { epoch: '2' }, 'td')
    const b = batchBySeq(split(block({ endBlock: [e1, e2, e3] })), e1)

    expect(b.events.map((e) => e.seq)).toEqual([e1.seq, e2.seq, e3.seq])
  })

  test('L797 (ruling) BeginBlock events are processed before the transactions, origin END_BLOCK', () => {
    const { blk, begin, m0 } = full()
    const out = split(blk)
    const bb = batchBySeq(out, begin)

    expect(bb.origin).toBe('END_BLOCK')
    expect(out.indexOf(bb)).toBeLessThan(out.indexOf(batchBySeq(out, m0)))
  })

  test('L797 (ruling) PreBlock events come first, as a separate batch of origin END_BLOCK', () => {
    const { blk, pre, begin } = full()
    const out = withEvents(split(blk))
    const pb = batchBySeq(out, pre)

    expect(out[0]).toBe(pb)
    expect(pb.origin).toBe('END_BLOCK')
    expect(pb.ante).toBe(false)
    expect(pb).not.toBe(batchBySeq(out, begin))
  })

  test('L797 a block with no events yields no event', () => {
    expect(allEvents(split(block({ txs: [tx({ messages: [], events: [] })] })))).toEqual([])
    expect(allEvents(split(block()))).toEqual([])
  })

  test('L1197 every event of the block is in exactly one batch', () => {
    const { blk } = full()
    const seqs = allEvents(split(blk)).map((e) => e.seq)
    const expected = [...blk.preBlock, ...blk.beginBlock, ...blk.txs.flatMap((t) => t.events), ...blk.endBlock].map(
      (e) => e.seq
    )

    expect([...seqs].sort((a, b) => a - b)).toEqual([...expected].sort((a, b) => a - b))
  })

  test('the input block is not mutated and the result is deterministic', () => {
    const { blk } = full()
    deepFreeze(blk)

    expect(split(blk)).toEqual(split(blk))
  })
})

describe('splitBlock: events the indexer does not know', () => {
  test('L1197 non-VPR events never fail the split and stay in their batch', () => {
    const stray = sdk('foo.bar.v1.EventSomething', { x: 'y' }, 0)
    const bank = sdk('coin_spent', { spender: USER, amount: '5uvna' }, 0)
    const out = split(block({ txs: [tx({ messages: [msg(T.send)], events: [stray, bank] })] }))

    expect(batchBySeq(out, stray)).toBe(batchBySeq(out, bank))
    expect(batchBySeq(out, stray).msgIndex).toBe(0)
  })

  test('L1176 an unknown event type in the end block does not fail the split', () => {
    const e = endEv('unheard_of', {}, 'zz')

    expect(() => split(block({ endBlock: [e] }))).not.toThrow()
    expect(batchBySeq(split(block({ endBlock: [e] })), e).origin).toBe('END_BLOCK')
  })

  test('an unknown event of a signed message does not fail the split', () => {
    const e = vpr('ac', 'a_future_event', {}, 0)

    expect(() => split(block({ txs: [tx({ messages: [msg(T.slash)], events: [e] })] }))).not.toThrow()
  })
})

describe('splitBlock: failed transactions (L3791, L1209)', () => {
  const failed = () => {
    const fee = sdk('tx', { fee: '100uvna', fee_payer: 'verana1g' })
    const grant = sdk('use_feegrant', { granter: 'verana1g', grantee: USER })
    return { fee, grant, t: tx({ index: 1, code: 5, messages: [updateVs(7)], events: [fee, grant] }) }
  }

  test('L3791 a failed transaction keeps its ante events in a batch marked failed', () => {
    const { fee, grant, t } = failed()
    const out = split(block({ txs: [t] }))
    const ante = batchBySeq(out, fee)

    expect(ante).toBe(batchBySeq(out, grant))
    expect(ante.ante).toBe(true)
    expect(ante.failed).toBe(true)
    expect(ante.origin).toBe('TX')
    expect(ante.msg).toBeNull()
    expect(ante.msgIndex).toBeNull()
    expect(ante.txHash).toBe(t.hash)
  })

  test('L1209 a failed transaction yields no message batch with events', () => {
    const { t } = failed()
    const out = withEvents(split(block({ txs: [t] })))

    expect(out.filter((b) => !b.ante)).toEqual([])
  })

  test('L1209 a failed authz execution leaves no events of its messages', () => {
    const fee = sdk('tx', { fee: '100uvna' })
    const t = tx({ code: 11, messages: [msg(T.authzExec, { grantee: USER }, [updateVs(7)])], events: [fee] })
    const out = withEvents(split(block({ txs: [t] })))

    expect(out).toHaveLength(1)
    expect(out[0].ante).toBe(true)
    expect(out[0].failed).toBe(true)
  })

  test('L3791 (ruling) every batch of a failed transaction is marked failed, none runs a module handler', () => {
    const fee = sdk('tx', { fee: '100uvna' })
    const stray = vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)
    const out = withEvents(split(block({ txs: [tx({ code: 5, messages: [updateVs(7)], events: [fee, stray] })] })))

    expect(out.length).toBeGreaterThan(0)
    expect(out.every((b) => b.failed)).toBe(true)
  })

  test('L3791 a failed transaction does not mark the transactions around it', () => {
    const ok = (i: number, vsId: number) =>
      tx({
        index: i,
        messages: [updateVs(vsId)],
        events: [vpr('vs', 'update_verifiable_service', { vs_id: String(vsId) }, 0)],
      })
    const { t } = failed()
    const out = withEvents(split(block({ txs: [ok(0, 6), { ...t, index: 1 }, ok(2, 8)] })))

    expect(out.map((b) => [b.txIndex, b.failed])).toEqual([
      [0, false],
      [1, true],
      [2, false],
    ])
  })

  test('L3791 a successful transaction has no batch marked failed', () => {
    const t = tx({
      messages: [updateVs(7)],
      events: [sdk('tx', {}), vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 0)],
    })

    expect(split(block({ txs: [t] })).some((b) => b.failed)).toBe(false)
  })
})

describe('splitBlock: exec flag without execution', () => {
  test('L1190 a proposal submitted with EXEC_TRY that is not executed leaves no PROPOSAL batch', () => {
    const inner = [updateVs(7)]
    const events = [
      sdk('cosmos.group.v1.EventSubmitProposal', { proposal_id: '"5"' }, 0),
      sdk('cosmos.group.v1.EventVote', { proposal_id: '"5"' }, 0),
    ]
    const m = msg(T.groupSubmit, { groupPolicyAddress: 'verana1p', exec: EXEC_TRY }, inner)
    const out = split(block({ txs: [tx({ messages: [m], events })] }))

    expect(out.some((b) => b.origin === 'PROPOSAL')).toBe(false)
  })
})
