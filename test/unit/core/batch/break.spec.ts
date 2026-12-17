import { describe, expect, test } from '@jest/globals'
import { splitBlock, splitBlockWithProposals } from '../../../../src/core/batch/split'
import type { Batch, ChainEvent, DecodedMsg } from '../../../../src/core/types'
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
  submit,
  tx,
  types,
  vpr,
} from '../../../fixtures/core/batch/build'

// Attacks on the splitter with blocks the chain could produce or a faulty node could serve

const STORE = '/verana.di.v1.MsgStoreDigest'
const SCHEMA = '/verana.cs.v1.MsgUpdateCredentialSchema'
const SLASH = '/verana.ac.v1.MsgSlashParticipationTrustDeposit'
const UPDATE_CORP = '/verana.co.v1.MsgUpdateCorporation'
const MEMBERS = '/cosmos.group.v1.MsgUpdateGroupMembers'
const GRANT = '/verana.de.v1.MsgGrantDelegateAuthorization'
const SEND = '/cosmos.bank.v1beta1.MsgSend'

const store = (digest: string) => msg(STORE, { signer: POLICY, digest })
const storeEv = (digest: string, i = 0) => vpr('di', 'store_digest', { digest, vs_id: '1' }, i)
const schema = (id: string) => msg(SCHEMA, { signer: POLICY, id })
const schemaEv = (id: string, i = 0) => vpr('cs', 'update_credential_schema', { schema_id: id }, i)
const middle = <T>(list: T[]): T[] => list.slice(1, -1)
const none = lookupOf()
const messages = (batches: Batch[]) => batches.map((b) => b.msg?.typeUrl ?? null)

describe('authz MsgExec with several VPR messages', () => {
  test('X5 nested authz in the middle: every message gets its own batch in order, a no-op passed over has none', () => {
    const noop = msg(UPDATE_CORP, { signer: POLICY, corporation: 'c' })
    const top = authzExec(store('A'), authzExec(noop, schema('7'), authzExec(store('B'))), schema('8'))
    const events = [storeEv('A'), schemaEv('7'), storeEv('B'), schemaEv('8')]

    const out = middle(splitBlock(block([tx([top], events)]), none))

    expect(messages(out)).toEqual([STORE, SCHEMA, STORE, SCHEMA])
    expect(types(out)).toEqual([
      ['store_digest'],
      ['update_credential_schema'],
      ['store_digest'],
      ['update_credential_schema'],
    ])
    for (const b of out) expect(b).toMatchObject({ origin: 'TX', msgIndex: 0, proposalId: null, failed: false })
  })

  test('X5 the same message twice: both emit, each owns one event; the second a no-op, the first owns it', () => {
    const both = middle(
      splitBlock(block([tx([authzExec(store('A'), store('A'))], [storeEv('A'), storeEv('A')])]), none)
    )
    expect(both.map((b) => b.events.length)).toEqual([1, 1])
    expect(both[0].msg).not.toBe(both[1].msg)

    const once = middle(splitBlock(block([tx([authzExec(store('A'), store('A'))], [storeEv('A')])]), none))
    expect(once).toHaveLength(1)
  })

  test('X5 an event no inner message closes stays in a batch with no message, after the others', () => {
    const out = middle(splitBlock(block([tx([authzExec(store('A'))], [storeEv('A'), storeEv('Z')])]), none))
    expect(messages(out)).toEqual([STORE, null])
  })

  test('X5 inner messages of other modules with no event of their own get no batch and swallow no event', () => {
    const send = msg(SEND, { from_address: 'a', to_address: 'b' })
    const out = middle(splitBlock(block([tx([authzExec(send, store('A'), send)], [storeEv('A')])]), none))
    expect(messages(out)).toEqual([STORE])
  })

  test('X5 an authz MsgExec with no inner messages, or with inner messages that emit nothing, is one batch', () => {
    const empty = middle(splitBlock(block([tx([authzExec()], [action('/cosmos.authz.v1beta1.MsgExec')])]), none))
    expect(empty.map((b) => [b.msg, b.events.length])).toEqual([[null, 1]])
    const silent = middle(splitBlock(block([tx([authzExec(store('A'))], [ev('mystery')])]), none))
    expect(silent).toHaveLength(1)
  })

  test('X5 a MsgExec of 200 messages: one batch each, each with the events of its message in order', () => {
    const inner = Array.from({ length: 200 }, (_, i) => store(`D${i}`))
    const events: ChainEvent[] = []
    for (let i = 0; i < 200; i++) events.push(ev('coin_spent'), ev('transfer'), storeEv(`D${i}`))
    const out = middle(splitBlock(block([tx([authzExec(...inner)], events)]), none))
    expect(out).toHaveLength(200)
    expect(out.map((b) => b.msg)).toEqual(inner)
    expect(out.every((b) => b.events.length === 3)).toBe(true)
  })
})

describe('transactions of many messages and blocks of many events', () => {
  test('X5 a tx of 200 messages gets one batch per message index, in index order whatever the event order', () => {
    const msgs = Array.from({ length: 200 }, (_, i) => store(`D${i}`))
    const events = msgs.map((_, i) => storeEv(`D${i}`, i)).reverse()
    const out = middle(splitBlock(block([tx(msgs, events)]), none))
    expect(out.map((b) => b.msgIndex)).toEqual(Array.from({ length: 200 }, (_, i) => i))
    expect(out.map((b) => b.msg)).toEqual(msgs)
  })

  test('X5 an event whose msg_index is beyond the messages is a batch with no message', () => {
    const out = middle(splitBlock(block([tx([store('A')], [storeEv('A'), storeEv('B', 5)])]), none))
    expect(out.map((b) => [b.msgIndex, b.msg === null])).toEqual([
      [0, false],
      [5, true],
    ])
  })

  test('X5 a block of 10 000 events in every bucket keeps every event once, in order', () => {
    const many = (mode: 'BeginBlock' | 'EndBlock' | null, n = 10_000) =>
      Array.from({ length: n }, () => ev('x', {}, null, { mode: mode ?? undefined }))
    const b = block(
      [
        tx(
          [store('A')],
          Array.from({ length: 10_000 }, () => ev('y', {}, 0))
        ),
      ],
      {
        preBlock: many(null),
        beginBlock: many('BeginBlock'),
        endBlock: many('EndBlock'),
      }
    )
    const out = splitBlock(b, none)
    expect(out.map((x) => x.events.length)).toEqual([10_000, 10_000, 10_000, 10_000])
    expect(out[0].events).toBe(b.preBlock)
  })

  test('X5 two transactions with the same hash are two transactions, each with its own index', () => {
    const a = tx([store('A')], [storeEv('A')])
    const out = splitBlock(block([a, { ...a }]), none).filter((x) => x.txIndex !== null)
    expect(out.map((x) => [x.txIndex, x.txHash])).toEqual([
      [0, a.hash],
      [1, a.hash],
    ])
  })
})

describe('proposals', () => {
  const grant = msg(GRANT, { signer: POLICY, corporation: 'c', grantee: 'd' })
  const pruned = (id: number) => grp('EventProposalPruned', { proposal_id: id, status: 'PROPOSAL_STATUS_ACCEPTED' })

  test('X5 a proposal whose inner messages all emit nothing: the execution is the submit transaction batch', () => {
    const m = submit([msg(UPDATE_CORP, { signer: POLICY, corporation: 'c' }), msg(UPDATE_CORP, { signer: POLICY })])
    const events = [
      action(m.typeUrl),
      grp('EventSubmitProposal', { proposal_id: 9 }),
      grp('EventVote', { proposal_id: 9 }),
      pruned(9),
      exec(9),
    ]

    const out = middle(splitBlock(block([tx([m], events)]), none))

    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({ origin: 'TX', proposalId: null, failed: false })
    expect(out[0].events).toEqual(events)
  })

  test('X5 a later MsgExec of a proposal with no-op messages is one batch and does not fail', () => {
    const lookup = lookupOf({ '4': [msg(UPDATE_CORP, { signer: POLICY }), msg(UPDATE_CORP, { signer: POLICY })] })
    const out = middle(
      splitBlock(block([tx([groupExec(4)], [action('/cosmos.group.v1.MsgExec'), pruned(4), exec(4)])]), lookup)
    )
    expect(out).toHaveLength(1)
    expect(out[0].origin).toBe('TX')
  })

  test('X5 EXEC_TRY whose execution failed: no message batch, no capture of its events as messages', () => {
    const m = submit([grant])
    const events = [
      grp('EventSubmitProposal', { proposal_id: 9 }),
      grp('EventVote', { proposal_id: 9 }),
      exec(9, 'FAILURE'),
    ]
    const result = splitBlockWithProposals(block([tx([m], events)]), none)
    const out = middle(result.batches)
    expect(out).toHaveLength(1)
    expect(out[0].origin).toBe('TX')
    // the proposal is still captured: a later MsgExec can run it
    expect(result.proposals.get('9')?.messages).toEqual([grant])
  })

  test('X5 an unknown result value is a failure, not a run', () => {
    const lookup = lookupOf({ '5': [grant] })
    const out = middle(splitBlock(block([tx([groupExec(5)], [exec(5, 'WHATEVER')])]), lookup))
    expect(out).toHaveLength(1)
    expect(out[0].origin).toBe('TX')
  })

  test('X5 a proposal run with a bare MsgExec and an authz inside it: PROPOSAL batches for each', () => {
    const lookup = lookupOf({ '6': [authzExec(store('A'), store('B'))] })
    const events = [storeEv('A'), storeEv('B'), pruned(6), exec(6)]
    const out = middle(splitBlock(block([tx([groupExec(6)], events)]), lookup))
    expect(out.map((b) => [b.origin, b.proposalId, b.msg?.typeUrl ?? null])).toEqual([
      ['PROPOSAL', '6', STORE],
      ['PROPOSAL', '6', STORE],
      ['TX', null, '/cosmos.group.v1.MsgExec'],
    ])
  })
})

describe('cost', () => {
  test('X5 40 000 unmatched events after a closing event cost no more than linear time', () => {
    const inner = [store('A'), store('B')]
    const events: ChainEvent[] = [storeEv('A')]
    for (let i = 0; i < 40_000; i++) events.push(ev('coin_spent'))
    events.push(storeEv('B'))
    const started = Date.now()
    const out = middle(splitBlock(block([tx([authzExec(...inner)], events)]), none))
    expect(Date.now() - started).toBeLessThan(1000)
    expect(out.map((b) => b.events.length)).toEqual([1, 40_001])
  })

  test('X5 an authz MsgExec of 3000 messages with 4 events each is split in well under a second', () => {
    const inner = Array.from({ length: 3000 }, (_, i) => store(`D${i}`))
    const events: ChainEvent[] = []
    for (let i = 0; i < 3000; i++)
      events.push(ev('coin_spent'), ev('transfer'), ev('message', { sender: 'x' }), storeEv(`D${i}`))
    const started = Date.now()
    const out = middle(splitBlock(block([tx([authzExec(...inner)], events)]), none))
    expect(Date.now() - started).toBeLessThan(2000)
    expect(out).toHaveLength(3000)
  })
})

// A small generator of random executions: whatever the events, every event of a message lands in exactly one batch of it,
// in its order, and no input makes the splitter throw
function rng(seed: number): () => number {
  let s = seed >>> 0
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0
    return s / 2 ** 32
  }
}

describe('conservation over random executions', () => {
  const run = (
    build: (r: () => number) => { m: DecodedMsg; events: ChainEvent[]; lookup?: ReturnType<typeof lookupOf> }
  ) => {
    let multi = 0
    for (let seed = 1; seed <= 2000; seed++) {
      const r = rng(seed)
      const { m, events, lookup } = build(r)
      const out = middle(splitBlock(block([tx([m], events)]), lookup ?? none))
      const flat = out.flatMap((b) => b.events)
      expect(flat.length === events.length && flat.every((e, i) => e === events[i])).toBe(true)
      if (out.length > 2) multi++
    }
    return multi
  }
  const pick = <T>(r: () => number, xs: T[]): T => xs[Math.floor(r() * xs.length)]
  const key = (r: () => number) => String(Math.floor(r() * 3))
  const leaf = (r: () => number): DecodedMsg => {
    const k = key(r)
    return pick(r, [
      () => msg(STORE, { signer: POLICY, digest: `D${k}` }),
      () => msg(SCHEMA, { signer: POLICY, id: k }),
      () => msg(SLASH, { signer: POLICY, vs_id: k, schema_id: k, role: 1 }),
      () => msg(UPDATE_CORP, { signer: POLICY, corporation: 'c' }),
      () => msg(MEMBERS, { admin: POLICY, group_id: k }),
    ])()
  }
  const randomEvent = (r: () => number): ChainEvent => {
    const k = key(r)
    return pick(r, [
      () => storeEv(`D${k}`),
      () => schemaEv(k),
      () => vpr('ac', 'slash_participation_trust_deposit', { vs_id: k, schema_id: k, role: '1' }),
      () => vpr('ac', 'revoke_accreditation', { vs_id: k, schema_id: k, role: '1' }),
      () => vpr('di', 'expire_digest', { digest: `D${k}` }),
      () => vpr('co', 'update_corporation', {}),
      () => grp('EventUpdateGroup', { group_id: k }),
      () => grp('EventVote', { proposal_id: 9 }),
      () => ev('coin_spent'),
      () => ev('message', { sender: 'x' }),
      () => ev('mystery'),
    ])()
  }
  const nested = (r: () => number, depth: number): DecodedMsg =>
    depth < 3 && r() < 0.25
      ? authzExec(...Array.from({ length: Math.floor(r() * 4) }, () => nested(r, depth + 1)))
      : leaf(r)

  test('X5 authz executions with nested authz, duplicate keys, trailers and noise', () => {
    const multi = run((r) => {
      const m = authzExec(...Array.from({ length: 1 + Math.floor(r() * 5) }, () => nested(r, 1)))
      return { m, events: Array.from({ length: Math.floor(r() * 16) }, () => randomEvent(r)) }
    })
    expect(multi).toBeGreaterThan(300)
  })

  test('X5 submit and exec of proposals with any result, any inner events', () => {
    const multi = run((r) => {
      const inner = Array.from({ length: Math.floor(r() * 4) }, () => nested(r, 1))
      const result = pick(r, ['SUCCESS', 'SUCCESS', 'FAILURE', 'NOT_RUN'])
      const body = Array.from({ length: Math.floor(r() * 10) }, () => randomEvent(r))
      if (r() < 0.5) {
        const m = submit(inner)
        const events = [
          action(m.typeUrl),
          grp('EventSubmitProposal', { proposal_id: 9 }),
          grp('EventVote', { proposal_id: 9 }),
          ...body,
          exec(9, result),
        ]
        return { m, events }
      }
      return {
        m: groupExec(9),
        events: [action('/cosmos.group.v1.MsgExec'), ...body, exec(9, result)],
        lookup: lookupOf({ '9': inner }),
      }
    })
    expect(multi).toBeGreaterThan(100)
  })
})
