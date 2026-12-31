import { describe, expect, test } from '@jest/globals'
import {
  archiveSchema,
  authzExec,
  base64,
  batchBySeq,
  block,
  both,
  groupExec,
  lookup,
  msg,
  NO_PROPOSALS,
  registerVs,
  revokeAccreditation,
  sdk,
  T,
  tx,
  USER,
  updateVs,
  vpr,
  withEvents,
} from './_fixtures'
import { under } from './_stubs'

const run = (messages: ReturnType<typeof authzExec>[], events: ReturnType<typeof vpr>[]) =>
  under.splitBlock(block({ txs: [tx({ messages, events })] }), NO_PROPOSALS)

const upd = (id: number, extra: Record<string, string> = {}) =>
  vpr('vs', 'update_verifiable_service', { vs_id: String(id), ...extra }, 0)

describe('splitBlock: several messages in one batch (L1201-1207)', () => {
  test('L1203 rule 1: the inner messages of an authz MsgExec are taken in order, one batch each', () => {
    const inner = [updateVs(7), archiveSchema(3), revokeAccreditation(9)]
    const e = [
      upd(7),
      vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 0),
      vpr('ac', 'revoke_accreditation', { accreditation_id: '9', schema_id: '1', role: 'ISSUER', vs_id: '2' }, 0),
    ]
    const out = withEvents(run([authzExec(inner)], e))

    expect(out.map((b) => b.msg?.typeUrl)).toEqual(inner.map((m) => m.typeUrl))
    expect(out.map((b) => b.events.map((x) => x.seq))).toEqual(e.map((x) => [x.seq]))
  })

  test('L1203 each inner batch keeps the top-level msg_index and carries the inner message', () => {
    const inner = [updateVs(7), archiveSchema(3)]
    // message 0 is a plain send, message 1 an authz exec
    const e = [
      sdk('transfer', {}, 0),
      vpr('vs', 'update_verifiable_service', { vs_id: '7' }, 1),
      vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 1),
    ]
    const t = tx({ messages: [msg(T.send), authzExec(inner)], events: e })
    const out = withEvents(under.splitBlock(block({ txs: [t] }), NO_PROPOSALS))

    expect(out.map((b) => b.msgIndex)).toEqual([0, 1, 1])
    expect(out[1].msg?.typeUrl).toBe(T.updateVs)
    expect(out[2].msg?.typeUrl).toBe(T.archiveSchema)
  })

  test('L1204 rule 2: events before a closing event belong to the message it closes', () => {
    const inner = [registerVs(), updateVs(7)]
    const child1 = sdk('coin_spent', { spender: USER, amount: '5uvna' }, 0)
    const child2 = sdk('transfer', { sender: USER, amount: '5uvna' }, 0)
    const close0 = vpr('vs', 'register_verifiable_service', { vs_id: '11', vid: 'did:example:x' }, 0)
    const close1 = upd(7)
    const out = run([authzExec(inner)], [child1, child2, close0, close1])

    expect(batchBySeq(out, child1)).toBe(batchBySeq(out, close0))
    expect(batchBySeq(out, child2)).toBe(batchBySeq(out, close0))
    expect(batchBySeq(out, close0).msg?.typeUrl).toBe(T.registerVs)
    expect(batchBySeq(out, close1).msg?.typeUrl).toBe(T.updateVs)
    expect(batchBySeq(out, close1)).not.toBe(batchBySeq(out, close0))
  })

  test('L1205 rule 3: a closing event closes the first remaining inner message with its type', () => {
    const inner = [registerVs('did:example:a'), registerVs('did:example:b')]
    const a = vpr('vs', 'register_verifiable_service', { vs_id: '11' }, 0)
    const b = vpr('vs', 'register_verifiable_service', { vs_id: '12' }, 0)
    const out = run([authzExec(inner)], [a, b])

    expect(batchBySeq(out, a).msg).toEqual(inner[0])
    expect(batchBySeq(out, b).msg).toEqual(inner[1])
  })

  test('L1205 the same type and key twice: each event takes the next message in order', () => {
    const first = updateVs(7)
    const second = updateVs(7)
    const a = upd(7, { now: '1' })
    const b = upd(7, { now: '2' })
    const out = withEvents(run([authzExec([first, second])], [a, b]))

    expect(out).toHaveLength(2)
    expect(out[0].events[0].seq).toBe(a.seq)
    expect(out[1].events[0].seq).toBe(b.seq)
  })

  test('L1205 messages of another type are never closed by the event', () => {
    const out = run([authzExec([archiveSchema(3), updateVs(7)])], [upd(7)])

    expect(withEvents(out)).toHaveLength(1)
    expect(withEvents(out)[0].msg?.typeUrl).toBe(T.updateVs)
  })

  test('L1205 the key must match: the event of key 8 skips the message of key 7', () => {
    const inner = [updateVs(7), updateVs(8)]
    const e = upd(8)
    const out = run([authzExec(inner)], [e])

    expect(batchBySeq(out, e).msg).toEqual(inner[1])
  })

  test('L1205 skipped inner messages emitted nothing and are not closed later', () => {
    const e8 = upd(8)
    const e7 = upd(7)
    const out = run([authzExec([updateVs(7), updateVs(8)])], [e8, e7])

    expect(batchBySeq(out, e8).msg).not.toBeNull()
    expect(batchBySeq(out, e7).msg).toBeNull()
  })

  test('L1205 no-op messages at the start, in the middle and at the end emit nothing and own no event', () => {
    const e = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 0)
    const out = withEvents(run([authzExec([updateVs(1), archiveSchema(3), updateVs(2)])], [e]))

    expect(out).toHaveLength(1)
    expect(out[0].msg?.typeUrl).toBe(T.archiveSchema)
  })

  test('L1205 a digest key is compared as bytes against its base64 attribute', () => {
    const d1 = [1, 2, 3, 4]
    const d2 = [9, 9, 9, 9]
    const store = (d: number[]) => msg(T.storeDigest, { corporation: 'c', signer: USER, digest: new Uint8Array(d) })
    const e = vpr('di', 'store_digest', { digest: base64(d2), vs_id: '1' }, 0)
    const out = run([authzExec([store(d1), store(d2)])], [e])

    expect(batchBySeq(out, e).msg?.value).toEqual(both({ corporation: 'c', signer: USER, digest: new Uint8Array(d2) }))
  })

  test('L1206 rule 4: the revoke_accreditation cascade of a slash stays with the slash', () => {
    const slash = msg(T.slash, { corporation: 'c', signer: USER, vsId: 7n, schemaId: 3n, role: 1 })
    const s = vpr('ac', 'slash_participation_trust_deposit', { vs_id: '7', schema_id: '3', role: 'ISSUER' }, 0)
    const c1 = vpr(
      'ac',
      'revoke_accreditation',
      { accreditation_id: '4', schema_id: '3', role: 'ISSUER', vs_id: '7' },
      0
    )
    const c2 = vpr(
      'ac',
      'revoke_accreditation',
      { accreditation_id: '5', schema_id: '3', role: 'ISSUER', vs_id: '7' },
      0
    )
    const r = vpr(
      'ac',
      'revoke_accreditation',
      { accreditation_id: '9', schema_id: '1', role: 'VERIFIER', vs_id: '2' },
      0
    )
    const out = run([authzExec([slash, revokeAccreditation(9)])], [s, c1, c2, r])

    expect(batchBySeq(out, c1)).toBe(batchBySeq(out, s))
    expect(batchBySeq(out, c2)).toBe(batchBySeq(out, s))
    expect(batchBySeq(out, s).msg?.typeUrl).toBe(T.slash)
    expect(batchBySeq(out, r).msg?.typeUrl).toBe(T.revokeAccreditation)
    expect(batchBySeq(out, r)).not.toBe(batchBySeq(out, s))
  })

  test('L1206 rule 4: expire_digest of the issued digest stays with credential_issuance', () => {
    const digest = [7, 7, 7, 7]
    const issuance = msg(T.issuance, {
      corporation: 'c',
      signer: USER,
      exchangeId: 'x1',
      schemaId: 3n,
      credentialDigest: new Uint8Array(digest),
    })
    const store = msg(T.storeDigest, { corporation: 'c', signer: USER, digest: new Uint8Array([5, 5, 5, 5]) })
    const i = vpr(
      'ac',
      'credential_issuance',
      { exchange_id: 'x1', schema_id: '3', credential_digest: base64(digest) },
      0
    )
    const x = vpr('di', 'expire_digest', { digest: base64(digest), vs_id: '1', schema_id: '3' }, 0)
    const s = vpr('di', 'store_digest', { digest: base64([5, 5, 5, 5]), vs_id: '1' }, 0)
    const out = run([authzExec([issuance, store])], [i, x, s])

    expect(batchBySeq(out, x)).toBe(batchBySeq(out, i))
    expect(batchBySeq(out, i).msg?.typeUrl).toBe(T.issuance)
    expect(batchBySeq(out, s).msg?.typeUrl).toBe(T.storeDigest)
  })

  test('L1197 on a plain signed message the two trailing cases stay in the one batch', () => {
    const s = vpr('ac', 'slash_participation_trust_deposit', { vs_id: '7' }, 0)
    const c = vpr('ac', 'revoke_accreditation', { accreditation_id: '4' }, 0)
    const out = withEvents(run([msg(T.slash)], [s, c]))

    expect(out).toHaveLength(1)
    expect(out[0].events.map((e) => e.seq)).toEqual([s.seq, c.seq])
  })

  test('L1207 rule 5: an inner message outside the VPR closes on its own SDK event', () => {
    const members = msg(T.groupMembers, { admin: USER, groupId: 3n, memberUpdates: [] })
    const g = sdk('cosmos.group.v1.EventUpdateGroup', { group_id: '"3"' }, 0)
    const u = upd(7)
    const out = run([authzExec([members, updateVs(7)])], [g, u])

    expect(batchBySeq(out, g).msg?.typeUrl).toBe(T.groupMembers)
    expect(batchBySeq(out, u).msg?.typeUrl).toBe(T.updateVs)
  })

  test('L1207 rule 5: an event left unassigned belongs to the batch with msg null', () => {
    const u = upd(7)
    const stray = sdk('foo.bar.v1.EventStray', {}, 0)
    const out = run([authzExec([updateVs(7)])], [u, stray])
    const b = batchBySeq(out, stray)

    expect(b.msg).toBeNull()
    expect(b.origin).toBe('TX')
    expect(b.msgIndex).toBe(0)
    expect(batchBySeq(out, u).msg?.typeUrl).toBe(T.updateVs)
  })

  test('L1207 rule 5: an authz MsgExec whose inner messages emit no event leaves no events', () => {
    expect(withEvents(run([authzExec([updateVs(7), updateVs(8)])], []))).toEqual([])
  })

  test('L1201 a group MsgExec splits over the captured proposal messages', () => {
    const e1 = upd(7)
    const e2 = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 0)
    const done = sdk(
      'cosmos.group.v1.EventExec',
      { proposal_id: '"9"', result: '"PROPOSAL_EXECUTOR_RESULT_SUCCESS"' },
      0
    )
    const t = tx({ messages: [groupExec(9)], events: [e1, e2, done] })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '9': [updateVs(7), archiveSchema(3)] }))

    expect(batchBySeq(out, e1).msg?.typeUrl).toBe(T.updateVs)
    expect(batchBySeq(out, e2).msg?.typeUrl).toBe(T.archiveSchema)
  })

  test('L1203 (ruling) a group MsgExec nested in an authz MsgExec splits again over its own messages', () => {
    const e = upd(7)
    const done = sdk(
      'cosmos.group.v1.EventExec',
      { proposal_id: '"4"', result: '"PROPOSAL_EXECUTOR_RESULT_SUCCESS"' },
      0
    )
    const t = tx({ messages: [authzExec([groupExec(4)])], events: [e, done] })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '4': [updateVs(7)] }))

    expect(batchBySeq(out, e).msg?.typeUrl).toBe(T.updateVs)
    expect(batchBySeq(out, e).proposalId).toBe('4')
  })
})
