// biome-ignore-all lint/suspicious/noExplicitAny: hostile edits of log entries
// The rules of did:webvh 1.0, on hand-made logs
import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import { verifyLog, witnessed } from '../../../../src/resolver/material/webvh_log'
import { b58encode, createKey } from '../../../helper/resolver/signer'
import {
  type Entry,
  firstEntry,
  type HandLog,
  keyHash,
  lines,
  nextEntry,
  proofOf,
  witness,
  witnessFile,
} from '../../../helper/resolver/webvh'

const NOW = Date.parse('2026-01-01T00:00:00Z')
const bytes = (entries: unknown[]) => Buffer.from(lines(entries))
const verified = (log: HandLog | Entry[]) => verifyLog(bytes(Array.isArray(log) ? log : log.entries), NOW)
const ok = async (log: HandLog) => expect(await verified(log)).not.toBeNull()
const bad = async (log: HandLog | Entry[]) => expect(await verified(log)).toBeNull()
const otherScid = (log: HandLog) => `${log.scid.slice(0, -1)}${log.scid.endsWith('a') ? 'b' : 'a'}`
// the last entry, changed after it was sealed
const edited = (log: HandLog, change: (e: Entry) => Record<string, unknown>) => [
  ...log.entries.slice(0, -1),
  change(log.entries[log.entries.length - 1]) as Entry,
]

describe('entries and their chain', () => {
  test('the document is the state of the last entry, as published', async () => {
    const one = firstEntry()
    const state = { ...one.entries[0].state, alsoKnownAs: ['x:y'] }
    const log = nextEntry(one, {}, { state })
    expect((await verified(log))?.document).toEqual(state)
  })

  test('versionId: numbers from 1 without gaps, one dash, the entry hash', async () => {
    const log = nextEntry(nextEntry(firstEntry()))
    await ok(log)
    await bad([log.entries[0], log.entries[2]])
    for (const change of [
      (id: string) => id.replace('3-', '4-'),
      (id: string) => id.replace('3-', '03-'),
      (id: string) => id.replace('-', '--'),
      (id: string) => id.replace('-', ''),
      (id: string) => `${id}x`,
    ])
      await bad(edited(log, (e) => ({ ...e, versionId: change(e.versionId) })))
    await bad(edited(log, (e) => ({ ...e, state: { ...e.state, alsoKnownAs: [] } })))
  })

  test('the SCID is the hash of the first entry', async () => {
    const log = firstEntry()
    await bad(JSON.parse(JSON.stringify(log.entries).replaceAll(log.scid, otherScid(log))))
  })

  test('not a log', async () => {
    const [entry] = firstEntry().entries
    for (const text of ['', '{}', 'null', '[]', 'not json', `${JSON.stringify(entry)}\n\n${JSON.stringify(entry)}`])
      expect(await verifyLog(Buffer.from(text), NOW)).toBeNull()
    const latin = Buffer.concat([bytes([entry]), Buffer.from([0x20, 0xff])])
    expect(await verifyLog(latin, NOW)).toBeNull()
    for (const key of ['versionId', 'versionTime', 'parameters', 'state', 'proof']) await bad([{ ...entry, [key]: 1 }])
  })
})

describe('versionTime', () => {
  const at = (time: string) => firstEntry({}, { time })

  test('UTC with Z or +00:00, a real date', async () => {
    for (const time of ['2020-01-01T00:00:00Z', '2020-01-01T00:00:00+00:00', '2020-01-01T00:00:00.5Z'])
      await ok(at(time))
    for (const time of [
      '2020-01-01T00:00:00',
      '2020-01-01T00:00:00-00:00',
      '2020-01-01T01:00:00+01:00',
      '2020-02-30T00:00:00Z',
      '2020-01-01 00:00:00Z',
      '+002020-01-01T00:00:00Z',
    ])
      await bad(at(time))
  })

  test('strictly after the entry before', async () => {
    const log = at('2020-01-01T00:00:00Z')
    await ok(nextEntry(log, {}, { time: '2020-01-01T00:00:00.000000001Z' }))
    await bad(nextEntry(log, {}, { time: '2020-01-01T00:00:00+00:00' }))
    await bad(nextEntry(log, {}, { time: '2019-12-31T23:59:59Z' }))
  })

  test('at most five minutes ahead', async () => {
    await ok(at('2026-01-01T00:05:00Z'))
    await bad(at('2026-01-01T00:05:01Z'))
  })
})

describe('parameters', () => {
  test('the first entry names method, scid and updateKeys', async () => {
    for (const p of [
      { method: undefined },
      { method: 'did:webvh:0.5' },
      { method: null },
      { scid: undefined },
      { updateKeys: undefined },
      { updateKeys: null },
      { updateKeys: [] },
    ])
      await bad(firstEntry(p))
  })

  test('later: the same method only, and no scid', async () => {
    const log = firstEntry()
    await ok(nextEntry(log, { method: 'did:webvh:1.0' }))
    await bad(nextEntry(log, { method: 'did:webvh:1.1' }))
    await bad(nextEntry(log, { method: null }))
    await bad(nextEntry(log, { scid: log.scid }))
  })

  test('null is the default value', async () => {
    const all = { nextKeyHashes: null, witness: null, watchers: null, ttl: null, portable: null, deactivated: null }
    await ok(firstEntry(all))
    await ok(nextEntry(firstEntry(), all))
  })

  test.each([
    ['unknown', { prerotation: true }],
    ['__proto__', JSON.parse('{"__proto__":1}')],
    ['updateKeys text', { updateKeys: 'z6Mk' }],
    ['updateKeys item', { updateKeys: [1] }],
    ['updateKeys not multikey', { updateKeys: ['abc'] }],
    ['nextKeyHashes item', { nextKeyHashes: [null] }],
    ['watchers text', { watchers: 'https://w.example' }],
    ['watchers no URL', { watchers: ['nowhere'] }],
    ['portable', { portable: 'true' }],
    ['deactivated', { deactivated: 1 }],
    ['ttl negative', { ttl: -1 }],
    ['ttl fraction', { ttl: 1.5 }],
    ['ttl text', { ttl: '60' }],
    ['ttl too large', { ttl: 2 ** 31 + 1 }],
  ])('%s is refused', async (_name, parameters) => {
    await bad(nextEntry(firstEntry(), parameters))
  })

  test('the ends of the ttl range, and watchers', async () => {
    await ok(firstEntry({ ttl: 0, watchers: ['https://w.example/x'] }))
    await ok(firstEntry({ ttl: 2 ** 31 }))
  })

  test('watchers with characters outside ASCII', async () => {
    const watchers = Array.from({ length: 20_000 }, (_, i) => `https://wächter.example/${i}`)
    await ok(firstEntry({ watchers }))
  })
})

describe('proofs', () => {
  const log = firstEntry()
  const { proof: _proof, ...unsigned } = log.entries[0]
  const withProofs = (...proof: unknown[]) => [{ ...unsigned, proof } as Entry]
  const sign = (options = {}, key = log.key) => proofOf(unsigned, key, options)

  test('at least one, in an array, and each must pass', async () => {
    const good = sign()
    expect(await verified(withProofs(good, good))).not.toBeNull()
    await bad(withProofs())
    await bad([{ ...unsigned, proof: good } as any])
    await bad(withProofs(good, sign({}, createKey())))
    await bad(withProofs(good, null))
    await bad(withProofs({ ...good, proofValue: `z${b58encode(Buffer.alloc(64, 1))}` }))
    await bad(withProofs({ ...good, proofValue: `z${'2'.repeat(100_000)}` }))
  })

  test.each([
    ['another type', { type: 'Ed25519Signature2020' }],
    ['another cryptosuite', { cryptosuite: 'ecdsa-jcs-2019' }],
    ['no cryptosuite', { cryptosuite: undefined }],
    ['another purpose', { proofPurpose: 'authentication' }],
    ['a context the entry does not have', { '@context': ['https://www.w3.org/ns/credentials/v2'] }],
    ['not a did:key', { verificationMethod: `did:web:a.example#${log.key.multibase}` }],
    ['fragment of another key', { verificationMethod: `did:key:${log.key.multibase}#${createKey().multibase}` }],
  ])('%s', async (_name, options) => {
    await bad(withProofs(sign(options)))
  })

  test('a did:key without a fragment names its one key', async () => {
    expect(await verified(withProofs(sign({ verificationMethod: `did:key:${log.key.multibase}` })))).not.toBeNull()
  })

  test('the keys of the entry before sign; new ones take over after it', async () => {
    const next = createKey()
    const rotated = nextEntry(log, { updateKeys: [next.multibase] })
    await ok(rotated)
    await ok(nextEntry(rotated, {}, { by: [next] }))
    await bad(nextEntry(rotated, {}, { by: [log.key] }))
    await bad(nextEntry(log, { updateKeys: [next.multibase] }, { by: [next] }))
    await bad(nextEntry(nextEntry(log, { updateKeys: [] }), {}))
  })

  test('an update key of small order signs nothing', async () => {
    const point = Buffer.from(`01${'00'.repeat(31)}`, 'hex')
    const multibase = `z${b58encode(Buffer.concat([Buffer.from([0xed, 1]), point]))}`
    const { entries } = firstEntry({ updateKeys: [multibase] })
    const forged = {
      ...entries[0].proof[0],
      verificationMethod: `did:key:${multibase}#${multibase}`,
      proofValue: `z${b58encode(Buffer.concat([point, Buffer.alloc(32)]))}`,
    }
    await bad([{ ...entries[0], proof: [forged] }])
  })
})

describe('pre-rotation', () => {
  const next = createKey()
  const log = firstEntry({ nextKeyHashes: [keyHash(next.multibase)] })
  const rotate = (more = {}) => ({ updateKeys: [next.multibase], nextKeyHashes: [], ...more })

  test('the committed keys of this entry sign it', async () => {
    await ok(nextEntry(log, rotate(), { by: [next] }))
    await bad(nextEntry(log, rotate(), { by: [log.key] }))
  })

  test('both parameters are stated in every entry while it is active', async () => {
    await bad(nextEntry(log, { updateKeys: [next.multibase] }, { by: [next] }))
    await bad(nextEntry(log, { nextKeyHashes: [] }))
    await bad(nextEntry(log, {}))
  })

  test('every update key was committed, the unused hashes are ignored', async () => {
    const other = createKey()
    await bad(nextEntry(log, rotate({ updateKeys: [next.multibase, other.multibase] }), { by: [next] }))
    await ok(nextEntry(firstEntry({ nextKeyHashes: ['anything', keyHash(next.multibase)] }), rotate(), { by: [next] }))
  })

  test('the commitment is the one of the entry before', async () => {
    const third = createKey()
    const two = nextEntry(log, rotate({ nextKeyHashes: [keyHash(third.multibase)] }), { by: [next] })
    await ok(nextEntry(two, { updateKeys: [third.multibase], nextKeyHashes: [] }, { by: [third] }))
    await bad(nextEntry(two, rotate(), { by: [next] }))
  })

  test('once turned off, the next entry follows the usual rule', async () => {
    const off = nextEntry(log, rotate(), { by: [next] })
    await ok(nextEntry(off, {}, { by: [next] }))
  })
})

describe('the DID, renames and deactivation', () => {
  const moved = (log: HandLog, more: object = { alsoKnownAs: [log.did] }, host = 'b.example') => ({
    id: `did:webvh:${log.scid}:${host}`,
    ...more,
  })

  test('every state.id is a did:webvh with the SCID', async () => {
    const log = firstEntry({ portable: true })
    for (const id of [
      'did:web:a.example',
      `did:webvh:${otherScid(log)}:a.example`,
      `did:webvh:${log.scid}:127.0.0.1`,
      `did:webvh:${log.scid}:a.example#key`,
      7,
    ])
      await bad(nextEntry(log, {}, { state: { id, alsoKnownAs: [log.did] } }))
    await bad(firstEntry({}, { state: { id: 'did:web:a.example' } }))
    await bad(firstEntry({}, { state: { id: '' } }))
  })

  test('a rename needs portable and the prior DID in alsoKnownAs', async () => {
    const log = firstEntry({ portable: true })
    await ok(nextEntry(log, {}, { state: moved(log) }))
    await bad(nextEntry(log, {}, { state: moved(log, {}) }))
    await bad(nextEntry(log, {}, { state: moved(log, { alsoKnownAs: log.did }) }))
    await bad(nextEntry(log, { portable: false }, { state: moved(log) }))
    await bad(nextEntry(nextEntry(log, { portable: false }), {}, { state: moved(log) }))
    const fixed = firstEntry()
    await bad(nextEntry(fixed, {}, { state: moved(fixed) }))
  })

  test('portable: true only in the first entry', async () => {
    await bad(nextEntry(firstEntry(), { portable: true }))
    await bad(nextEntry(firstEntry({ portable: true }), { portable: true }))
    await ok(nextEntry(firstEntry(), { portable: false }))
  })

  test('a deactivated DID has no document and no later entry', async () => {
    const off = nextEntry(firstEntry(), { deactivated: true, updateKeys: [] })
    await bad(off)
    await bad(nextEntry(firstEntry({ deactivated: true }), {}))
    const on = nextEntry(nextEntry(firstEntry(), { deactivated: true }), { deactivated: false })
    await bad(on)
  })
})

describe('witnesses', () => {
  const ws = [witness(), witness(), witness()]
  const list = (threshold: number, of = ws) => ({ threshold, witnesses: of.map(({ id }) => ({ id })) })
  const approve = (log: HandLog, entry: number, of = ws) => ({
    versionId: log.entries[entry - 1].versionId,
    witnesses: of,
  })
  // whether the file approves the log, null when it needs none
  const judged = async (log: HandLog, approvals: Parameters<typeof witnessFile>[0]) => {
    const v = await verified(log)
    expect(v).not.toBeNull()
    return v?.witnessing ? witnessed(v.witnessing, Buffer.from(JSON.stringify(witnessFile(approvals)))) : null
  }

  test.each([
    ['no threshold', { witnesses: [{ id: ws[0].id }] }],
    ['threshold 0', list(0)],
    ['threshold above the ids', list(4)],
    ['threshold fraction', list(1.5)],
    ['threshold text', { ...list(1), threshold: '1' }],
    ['no witnesses', { threshold: 1 }],
    ['empty witnesses', { threshold: 1, witnesses: [] }],
    ['an id twice', { threshold: 1, witnesses: [{ id: ws[0].id }, { id: ws[0].id }] }],
    ['not a did:key', { threshold: 1, witnesses: [{ id: 'did:web:a.example' }] }],
    ['an id with a fragment', { threshold: 1, witnesses: [{ id: `${ws[0].id}#x` }] }],
    ['a key that is not Ed25519', { threshold: 1, witnesses: [{ id: `did:key:${createKey('p256').multibase}` }] }],
    ['an array', []],
  ])('%s is refused', async (_name, value) => {
    await bad(firstEntry({ witness: value }))
    await bad(nextEntry(firstEntry(), { witness: value }))
  })

  test('none stated, {} or null: no witnesses', async () => {
    for (const value of [undefined, {}, null]) expect(await judged(firstEntry({ witness: value }), [])).toBeNull()
  })

  test('the threshold, from the first entry on', async () => {
    const log = firstEntry({ witness: list(2) })
    expect(await judged(log, [approve(log, 1, ws.slice(0, 2))])).toBe(true)
    expect(await judged(log, [approve(log, 1, [ws[0]]), approve(log, 1, [ws[0], witness()])])).toBe(false)
    expect(await judged(log, [])).toBe(false)
  })

  test('a later approval covers the earlier entries, not the other way', async () => {
    const log = nextEntry(nextEntry(firstEntry({ witness: list(2) })))
    expect(await judged(log, [approve(log, 3)])).toBe(true)
    expect(await judged(log, [approve(log, 2)])).toBe(false)
    expect(await judged(log, [approve(log, 2), approve(log, 3, [ws[0]])])).toBe(false)
    expect(await judged(log, [approve(log, 2, [ws[1]]), approve(log, 3, [ws[0]])])).toBe(false)
  })

  test('proofs for versions not in the log, and invalid proofs, are ignored', async () => {
    const log = firstEntry({ witness: list(1) })
    const later = nextEntry(log)
    expect(await judged(log, [approve(later, 2)])).toBe(false)
    const v = await verified(log)
    const [good] = witnessFile([approve(log, 1, [ws[0]])])
    const p = good.proof[0] as any
    const judge = (proof: unknown[]) =>
      witnessed(v?.witnessing as never, Buffer.from(JSON.stringify([7, { versionId: 1 }, { ...good, proof }])))
    const other = { ...p, proofValue: (witnessFile([approve(later, 2, [ws[0]])])[0].proof[0] as any).proofValue }
    expect(await judge([null, {}, other, p])).toBe(true)
    for (const proof of [
      other,
      { ...p, verificationMethod: ws[0].id },
      { ...p, verificationMethod: `${ws[0].id}#${ws[1].key.multibase}` },
      { ...p, cryptosuite: 'ecdsa-jcs-2019' },
      { ...p, proofPurpose: 'authentication' },
    ])
      expect(await judge([proof])).toBe(false)
  })

  test('a file that is no list', async () => {
    const v = await verified(firstEntry({ witness: list(1) }))
    for (const text of ['{}', 'not json', '1'])
      expect(await witnessed(v?.witnessing as never, Buffer.from(text))).toBe(false)
  })

  test('turned on later: at once', async () => {
    const log = nextEntry(firstEntry(), { witness: list(1) })
    expect(await judged(log, [])).toBe(false)
    expect(await judged(log, [approve(log, 1)])).toBe(false)
    expect(await judged(log, [approve(log, 2, [ws[0]])])).toBe(true)
  })

  test('replaced: the old list still approves the replacing entry, the new one the entries after', async () => {
    const two = nextEntry(firstEntry({ witness: list(1, [ws[0]]) }), { witness: list(1, [ws[1]]) })
    expect(await judged(two, [approve(two, 2, [ws[1]])])).toBe(false)
    expect(await judged(two, [approve(two, 2, [ws[0]])])).toBe(true)
    const three = nextEntry(two)
    expect(await judged(three, [approve(three, 2, [ws[0]])])).toBe(false)
    expect(await judged(three, [approve(three, 2, [ws[0]]), approve(three, 3, [ws[1]])])).toBe(true)
  })

  test('{} turns it off after its own entry', async () => {
    const two = nextEntry(firstEntry({ witness: list(1) }), { witness: {} })
    const three = nextEntry(two)
    expect(await judged(three, [approve(three, 1)])).toBe(false)
    expect(await judged(three, [approve(three, 2)])).toBe(true)
  })
})

describe('the cost of a large log', () => {
  // generous bounds: a cost that grew faster than the files would be far beyond them
  const timed = async (log: HandLog) => {
    let turns = 0
    let running = true
    const turn = () => {
      turns++
      if (running) setImmediate(turn)
    }
    setImmediate(turn)
    const since = performance.now()
    const result = await verified(log)
    running = false
    return { result, turns, ms: performance.now() - since }
  }

  test('thousands of proofs in one entry, giving way meanwhile', async () => {
    const log = firstEntry()
    const [entry] = log.entries
    const r = await timed({ ...log, entries: [{ ...entry, proof: Array(4000).fill(entry.proof[0]) }] })
    expect(r.result).not.toBeNull()
    expect(r.turns).toBeGreaterThan(2)
    expect(r.ms).toBeLessThan(20_000)
  }, 30_000)

  test('thousands of keys that many entries inherit', async () => {
    const key = createKey()
    const updateKeys = [
      ...Array.from({ length: 5000 }, (_, i) => `z${b58encode(Buffer.from(`key ${i}`))}`),
      key.multibase,
    ]
    let log = firstEntry({ updateKeys }, { key })
    for (let i = 0; i < 300; i++) log = nextEntry(log)
    const r = await timed(log)
    expect(r.result).not.toBeNull()
    expect(r.ms).toBeLessThan(20_000)
  }, 30_000)
})
