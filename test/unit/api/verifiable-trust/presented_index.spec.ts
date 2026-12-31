import { describe, expect, it } from '@jest/globals'
import type { DidEvaluation } from '../../../../src/resolver/material/evaluate'
import { presentedRows } from '../../../../src/resolver/presented_index'

const DID = 'did:web:a.test'
const NS = (iso: string): bigint => BigInt(Date.parse(iso)) * 1_000_000n
const END = '2026-03-01T00:00:00Z'
const LATER = '2026-04-01T00:00:00Z'

const vp = (ord: number, expires: string | null, over: Record<string, unknown> = {}) => ({
  ord,
  serviceId: `${DID}#vpr-schemas-${ord}-vtc-vp`,
  fetched: true,
  signatureValid: true,
  proofKeys: [{ verificationMethod: `${DID}#k`, digestSri: 'd', expires, revoked: null }],
  ...over,
})
const credential = (presentations: number[], unlisted: { schemaId: string | null } | null = null) => ({
  vtjscUrl: 'https://eco.test/1.json',
  vtjscSchemaId: 1,
  presentations,
  unlisted,
})
const rows = (presentations: unknown[], credentials: unknown[]) =>
  presentedRows({ did: DID, presentations, credentials } as unknown as DidEvaluation)

const row = { url: 'https://eco.test/1.json', schemaId: 1, unlisted: false, unlistedSchemaId: null }

describe('the index of presented credentials', () => {
  it('a presentation whose keys do not end has no end', () => {
    expect(rows([vp(0, null)], [credential([0])])).toEqual([{ ...row, keysEndNs: null }])
  })

  it('the end is the earliest `expires` or `revoked` of the keys of the proofs', () => {
    const keys = [
      { verificationMethod: 'a', digestSri: 'd', expires: LATER, revoked: null },
      { verificationMethod: 'b', digestSri: 'd', expires: null, revoked: END },
    ]
    expect(rows([vp(0, null, { proofKeys: keys })], [credential([0])])).toEqual([{ ...row, keysEndNs: NS(END) }])
  })

  it('several Linked VPs: the latest end, and none when one of them has no end', () => {
    expect(rows([vp(0, END), vp(1, LATER)], [credential([0, 1])])).toEqual([{ ...row, keysEndNs: NS(LATER) }])
    expect(rows([vp(0, END), vp(1, null)], [credential([0, 1])])).toEqual([{ ...row, keysEndNs: null }])
  })

  it('two credentials of one VTJSC share a row with the latest end', () => {
    expect(rows([vp(0, END), vp(1, LATER)], [credential([0]), credential([1])])).toEqual([
      { ...row, keysEndNs: NS(LATER) },
    ])
  })

  it('an unlisted record keeps the schema fixed at the re-evaluation, null included', () => {
    expect(rows([vp(0, null)], [credential([0], { schemaId: '1' })])).toEqual([
      { ...row, unlisted: true, unlistedSchemaId: '1', keysEndNs: null },
    ])
    expect(rows([vp(0, null)], [credential([0], { schemaId: null })])).toEqual([
      { ...row, unlisted: true, unlistedSchemaId: null, keysEndNs: null },
    ])
  })

  it('an end past what a bigint column holds is cut to it', () => {
    expect(rows([vp(0, '9999-12-31T23:59:59Z')], [credential([0])])).toEqual([
      { ...row, keysEndNs: 9223372036854775807n },
    ])
  })

  it('a presentation that is not signed by its controller is left out', () => {
    expect(rows([vp(0, null, { signatureValid: false })], [credential([0])])).toEqual([])
  })
})
