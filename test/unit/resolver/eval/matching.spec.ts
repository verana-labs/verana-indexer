import { windowEndOf } from '../../../../src/modules/vs/vid_history'
import {
  anchoredRule,
  chooseEntry,
  groupByEntry,
  lastHolder,
  lookup,
  noDigestRule,
} from '../../../../src/resolver/eval/matching'
import type { IdentifierRow } from '../../../../src/resolver/eval/types'

const ns = (s: number): bigint => BigInt(s) * BigInt(1_000_000_000)

const row = (over: Partial<IdentifierRow> & { vsId: string; acquired: number }): IdentifierRow => ({
  corporationId: '1',
  vid: 'did:web:x.test',
  currentVid: 'did:web:cur.test',
  acquiredAt: ns(over.acquired),
  acquiredHeight: over.acquired,
  replacedAt: null,
  replacedHeight: null,
  replacedOrder: null,
  transitionUntil: null,
  ...over,
})

const closed = (vsId: string, acquired: number, replaced: number, until: number, order = BigInt(replaced)) =>
  row({
    vsId,
    acquired,
    replacedAt: ns(replaced),
    replacedHeight: replaced,
    replacedOrder: order,
    transitionUntil: ns(until),
  })

describe('lookup at T', () => {
  it('an open row is CURRENT, a replaced row is FORMER while T is before its transition end', () => {
    const rows = [row({ vsId: '1', acquired: 1 }), closed('2', 1, 10, 100)]
    expect(lookup(rows, ns(50)).map((m) => [m.row.vsId, m.role])).toEqual([
      ['1', 'CURRENT'],
      ['2', 'FORMER'],
    ])
  })

  it('a window that ends at T has closed', () => {
    expect(lookup([closed('2', 1, 10, 100)], ns(100))).toEqual([])
  })

  it('a replaced row with no transition end matches nothing', () => {
    expect(lookup([{ ...closed('2', 1, 10, 100), transitionUntil: null }], ns(50))).toEqual([])
  })
})

describe('anchored rule', () => {
  const rows = [closed('1', 5, 20, 100), row({ vsId: '2', acquired: 30 })]
  const all = lookup(rows, ns(50))
  it('a FORMER row matches before its replacement, a CURRENT row from its acquisition', () => {
    expect(anchoredRule(all, ns(10)).map((m) => m.row.vsId)).toEqual(['1'])
    expect(anchoredRule(all, ns(25)).map((m) => m.row.vsId)).toEqual([])
    expect(anchoredRule(all, ns(30)).map((m) => m.row.vsId)).toEqual(['2'])
  })
  it('the instant of replacement is not before it', () => {
    expect(anchoredRule(all, ns(20))).toEqual([])
  })
})

describe('NO_DIGEST rule', () => {
  it('a row acquired while another entry window was open matches only once it closed', () => {
    const rows = [closed('1', 1, 10, 100), row({ vsId: '2', acquired: 20 })]
    expect(noDigestRule(rows, lookup(rows, ns(50)), ns(50)).map((m) => m.row.vsId)).toEqual(['1'])
    expect(noDigestRule(rows, lookup(rows, ns(100)), ns(100)).map((m) => m.row.vsId)).toEqual(['2'])
  })
  it('rows of the same entry never hold each other back', () => {
    const rows = [closed('1', 1, 10, 100), row({ vsId: '1', acquired: 20 })]
    expect(noDigestRule(rows, lookup(rows, ns(50)), ns(50))).toHaveLength(2)
  })
})

describe('entry choice', () => {
  it('prefers a CURRENT entry, the lowest id among several', () => {
    const rows = [row({ vsId: '10', acquired: 1 }), row({ vsId: '9', acquired: 1 }), closed('2', 1, 5, 100)]
    expect(chooseEntry(groupByEntry(lookup(rows, ns(50))))?.vsId).toBe('9')
  })
  it('else the FORMER entry replaced first, a tie broken by event order', () => {
    const rows = [closed('3', 1, 20, 100, BigInt(2)), closed('4', 1, 20, 100, BigInt(1)), closed('5', 1, 30, 100)]
    expect(chooseEntry(groupByEntry(lookup(rows, ns(50))))?.vsId).toBe('4')
  })
  it('a FORMER entry reports the latest end of its windows', () => {
    const rows = [closed('3', 1, 20, 100), closed('3', 25, 30, 120)]
    const [e] = groupByEntry(lookup(rows, ns(50)))
    expect(e.role).toBe('FORMER')
    expect(e.transitionUntil).toBe(ns(120))
  })
  it('names the last holder when nothing matches', () => {
    const rows = [closed('3', 1, 20, 30), closed('4', 1, 25, 30)]
    expect(lookup(rows, ns(50))).toEqual([])
    expect(lastHolder(rows)?.vsId).toBe('4')
  })
})

// L1155: the end of the window of a closed row is its `transition_until`, or its `replaced_at` when it closed with no
// window
const noWindow = (vsId: string, acquired: number, replaced: number, order = BigInt(replaced)) =>
  row({ vsId, acquired, replacedAt: ns(replaced), replacedHeight: replaced, replacedOrder: order })

describe('end of a window (L1155)', () => {
  it('is the transition end of a row closed with a window, else its replacement', () => {
    expect(windowEndOf(closed('1', 1, 10, 100))).toBe(ns(100))
    expect(windowEndOf(noWindow('1', 1, 10))).toBe(ns(10))
  })

  it('a row closed with no window never matches as FORMER', () => {
    expect(lookup([noWindow('1', 1, 10)], ns(10))).toEqual([])
    expect(lookup([noWindow('1', 1, 10)], ns(11))).toEqual([])
  })
})

// L5790: the last entry that held d is the entry of the row whose window ended last, a row closed with no window
// included; on a tie, the entry of the row replaced last in event order
describe('last holder (L5790)', () => {
  it('a window that ends after a later replacement with no window wins', () => {
    const rows = [closed('1', 1, 100, 200), noWindow('2', 1, 150)]
    expect(lastHolder(rows)?.vsId).toBe('1')
  })

  it('a row closed with no window ends at its replacement', () => {
    expect(lastHolder([noWindow('1', 1, 100), noWindow('2', 1, 150)])?.vsId).toBe('2')
    expect(lastHolder([closed('1', 1, 100, 120), noWindow('2', 1, 150)])?.vsId).toBe('2')
  })

  it('on a tie of window ends the row replaced last in event order wins', () => {
    expect(lastHolder([closed('1', 1, 100, 200, BigInt(1)), closed('2', 1, 120, 200, BigInt(2))])?.vsId).toBe('2')
    expect(lastHolder([closed('1', 1, 100, 200, BigInt(2)), closed('2', 1, 120, 200, BigInt(1))])?.vsId).toBe('1')
    expect(lastHolder([closed('1', 1, 100, 150, BigInt(1)), noWindow('2', 1, 150, BigInt(2))])?.vsId).toBe('2')
  })

  it('times of the size of a real chain compare as numbers', () => {
    const at = (s: number): bigint => BigInt(s) * BigInt(1_000_000_000) + BigInt('1700000000000000000')
    const a = { ...closed('1', 1, 1, 1), replacedAt: at(1), transitionUntil: at(5) }
    const b = { ...closed('2', 1, 1, 1), replacedAt: at(3), transitionUntil: null }
    expect(lastHolder([a, b])?.vsId).toBe('1')
  })
})
