// Unicode 16.0.0 as the regular expression engine reads it: the properties ECMA-262 16th edition allows in `\p{...}`
// of a `u` pattern, and simple case folding. The data is checked in (`unicode16_data.ts`), never read from the
// runtime, so every indexer gets the same result whatever Unicode version its Node.js carries.
import { BINARY, BINARY_NAMES, CASE_FOLD, GC, GC_GROUPS, GC_NAMES, SC, SC_NAMES, SCX } from './unicode16_data'

export type Range = [number, number]

export const MAX_CP = 0x10ffff

export function merge(rs: Range[]): Range[] {
  const out: Range[] = []
  for (const [lo, hi] of [...rs].sort((a, b) => a[0] - b[0])) {
    const last = out[out.length - 1]
    if (last !== undefined && lo <= last[1] + 1) last[1] = Math.max(last[1], hi)
    else out.push([lo, hi])
  }
  return out
}

export function complement(rs: Range[]): Range[] {
  const out: Range[] = []
  let from = 0
  for (const [lo, hi] of merge(rs)) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  if (from <= MAX_CP) out.push([from, MAX_CP])
  return out
}

// `rs` is merged
export function contains(rs: Range[], c: number): boolean {
  let lo = 0
  let hi = rs.length - 1
  while (lo <= hi) {
    const mid = (lo + hi) >> 1
    const r = rs[mid] as Range
    if (c < r[0]) hi = mid - 1
    else if (c > r[1]) lo = mid + 1
    else return true
  }
  return false
}

function decode(text: string): Range[] {
  const out: Range[] = []
  if (text === '') return out
  const parts = text.split(',')
  let prev = 0
  for (let i = 0; i < parts.length; i += 2) {
    const lo = prev + Number.parseInt(parts[i] as string, 36)
    const hi = lo + Number.parseInt(parts[i + 1] as string, 36)
    out.push([lo, hi])
    prev = hi + 1
  }
  return out
}

const decoded = new Map<string, Range[]>()
const cached = (id: string, text: string): Range[] => {
  let rs = decoded.get(id)
  if (rs === undefined) {
    rs = decode(text)
    decoded.set(id, rs)
  }
  return rs
}

const own = <T>(table: Record<string, T>, name: string): T | undefined =>
  Object.hasOwn(table, name) ? table[name] : undefined

function generalCategory(short: string): Range[] {
  const members = own(GC_GROUPS, short)
  if (members !== undefined) return merge(members.flatMap(generalCategory))
  return cached(`gc:${short}`, GC[short] as string)
}

const script = (short: string): Range[] => cached(`sc:${short}`, SC[short] as string)
const scriptExtensions = (short: string): Range[] => {
  const text = own(SCX, short)
  return text === undefined ? script(short) : cached(`scx:${short}`, text)
}

const GC_KEYS = ['General_Category', 'gc']
const SC_KEYS = ['Script', 'sc']
const SCX_KEYS = ['Script_Extensions', 'scx']

// The code points of `\p{key=value}` (`value` null: `\p{key}`), or null when ECMA-262 does not define the property
export function propertyRanges(key: string, value: string | null): Range[] | null {
  if (value === null) {
    const gc = own(GC_NAMES, key)
    if (gc !== undefined) return generalCategory(gc)
    const bin = own(BINARY_NAMES, key)
    return bin === undefined ? null : cached(`bin:${bin}`, BINARY[bin] as string)
  }
  if (GC_KEYS.includes(key)) {
    const gc = own(GC_NAMES, value)
    return gc === undefined ? null : generalCategory(gc)
  }
  const sc = SC_KEYS.includes(key) || SCX_KEYS.includes(key) ? own(SC_NAMES, value) : undefined
  if (sc === undefined) return null
  return SC_KEYS.includes(key) ? script(sc) : scriptExtensions(sc)
}

// ---- simple case folding (status C and S), the Canonicalize of a `u` pattern with `i` ----

interface Folding {
  // every code point that has a folding partner, ascending, and the code points that fold as it does
  members: { cp: number; cls: number[] }[]
  byCp: Map<number, number[]>
}
let folding: Folding | undefined

function foldingTable(): Folding {
  if (folding !== undefined) return folding
  const parts = CASE_FOLD.split(',')
  const classes = new Map<number, Set<number>>()
  for (let i = 0; i < parts.length; i += 2) {
    const from = Number.parseInt(parts[i] as string, 36)
    const to = from + Number.parseInt(parts[i + 1] as string, 36)
    const cls = classes.get(to) ?? new Set([to])
    cls.add(from)
    classes.set(to, cls)
  }
  const members: Folding['members'] = []
  const byCp = new Map<number, number[]>()
  for (const set of classes.values()) {
    const cls = [...set].sort((a, b) => a - b)
    for (const cp of cls) {
      members.push({ cp, cls })
      byCp.set(cp, cls)
    }
  }
  members.sort((a, b) => a.cp - b.cp)
  folding = { members, byCp }
  return folding
}

const SMALL_SET = 64

// A character set under `i`: with every member, every code point that folds as it does
export function foldClosure(rs: Range[]): Range[] {
  const merged = merge(rs)
  const { members, byCp } = foldingTable()
  const extra: Range[] = []
  const add = (cls: number[]): void => {
    for (const c of cls) extra.push([c, c])
  }
  // a set of a few code points, the common case, is looked up one by one
  let size = 0
  for (const [lo, hi] of merged) size += hi - lo + 1
  if (size <= SMALL_SET) {
    for (const [lo, hi] of merged)
      for (let c = lo; c <= hi; c++) {
        const cls = byCp.get(c)
        if (cls !== undefined) add(cls)
      }
  } else {
    for (const { cp, cls } of members) if (contains(merged, cp)) add(cls)
  }
  return extra.length === 0 ? merged : merge([...merged, ...extra])
}
