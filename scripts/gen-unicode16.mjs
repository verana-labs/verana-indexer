#!/usr/bin/env node
// Writes src/resolver/eval/unicode16_data.ts: the Unicode 16.0.0 data that `\p{...}` and case folding in the
// regular expression engine read (no runtime lookup).
// Usage: scripts/gen-unicode16.mjs [ucd-dir] [out-file]
// <ucd-dir> holds UnicodeData.txt, PropList.txt, DerivedCoreProperties.txt, Scripts.txt, ScriptExtensions.txt,
// DerivedNormalizationProps.txt, CaseFolding.txt, PropertyAliases.txt, PropertyValueAliases.txt and emoji-data.txt of the 16.0.0 UCD; without it
// the files are downloaded from https://www.unicode.org/Public/16.0.0/ucd into a temporary directory.
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const VERSION = '16.0.0'
const BASE = `https://www.unicode.org/Public/${VERSION}/ucd`
const FILES = {
  'UnicodeData.txt': 'UnicodeData.txt',
  'PropList.txt': 'PropList.txt',
  'DerivedCoreProperties.txt': 'DerivedCoreProperties.txt',
  'Scripts.txt': 'Scripts.txt',
  'ScriptExtensions.txt': 'ScriptExtensions.txt',
  'CaseFolding.txt': 'CaseFolding.txt',
  'PropertyAliases.txt': 'PropertyAliases.txt',
  'PropertyValueAliases.txt': 'PropertyValueAliases.txt',
  'emoji-data.txt': 'emoji/emoji-data.txt',
}

// ECMA-262 16th edition, table of binary Unicode properties of the `u` flag (without the properties of strings)
const BINARY = [
  'ASCII_Hex_Digit',
  'Alphabetic',
  'Bidi_Control',
  'Bidi_Mirrored',
  'Case_Ignorable',
  'Cased',
  'Changes_When_Casefolded',
  'Changes_When_Casemapped',
  'Changes_When_Lowercased',
  'Changes_When_NFKC_Casefolded',
  'Changes_When_Titlecased',
  'Changes_When_Uppercased',
  'Dash',
  'Default_Ignorable_Code_Point',
  'Deprecated',
  'Diacritic',
  'Emoji',
  'Emoji_Component',
  'Emoji_Modifier',
  'Emoji_Modifier_Base',
  'Emoji_Presentation',
  'Extended_Pictographic',
  'Extender',
  'Grapheme_Base',
  'Grapheme_Extend',
  'Hex_Digit',
  'IDS_Binary_Operator',
  'IDS_Trinary_Operator',
  'ID_Continue',
  'ID_Start',
  'Ideographic',
  'Join_Control',
  'Logical_Order_Exception',
  'Lowercase',
  'Math',
  'Noncharacter_Code_Point',
  'Pattern_Syntax',
  'Pattern_White_Space',
  'Quotation_Mark',
  'Radical',
  'Regional_Indicator',
  'Sentence_Terminal',
  'Soft_Dotted',
  'Terminal_Punctuation',
  'Unified_Ideograph',
  'Uppercase',
  'Variation_Selector',
  'White_Space',
  'XID_Continue',
  'XID_Start',
]
// the one alias ECMA-262 gives where it is not the short name of PropertyAliases.txt
const ES_ALIAS = { White_Space: 'space' }
// with no alias line in PropertyAliases.txt; ES2025 names them itself
const SPECIAL_BINARY = ['ASCII', 'Any', 'Assigned']

const GC_GROUPS = {
  L: ['Lu', 'Ll', 'Lt', 'Lm', 'Lo'],
  LC: ['Lu', 'Ll', 'Lt'],
  M: ['Mn', 'Mc', 'Me'],
  N: ['Nd', 'Nl', 'No'],
  P: ['Pc', 'Pd', 'Ps', 'Pe', 'Pi', 'Pf', 'Po'],
  S: ['Sm', 'Sc', 'Sk', 'So'],
  Z: ['Zs', 'Zl', 'Zp'],
  C: ['Cc', 'Cf', 'Cs', 'Co', 'Cn'],
}

const MAX_CP = 0x10ffff

async function ucdDir() {
  const given = process.argv[2]
  if (given) return given
  const dir = mkdtempSync(join(tmpdir(), 'ucd16-'))
  for (const [name, path] of Object.entries(FILES)) {
    const res = await fetch(`${BASE}/${path}`)
    if (!res.ok) throw new Error(`${path}: HTTP ${res.status}`)
    writeFileSync(join(dir, name), new Uint8Array(await res.arrayBuffer()))
  }
  return dir
}

const dir = await ucdDir()
const outFile = process.argv[3] ?? new URL('../src/resolver/eval/unicode16_data.ts', import.meta.url).pathname
const read = (name) => {
  const text = readFileSync(join(dir, name), 'utf8')
  // UnicodeData.txt has no header; emoji-data.txt names the Emoji version, 16.0 for Unicode 16.0.0
  const head = text.split('\n', 8).join('\n')
  const stamp = name === 'emoji-data.txt' ? 'Emoji Version 16.0 ' : name === 'UnicodeData.txt' ? '' : `-${VERSION}.txt`
  if (!head.includes(stamp)) throw new Error(`${name} is not of Unicode ${VERSION}`)
  return text
}
const rows = (name) =>
  read(name)
    .split('\n')
    .map((l) => l.replace(/#.*/, '').trim())
    .filter((l) => l !== '')
    .map((l) => l.split(';').map((f) => f.trim()))
const span = (s) => {
  const [lo, hi] = s.split('..')
  return [Number.parseInt(lo, 16), Number.parseInt(hi ?? lo, 16)]
}

// ---- range sets: sorted, merged [lo, hi] pairs ----
const merge = (rs) => {
  const sorted = [...rs].sort((a, b) => a[0] - b[0])
  const out = []
  for (const [lo, hi] of sorted) {
    const last = out[out.length - 1]
    if (last && lo <= last[1] + 1) last[1] = Math.max(last[1], hi)
    else out.push([lo, hi])
  }
  return out
}
const complement = (rs) => {
  const out = []
  let from = 0
  for (const [lo, hi] of merge(rs)) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  if (from <= MAX_CP) out.push([from, MAX_CP])
  return out
}
// (gap from the previous end, length - 1) pairs in base 36, comma separated
const encode = (rs) => {
  const out = []
  let prev = 0
  for (const [lo, hi] of merge(rs)) {
    out.push((lo - prev).toString(36), (hi - lo).toString(36))
    prev = hi + 1
  }
  return out.join(',')
}
const count = (rs) => rs.reduce((n, [lo, hi]) => n + hi - lo + 1, 0)

// ---- aliases ----
const aliasLines = (file, prop) => rows(file).filter((r) => r[0] === prop)
// Hrkt (Katakana_Or_Hiragana) holds no code point and ECMA-262 does not list it
const NOT_IN_ES = ['Hrkt']
const valueNames = (prop) => {
  const byShort = new Map()
  for (const r of aliasLines('PropertyValueAliases.txt', prop))
    if (!NOT_IN_ES.includes(r[1])) byShort.set(r[1], r.slice(1))
  return byShort
}

// ---- general category ----
const gcRanges = new Map()
const mirrored = []
{
  let first = null
  for (const r of rows('UnicodeData.txt')) {
    const cp = Number.parseInt(r[0], 16)
    const name = r[1]
    let lo = cp
    if (name.endsWith(', First>')) {
      first = cp
      continue
    }
    if (name.endsWith(', Last>')) lo = first
    if (!gcRanges.has(r[2])) gcRanges.set(r[2], [])
    gcRanges.get(r[2]).push([lo, cp])
    if (r[9] === 'Y') mirrored.push([lo, cp])
  }
}
const gcNames = valueNames('gc')
const assignedGc = [...gcRanges.values()].flat()
gcRanges.set('Cn', complement(assignedGc))
for (const short of gcNames.keys()) {
  if (!(short in GC_GROUPS) && !gcRanges.has(short)) throw new Error(`no code point has gc=${short}`)
}
const GC = {}
for (const [short, rs] of [...gcRanges].sort((a, b) => a[0].localeCompare(b[0]))) {
  if (!gcNames.has(short)) throw new Error(`gc ${short} has no alias line`)
  GC[short] = encode(rs)
}
const GC_NAMES = {}
for (const [short, names] of gcNames) for (const n of names) GC_NAMES[n] = short
for (const g of Object.keys(GC_GROUPS)) if (GC_NAMES[g] !== g) throw new Error(`gc group ${g} missing`)

// ---- scripts ----
const scNames = valueNames('sc')
const scLong = new Map()
for (const [short, names] of scNames) for (const n of names) scLong.set(n, short)
const sc = new Map()
for (const r of rows('Scripts.txt')) {
  const short = scLong.get(r[1])
  if (!short) throw new Error(`Scripts.txt: unknown script ${r[1]}`)
  if (!sc.has(short)) sc.set(short, [])
  sc.get(short).push(span(r[0]))
}
sc.set('Zzzz', complement([...sc.values()].flat()))
const scx = new Map()
{
  const listed = []
  for (const r of rows('ScriptExtensions.txt')) {
    const [lo, hi] = span(r[0])
    const scripts = r[1].split(/\s+/)
    for (const s of scripts) if (!scNames.has(s)) throw new Error(`ScriptExtensions.txt: unknown script ${s}`)
    listed.push({ lo, hi, scripts })
  }
  const listedRanges = listed.map((e) => [e.lo, e.hi])
  const extra = new Map()
  for (const e of listed) for (const s of e.scripts) extra.set(s, [...(extra.get(s) ?? []), [e.lo, e.hi]])
  // a listed code point has only the scripts it lists
  const unlisted = complement(listedRanges)
  const inter = (a, b) => {
    const out = []
    for (const x of merge(a))
      for (const y of merge(b)) {
        const lo = Math.max(x[0], y[0])
        const hi = Math.min(x[1], y[1])
        if (lo <= hi) out.push([lo, hi])
      }
    return out
  }
  for (const short of sc.keys()) {
    const set = merge([...inter(sc.get(short), unlisted), ...(extra.get(short) ?? [])])
    if (encode(set) !== encode(sc.get(short))) scx.set(short, set)
  }
}
const SC = {}
for (const short of [...scNames.keys()].sort()) SC[short] = encode(sc.get(short) ?? [])
const SCX = {}
for (const [short, rs] of [...scx].sort((a, b) => a[0].localeCompare(b[0]))) SCX[short] = encode(rs)
const SC_NAMES = {}
for (const [short, names] of scNames) for (const n of names) SC_NAMES[n] = short

// ---- binary properties ----
const binaryByName = new Map()
const collect = (file) => {
  for (const r of rows(file)) {
    if (r.length !== 2 || !(BINARY.includes(r[1]) || r[1] === 'Bidi_Mirrored')) continue
    if (!binaryByName.has(r[1])) binaryByName.set(r[1], [])
    binaryByName.get(r[1]).push(span(r[0]))
  }
}
collect('PropList.txt')
collect('DerivedCoreProperties.txt')
collect('emoji-data.txt')
collect('DerivedNormalizationProps.txt')
binaryByName.set('Bidi_Mirrored', mirrored)
const BIN = {}
const BIN_NAMES = {}
const aliasRows = rows('PropertyAliases.txt')
for (const name of BINARY) {
  const ranges = binaryByName.get(name)
  if (!ranges || ranges.length === 0) throw new Error(`no data for binary property ${name}`)
  BIN[name] = encode(ranges)
  const line = aliasRows.find((r) => r.includes(name))
  if (!line) throw new Error(`no alias line for ${name}`)
  // ECMA-262 lists the property and one alias: the short name, `space` for White_Space
  for (const n of [name, ES_ALIAS[name] ?? line[0]]) BIN_NAMES[n] = name
}
BIN.ASCII = encode([[0, 0x7f]])
BIN.Any = encode([[0, MAX_CP]])
BIN.Assigned = encode(complement(gcRanges.get('Cn')))
for (const n of SPECIAL_BINARY) BIN_NAMES[n] = n

// ---- simple case folding (statuses C and S) ----
const fold = []
for (const r of rows('CaseFolding.txt')) {
  if (r[1] !== 'C' && r[1] !== 'S') continue
  fold.push([Number.parseInt(r[0], 16), Number.parseInt(r[2], 16)])
}
fold.sort((a, b) => a[0] - b[0])
const FOLD = fold.flatMap(([from, to]) => [from.toString(36), (to - from).toString(36)]).join(',')

// ---- output ----
const q = (v) => {
  if (/['\\]/.test(v)) throw new Error(`cannot quote ${v}`)
  return `'${v}'`
}
const key = (k) => (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(k) ? k : q(k))
const obj = (o) =>
  `{\n${Object.entries(o)
    .map(([k, v]) => `  ${key(k)}: ${q(v)},`)
    .join('\n')}\n}`
const groups = `{\n${Object.entries(GC_GROUPS)
  .map(([k, v]) => `  ${key(k)}: [${v.map((x) => `'${x}'`).join(', ')}],`)
  .join('\n')}\n}`

const text = `// biome-ignore-all format: generated
// Generated by scripts/gen-unicode16.mjs from the Unicode Character Database ${VERSION}; do not edit.
// Ranges are "gap,length" pairs in base 36 (gap from the end of the previous range plus one; length is last - first).

export const UNICODE_VERSION = '${VERSION}'

// General_Category value (short name) to code points
export const GC: Record<string, string> = ${obj(GC)}

// every name of a General_Category value, to its short name
export const GC_NAMES: Record<string, string> = ${obj(GC_NAMES)}

// grouped General_Category values to the values they unite
export const GC_GROUPS: Record<string, string[]> = ${groups}

// Script value (short name) to code points
export const SC: Record<string, string> = ${obj(SC)}

// Script_Extensions value (short name) to code points, where it differs from Script
export const SCX: Record<string, string> = ${obj(SCX)}

// every name of a Script value, to its short name
export const SC_NAMES: Record<string, string> = ${obj(SC_NAMES)}

// binary property (canonical name) to code points
export const BINARY: Record<string, string> = ${obj(BIN)}

// every name of a binary property, to its canonical name
export const BINARY_NAMES: Record<string, string> = ${obj(BIN_NAMES)}

// simple case folding (status C and S): "code point,delta to its folded code point" pairs in base 36, by code point
export const CASE_FOLD = ${q(FOLD)}
`
writeFileSync(outFile, text)
process.stdout.write(
  `${outFile}: ${text.length} bytes; Cn ${count(gcRanges.get('Cn'))} code points, ${sc.size} scripts, ${scx.size} with extensions, ${fold.length} folds\n`
)
