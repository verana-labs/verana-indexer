#!/usr/bin/env node
// Writes src/gen/legacy_dec_fields.ts: the JSON field paths holding a LegacyDec, per message.
// Usage: scripts/gen-legacy-dec.mjs <node-src-dir> [out-file]
// Reads the node protos plus the cosmos-sdk and cosmos-group protos at the versions of <node-src-dir>/go.mod,
// from the Go module cache (GOMODCACHE, default ~/go/pkg/mod). The node commit is taken from NODE_COMMIT.
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

const NODE = process.argv[2]
if (!NODE || !fs.existsSync(path.join(NODE, 'proto/verana'))) {
  process.stderr.write('usage: gen-legacy-dec.mjs <node-src-dir> [out-file]\n')
  process.exit(2)
}
const OUT =
  process.argv[3] ?? path.join(path.dirname(new URL(import.meta.url).pathname), '../src/gen/legacy_dec_fields.ts')
const COMMIT = process.env.NODE_COMMIT ?? 'unknown'
const MODCACHE = process.env.GOMODCACHE ?? path.join(os.homedir(), 'go/pkg/mod')

// packages whose messages are listed, besides every verana.* package
const SDK_PACKAGES = [
  'cosmos.auth.v1beta1',
  'cosmos.authz.v1beta1',
  'cosmos.bank.v1beta1',
  'cosmos.consensus.v1',
  'cosmos.distribution.v1beta1',
  'cosmos.feegrant.v1beta1',
  'cosmos.gov.v1',
  'cosmos.group.v1',
  'cosmos.mint.v1beta1',
  'cosmos.slashing.v1beta1',
  'cosmos.staking.v1beta1',
  'cosmos.upgrade.v1beta1',
]
const DEC = 'cosmossdk.io/math.LegacyDec'
const SCALARS = new Set([
  'double',
  'float',
  'int32',
  'int64',
  'uint32',
  'uint64',
  'sint32',
  'sint64',
  'fixed32',
  'fixed64',
  'sfixed32',
  'sfixed64',
  'bool',
  'string',
  'bytes',
])

function goMod(name) {
  const line = fs
    .readFileSync(path.join(NODE, 'go.mod'), 'utf8')
    .split('\n')
    .find((l) => new RegExp(`^\\s*${name.replace(/[./]/g, '\\$&')}\\s+v`).test(l))
  if (!line) throw new Error(`${name} not in go.mod`)
  return line.trim().split(/\s+/)[1]
}
const sdkVersion = goMod('github.com/cosmos/cosmos-sdk')
const groupVersion = goMod('github.com/verana-labs/cosmos-group')
const ROOTS = [
  path.join(NODE, 'proto'),
  path.join(MODCACHE, `github.com/cosmos/cosmos-sdk@${sdkVersion}/proto`),
  path.join(MODCACHE, `github.com/verana-labs/cosmos-group@${groupVersion}/proto`),
]
for (const r of ROOTS) if (!fs.existsSync(r)) throw new Error(`missing ${r}`)

function tokenize(src) {
  const toks = []
  let i = 0
  while (i < src.length) {
    const c = src[i]
    if (/\s/.test(c)) i++
    else if (src.startsWith('//', i)) i = src.indexOf('\n', i) < 0 ? src.length : src.indexOf('\n', i)
    else if (src.startsWith('/*', i)) i = src.indexOf('*/', i) + 2
    else if (c === '"' || c === "'") {
      let j = i + 1
      while (src[j] !== c) j += src[j] === '\\' ? 2 : 1
      toks.push({ s: src.slice(i + 1, j), str: true })
      i = j + 1
    } else if (/[A-Za-z0-9_.\-+]/.test(c)) {
      let j = i
      while (j < src.length && /[A-Za-z0-9_.\-+]/.test(src[j])) j++
      toks.push({ s: src.slice(i, j) })
      i = j
    } else {
      toks.push({ s: c })
      i++
    }
  }
  return toks
}

const messages = new Map() // full name -> { fields: [{ name, type, repeated, map, dec }] }
const enums = new Set()

function parseFile(file) {
  const toks = tokenize(fs.readFileSync(file, 'utf8'))
  let p = 0
  const is = (s) => toks[p]?.s === s && !toks[p].str
  const next = () => toks[p++]
  const skipTo = (end) => {
    let depth = 0
    while (p < toks.length) {
      const t = next()
      if (t.str) continue
      if (t.s === '{' || t.s === '[' || t.s === '(') depth++
      else if (t.s === '}' || t.s === ']' || t.s === ')') depth--
      else if (t.s === end && depth <= 0) return
    }
  }
  const skipBlock = () => {
    while (!is('{')) next()
    let depth = 0
    do {
      const t = next()
      if (t.str) continue
      if (t.s === '{') depth++
      else if (t.s === '}') depth--
    } while (depth > 0)
  }
  let pkg = ''

  const parseOptions = () => {
    // at '[': returns the option list as [{ name, value }]
    next()
    const opts = []
    let name = ''
    let value = []
    let inValue = false
    let depth = 0
    for (;;) {
      const t = next()
      if (!t.str && t.s === '[') depth++
      if (!t.str && t.s === ']') {
        if (depth === 0) break
        depth--
      }
      if (!t.str && t.s === ',' && depth === 0) {
        opts.push({ name, value })
        name = ''
        value = []
        inValue = false
      } else if (!t.str && t.s === '=' && depth === 0 && !inValue) inValue = true
      else if (inValue) value.push(t)
      else name += t.s
    }
    if (name) opts.push({ name, value })
    return opts
  }

  const parseMessage = (scope) => {
    const name = next().s
    const full = `${scope}.${name}`
    const msg = { fields: [] }
    if (messages.has(full)) throw new Error(`duplicate message ${full} in ${file}`)
    messages.set(full, msg)
    next() // {
    const body = () => {
      for (;;) {
        const t = toks[p]
        if (t.s === '}' && !t.str) {
          next()
          return
        }
        if (t.s === 'message') {
          next()
          parseMessage(full)
        } else if (t.s === 'enum') {
          next()
          enums.add(`${full}.${next().s}`)
          skipBlock()
        } else if (t.s === 'option' || t.s === 'reserved' || t.s === 'extensions') skipTo(';')
        else if (t.s === 'extend') {
          next()
          skipBlock()
        } else if (t.s === 'oneof') {
          next()
          next()
          next() // {
          body()
        } else field()
      }
    }
    const field = () => {
      let repeated = false
      let map = false
      if (['repeated', 'optional', 'required'].includes(toks[p].s)) repeated = next().s === 'repeated'
      let type
      if (toks[p].s === 'map') {
        map = true
        next()
        skipTo('>')
        type = 'map'
      } else type = next().s
      const fname = next().s
      next() // =
      next() // number
      let opts = []
      if (is('[')) opts = parseOptions()
      next() // ;
      const dec = opts.some((o) => o.name === '(gogoproto.customtype)' && o.value[0]?.s === DEC)
      msg.fields.push({ name: fname, type, repeated, map, dec })
    }
    body()
  }

  while (p < toks.length) {
    const t = next()
    if (t.s === 'package') {
      pkg = next().s
      next()
    } else if (t.s === 'message') parseMessage(pkg)
    else if (t.s === 'enum') {
      enums.add(`${pkg}.${next().s}`)
      skipBlock()
    } else if (t.s === 'service' || t.s === 'extend') skipBlock()
    else if (t.s === 'syntax' || t.s === 'import' || t.s === 'option') skipTo(';')
    else if (t.s === ';') continue
    else throw new Error(`${file}: unexpected '${t.s}'`)
  }
}

function listProtos(dir, out = []) {
  for (const e of fs.readdirSync(dir, { withFileTypes: true }).sort((a, b) => (a.name < b.name ? -1 : 1))) {
    const full = path.join(dir, e.name)
    if (e.isDirectory()) listProtos(full, out)
    else if (e.name.endsWith('.proto')) out.push(full)
  }
  return out
}
for (const root of ROOTS) for (const f of listProtos(root)) parseFile(f)

const jsonName = (n) => n.replace(/_+([a-z0-9])/g, (_, c) => c.toUpperCase())

function resolve(scope, type) {
  if (SCALARS.has(type)) return { kind: 'scalar' }
  if (type.startsWith('google.protobuf.')) return { kind: 'leaf' }
  const parts = scope.split('.')
  const want = type.startsWith('.')
    ? [type.slice(1)]
    : parts.map((_, i) => [...parts.slice(0, parts.length - i), type].join('.')).concat(type)
  for (const w of want) {
    if (messages.has(w)) return { kind: 'message', name: w }
    if (enums.has(w)) return { kind: 'leaf' }
  }
  throw new Error(`cannot resolve ${type} in ${scope}`)
}

function paths(name, stack = []) {
  const out = []
  for (const f of messages.get(name).fields) {
    const key = `${jsonName(f.name)}${f.repeated ? '[]' : ''}`
    if (f.map) continue
    if (f.dec) {
      if (f.type !== 'string' && f.type !== 'bytes') throw new Error(`${name}.${f.name}: LegacyDec on ${f.type}`)
      out.push(f.type === 'bytes' ? `${key}:bytes` : key)
      continue
    }
    const r = resolve(name, f.type)
    if (r.kind !== 'message' || stack.includes(r.name)) continue
    for (const sub of paths(r.name, [...stack, name])) out.push(`${key}.${sub}`)
  }
  return out
}

for (const [name, m] of messages) {
  for (const f of m.fields) {
    if (f.map) continue
    resolve(name, f.type)
  }
}

const emit = (name) => name.startsWith('verana.') || SDK_PACKAGES.includes(name.slice(0, name.lastIndexOf('.')))
const table = []
for (const name of [...messages.keys()].sort()) {
  if (!emit(name)) continue
  const p = paths(name)
  if (p.length) table.push([name, [...new Set(p)].sort()])
}

const lines = [
  '// Code generated by scripts/gen-legacy-dec.mjs. DO NOT EDIT.',
  `// sources: verana-node ${COMMIT}, cosmos-sdk ${sdkVersion}, cosmos-group ${groupVersion}`,
  '// JSON key paths of the LegacyDec values of each message; `[]` marks a repeated field and `:bytes` a bytes field',
  '// (base64 of the ASCII digits of the scaled integer).',
  'export const LEGACY_DEC_FIELDS: Readonly<Record<string, readonly string[]>> = {',
  ...table.map(([n, p]) => `  '${n}': [${p.map((x) => `'${x}'`).join(', ')}],`),
  '}',
  '',
]
fs.mkdirSync(path.dirname(OUT), { recursive: true })
fs.writeFileSync(OUT, lines.join('\n'))
const count = table.reduce((n, [, p]) => n + p.length, 0)
process.stdout.write(
  `legacy dec fields: ${table.length} messages, ${count} paths -> ${path.relative(process.cwd(), OUT)}\n`
)
