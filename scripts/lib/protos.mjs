// Parser of the proto files the generators read: the node protos plus the cosmos-sdk and cosmos-group protos at the
// versions of <node-src-dir>/go.mod, from the Go module cache (GOMODCACHE, default ~/go/pkg/mod).
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

export const SCALARS = new Set([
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

export const DEC = 'cosmossdk.io/math.LegacyDec'
export const INT = 'cosmossdk.io/math.Int'

export function loadProtos(NODE) {
  const MODCACHE = process.env.GOMODCACHE ?? path.join(os.homedir(), 'go/pkg/mod')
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

  const messages = new Map() // full name -> { fields: [{ name, type, repeated, map, dec }], signers: [`cosmos.msg.v1.signer` field names] }
  // full name -> [[value name, number]]
  const enums = new Map()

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
    const parseEnum = () => {
      // after the name: `{ NAME = n [opts]; ... }`
      const values = []
      while (!is('{')) next()
      next()
      while (!is('}')) {
        const t = next()
        if (t.str) continue
        if (t.s === 'option' || t.s === 'reserved') skipTo(';')
        else if (t.s === ';') continue
        else {
          next() // =
          values.push([t.s, Number(next().s)])
          if (is('[')) parseOptions()
          next() // ;
        }
      }
      next()
      return values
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
      const msg = { fields: [], signers: [] }
      if (messages.has(full)) throw new Error(`duplicate message ${full} in ${file}`)
      messages.set(full, msg)
      next() // {
      const body = (oneof = null) => {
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
            const ename = next().s
            enums.set(`${full}.${ename}`, parseEnum())
          } else if (t.s === 'option') {
            const start = p
            skipTo(';')
            const opt = toks.slice(start + 1, p)
            const signer = opt.find((o) => o.str)
            if (
              opt
                .map((o) => o.s)
                .join('')
                .startsWith('(cosmos.msg.v1.signer)=') &&
              signer
            )
              msg.signers.push(signer.s)
          } else if (t.s === 'reserved' || t.s === 'extensions') skipTo(';')
          else if (t.s === 'extend') {
            next()
            skipBlock()
          } else if (t.s === 'oneof') {
            next()
            const group = next().s
            next() // {
            body(group)
          } else field(oneof)
        }
      }
      const field = (oneof) => {
        let repeated = false
        let map = false
        let mapKey = null
        let mapValue = null
        if (['repeated', 'optional', 'required'].includes(toks[p].s)) repeated = next().s === 'repeated'
        let type
        if (toks[p].s === 'map') {
          map = true
          next()
          next() // <
          mapKey = next().s
          next() // ,
          mapValue = next().s
          next() // >
          type = 'map'
        } else type = next().s
        const fname = next().s
        next() // =
        next() // number
        let opts = []
        if (is('[')) opts = parseOptions()
        next() // ;
        const _dec = opts.some((o) => o.name === '(gogoproto.customtype)' && o.value[0]?.s === DEC)
        const opt = (name) => opts.find((o) => o.name === `(gogoproto.${name})`)
        const custom = opt('customtype')?.value[0]?.s ?? null
        msg.fields.push({
          name: fname,
          type,
          repeated,
          map,
          mapKey,
          mapValue,
          dec: custom === DEC,
          customtype: custom,
          nullable: opt('nullable')?.value[0]?.s !== 'false',
          stdtime: opt('stdtime')?.value[0]?.s === 'true',
          stdduration: opt('stdduration')?.value[0]?.s === 'true',
          oneof,
        })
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
        const ename = next().s
        enums.set(`${pkg}.${ename}`, parseEnum())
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

  return { messages, enums, sdkVersion, groupVersion }
}
