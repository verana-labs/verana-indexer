import { Buffer } from 'node:buffer'
import { LEGACY_DEC_FIELDS } from '../../gen/legacy_dec_fields'

const SCALE = 18
const WIRE = /^(-?)(\d+)$/

// the node's scaled integer ("50000000000000000") as 18 fractional digits ("0.050000000000000000");
// anything that is not a plain integer (empty, already decimal) is returned as it is
export function renderDec18(wire: string): string {
  const m = WIRE.exec(wire)
  if (!m) return wire
  const digits = m[2].replace(/^0+(?=\d)/, '').padStart(SCALE + 1, '0')
  const int = digits.slice(0, -SCALE)
  const frac = digits.slice(-SCALE)
  const zero = int === '0' && /^0+$/.test(frac)
  return `${m[1] && !zero ? '-' : ''}${int}.${frac}`
}

// a bytes field holds the ASCII digits of the scaled integer, which proto JSON renders as base64
function renderDec18Bytes(base64: string): string {
  const wire = Buffer.from(base64, 'base64').toString('latin1')
  return WIRE.test(wire) ? renderDec18(wire) : base64
}

interface Node {
  leaf: 'string' | 'bytes' | null
  children: Map<string, Node>
}

const tries = new Map<string, Node | null>()

function trieOf(name: string): Node | null {
  const cached = tries.get(name)
  if (cached !== undefined) return cached
  const paths = LEGACY_DEC_FIELDS[name]
  let root: Node | null = null
  if (paths) {
    root = { leaf: null, children: new Map() }
    for (const p of paths) {
      let at = root
      const bytes = p.endsWith(':bytes')
      for (const seg of p.replace(/:bytes$/, '').split('.')) {
        const key = seg.replace(/\[\]$/, '')
        let child = at.children.get(key)
        if (!child) {
          child = { leaf: null, children: new Map() }
          at.children.set(key, child)
        }
        at = child
      }
      at.leaf = bytes ? 'bytes' : 'string'
    }
  }
  tries.set(name, root)
  return root
}

function apply(value: unknown, node: Node): unknown {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) value[i] = apply(value[i], node)
    return value
  }
  if (node.leaf)
    return typeof value === 'string' ? (node.leaf === 'bytes' ? renderDec18Bytes(value) : renderDec18(value)) : value
  if (typeof value === 'object' && value !== null) {
    const o = value as Record<string, unknown>
    for (const [key, child] of node.children) if (key in o) o[key] = apply(o[key], child)
  }
  return value
}

// renders every LegacyDec value of a decoded message's JSON with 18 fractional digits, in place;
// `typeUrl` is the message's type URL
export function renderLegacyDecs<T>(typeUrl: string, json: T): T {
  const trie = trieOf(typeUrl.startsWith('/') ? typeUrl.slice(1) : typeUrl)
  return trie ? (apply(json, trie) as T) : json
}
