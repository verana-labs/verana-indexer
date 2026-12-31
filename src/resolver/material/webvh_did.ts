import { domainToASCII, domainToUnicode } from 'node:url'

// The method-specific identifier of did:webvh 1.0, validated and decoded
export interface WebvhDid {
  scid: string
  // the domain after IDNA processing
  domain: string
  port: number | null
  // the path segments, percent-encoded again as RFC 3986 says
  path: string[]
}

export const SCID = /^[1-9A-HJ-NP-Za-km-z]{46}$/

const DOMAIN_CHARS = /^[A-Za-z0-9.%-]+$/
const SEGMENT_CHARS = /^[A-Za-z0-9._%-]+$/
const BROKEN_PERCENT = /%(?![0-9A-Fa-f]{2})/
const PORT = /%3[Aa]([0-9]{1,5})$/
// ASCII that no domain name holds, and that the host parser would decode or cut at
// biome-ignore lint/suspicious/noControlCharactersInRegex: control characters are refused
const NOT_IN_DOMAIN = /[\x00-\x2c/:-@[-`{-\x7f]/
// IDNA2008 allows letters, marks, digits and a few exceptions in a U-label
const U_LABEL =
  // biome-ignore lint/suspicious/noMisleadingCharacterClass: the joiners are single code points here
  /^[\p{Ll}\p{Lo}\p{Lm}\p{Nd}\p{Mn}\p{Mc}\u00b7\u0375\u05f3\u05f4\u06fd\u06fe\u0f0b\u3007\u30fb\u200c\u200d-]+$/u
// but not these letters and marks: exceptions, old Hangul jamo and three blocks of symbols (RFC 5892)
const DISALLOWED =
  // biome-ignore lint/suspicious/noMisleadingCharacterClass: the marks are single code points here
  /[\u0640\u07fa\u302e\u302f\u3031-\u3035\u303b\u1100-\u11ff\ua960-\ua97f\ud7b0-\ud7ff\u20d0-\u20ff\u{1d100}-\u{1d24f}]/u
// a last label of this form makes a URL parser read the host as IPv4
const NUMBER = /^([0-9]+|0x[0-9a-f]*)$/

function decode(text: string): string | null {
  try {
    return decodeURIComponent(text)
  } catch {
    return null
  }
}

function validLabel(label: string): boolean {
  if (label.length === 0 || label.length > 63 || label.startsWith('-') || label.endsWith('-')) return false
  if (!label.startsWith('xn--')) return true
  const unicode = domainToUnicode(label)
  // RFC 5891 refuses a U-label that is not in NFC, starts with a mark, or has hyphens in its third and fourth place
  if (unicode !== unicode.normalize('NFC') || /^\p{M}|^..--/u.test(unicode)) return false
  return unicode !== label && U_LABEL.test(unicode) && !DISALLOWED.test(unicode) && domainToASCII(unicode) === label
}

// Character by character, as UTS 46 maps them: Node 22 takes ẞ for ss and refuses some capital letters
const lowerCase = (text: string): string => Array.from(text, (c) => c.toLowerCase()).join('')

// at most 4 code points compose into one, each of up to 12 percent-encoded characters
const MAX_ENCODED_DOMAIN = 253 * 48

function domainOf(encoded: string): string | null {
  if (encoded.length > MAX_ENCODED_DOMAIN) return null
  if (!DOMAIN_CHARS.test(encoded) || BROKEN_PERCENT.test(encoded)) return null
  const parts = encoded.split('.')
  if (parts.length < 2 || parts.includes('')) return null
  const decoded = decode(encoded)?.normalize('NFC')
  if (decoded === undefined || NOT_IN_DOMAIN.test(decoded)) return null
  const ascii = domainToASCII(lowerCase(decoded))
  if (ascii.length > 253 || !/^[a-z0-9.-]+$/.test(ascii)) return null
  const labels = ascii.split('.')
  if (labels.length < 2 || !labels.every(validLabel) || NUMBER.test(labels[labels.length - 1])) return null
  return ascii
}

function segmentOf(encoded: string): string | null {
  if (!SEGMENT_CHARS.test(encoded) || encoded === '.' || encoded === '..') return null
  // without a percent sign a segment is its own decoded and encoded form
  if (!encoded.includes('%')) return encoded
  if (BROKEN_PERCENT.test(encoded)) return null
  const s = decode(encoded)
  if (s === null || s === '.' || s === '..') return null
  if (s.includes('/') || s.includes('\\') || s.includes('\0') || /^[\s\u0085]|[\s\u0085]$/.test(s)) return null
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`)
}

// Null for a text that is not a did:webvh DID
export function parseWebvhDid(did: string): WebvhDid | null {
  const [scheme, method, scid, host, ...rest] = did.split(':')
  if (scheme !== 'did' || method !== 'webvh' || host === undefined || !SCID.test(scid)) return null
  const port = PORT.exec(host)
  const name = port ? host.slice(0, port.index) : host
  if (/%3a/i.test(name) || (port && (Number(port[1]) < 1 || Number(port[1]) > 65535))) return null
  const domain = domainOf(name)
  if (domain === null) return null
  const path: string[] = []
  for (const part of rest) {
    const segment = segmentOf(part)
    if (segment === null) return null
    path.push(segment)
  }
  return { scid, domain, port: port ? Number(port[1]) : null, path }
}
