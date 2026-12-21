// RFC 3986: the URI-reference grammar of section 4.1 and the reference resolution of section 5.2. Pure, no library.

const PCT = '%[0-9A-Fa-f]{2}'
const UNRESERVED = '[A-Za-z0-9\\-._~]'
const SUB_DELIMS = "[!$&'()*+,;=]"
const PCHAR = `(?:${UNRESERVED}|${PCT}|${SUB_DELIMS}|[:@])`
const SEGMENT = `${PCHAR}*`
const SEGMENT_NZ = `${PCHAR}+`
const SEGMENT_NZ_NC = `(?:${UNRESERVED}|${PCT}|${SUB_DELIMS}|@)+`
const SCHEME = '[A-Za-z][A-Za-z0-9+.\\-]*'
const USERINFO = `(?:${UNRESERVED}|${PCT}|${SUB_DELIMS}|:)*`
const DEC_OCTET = '(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])'
const IPV4 = `${DEC_OCTET}(?:\\.${DEC_OCTET}){3}`
const H16 = '[0-9A-Fa-f]{1,4}'
const LS32 = `(?:${H16}:${H16}|${IPV4})`
const IPV6 = [
  `(?:${H16}:){6}${LS32}`,
  `::(?:${H16}:){5}${LS32}`,
  `(?:${H16})?::(?:${H16}:){4}${LS32}`,
  `(?:(?:${H16}:){0,1}${H16})?::(?:${H16}:){3}${LS32}`,
  `(?:(?:${H16}:){0,2}${H16})?::(?:${H16}:){2}${LS32}`,
  `(?:(?:${H16}:){0,3}${H16})?::${H16}:${LS32}`,
  `(?:(?:${H16}:){0,4}${H16})?::${LS32}`,
  `(?:(?:${H16}:){0,5}${H16})?::${H16}`,
  `(?:(?:${H16}:){0,6}${H16})?::`,
].join('|')
const IPV_FUTURE = `v[0-9A-Fa-f]+\\.(?:${UNRESERVED}|${SUB_DELIMS}|:)+`
const IP_LITERAL = `\\[(?:${IPV6}|${IPV_FUTURE})\\]`
const REG_NAME = `(?:${UNRESERVED}|${PCT}|${SUB_DELIMS})*`
const HOST = `(?:${IP_LITERAL}|${IPV4}|${REG_NAME})`
const AUTHORITY = `(?:${USERINFO}@)?${HOST}(?::[0-9]*)?`
const PATH_ABEMPTY = `(?:/${SEGMENT})*`
const PATH_ABSOLUTE = `/(?:${SEGMENT_NZ}(?:/${SEGMENT})*)?`
const PATH_NOSCHEME = `${SEGMENT_NZ_NC}(?:/${SEGMENT})*`
const PATH_ROOTLESS = `${SEGMENT_NZ}(?:/${SEGMENT})*`
const QUERY = `(?:${PCHAR}|[/?])*`
const FRAGMENT = QUERY
const HIER_PART = `(?://${AUTHORITY}${PATH_ABEMPTY}|${PATH_ABSOLUTE}|${PATH_ROOTLESS}|)`
const RELATIVE_PART = `(?://${AUTHORITY}${PATH_ABEMPTY}|${PATH_ABSOLUTE}|${PATH_NOSCHEME}|)`
const TAIL = `(?:\\?${QUERY})?(?:#${FRAGMENT})?`
const URI_REFERENCE = new RegExp(`^(?:${SCHEME}:${HIER_PART}|${RELATIVE_PART})${TAIL}$`)

// `text` is a URI-reference (RFC 3986 section 4.1): a URI or a relative reference
export const isUriReference = (text: string): boolean => URI_REFERENCE.test(text)

interface Parts {
  scheme?: string
  authority?: string
  path: string
  query?: string
  fragment?: string
}

// Appendix B of RFC 3986
const SPLIT = /^(?:([^:/?#]+):)?(?:\/\/([^/?#]*))?([^?#]*)(?:\?([^#]*))?(?:#(.*))?$/

export function split(text: string): Parts {
  const m = SPLIT.exec(text) as RegExpExecArray
  return { scheme: m[1], authority: m[2], path: m[3], query: m[4], fragment: m[5] }
}

export function join(p: Parts): string {
  return (
    (p.scheme === undefined ? '' : `${p.scheme}:`) +
    (p.authority === undefined ? '' : `//${p.authority}`) +
    p.path +
    (p.query === undefined ? '' : `?${p.query}`) +
    (p.fragment === undefined ? '' : `#${p.fragment}`)
  )
}

// Section 5.2.4
function removeDotSegments(path: string): string {
  let input = path
  const out: string[] = []
  while (input.length > 0) {
    if (input.startsWith('../')) input = input.slice(3)
    else if (input.startsWith('./')) input = input.slice(2)
    else if (input.startsWith('/./')) input = input.slice(2)
    else if (input === '/.') input = '/'
    else if (input.startsWith('/../')) {
      input = input.slice(3)
      out.pop()
    } else if (input === '/..') {
      input = '/'
      out.pop()
    } else if (input === '.' || input === '..') input = ''
    else {
      const next = input.indexOf('/', input.startsWith('/') ? 1 : 0)
      const segment = next < 0 ? input : input.slice(0, next)
      out.push(segment)
      input = input.slice(segment.length)
    }
  }
  return out.join('')
}

// Section 5.2.2: the target of `reference` against `base`; an empty base has no component
export function resolveReference(base: string, reference: string): string {
  const r = split(reference)
  const b = split(base)
  const t: Parts = { path: '' }
  if (r.scheme !== undefined) {
    t.scheme = r.scheme
    t.authority = r.authority
    t.path = removeDotSegments(r.path)
    t.query = r.query
  } else {
    if (r.authority !== undefined) {
      t.authority = r.authority
      t.path = removeDotSegments(r.path)
      t.query = r.query
    } else {
      if (r.path === '') {
        t.path = b.path
        t.query = r.query ?? b.query
      } else {
        if (r.path.startsWith('/')) t.path = removeDotSegments(r.path)
        else {
          const merged =
            b.authority !== undefined && b.path === ''
              ? `/${r.path}`
              : b.path.slice(0, b.path.lastIndexOf('/') + 1) + r.path
          t.path = removeDotSegments(merged)
        }
        t.query = r.query
      }
      t.authority = b.authority
    }
    t.scheme = b.scheme
  }
  t.fragment = r.fragment
  return join(t)
}

// The resolver Ajv reads `$id` and `$ref` with, so that it resolves them as this file does and not as its default
// library does for a scheme such as `vpr:`
export const rfc3986Resolver = { parse: split, resolve: resolveReference, serialize: join }
