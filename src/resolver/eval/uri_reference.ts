// RFC 3986 reference resolution (section 5.2), as the resolver Ajv reads `$id` and `$ref` with. Pure, no library.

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
