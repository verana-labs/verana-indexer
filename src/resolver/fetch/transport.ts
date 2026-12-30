import { Buffer } from 'node:buffer'
import { isIP, type LookupFunction } from 'node:net'
import { type Readable, Writable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import { createBrotliDecompress, createGunzip, createInflate } from 'node:zlib'
import { Agent } from 'undici'
import { isRefusedAddress } from './address'
import { FETCH_TIMEOUT_MS, MAX_BODY_BYTES, MAX_REDIRECTS } from './limits'
import { type NameResolver, publicNames, systemNames } from './names'

export type FetchErrorCode =
  | 'SCHEME_NOT_ALLOWED'
  | 'ADDRESS_NOT_ALLOWED'
  | 'TOO_MANY_REDIRECTS'
  | 'TOO_LARGE'
  | 'TIMEOUT'
  | 'UNREACHABLE'

export type FetchResult =
  | { ok: true; bytes: Buffer; finalUrl: string; contentType: string | null }
  | { ok: false; code: FetchErrorCode }

export interface FetchLimits {
  // the body limit after content decoding
  maxBytes?: number
  // when the 10 seconds started, on the `performance.now` clock, for a fetch that shares them with an earlier one
  since?: number
}

export interface FetchOptions extends FetchLimits {
  // Local test network only.
  allowPrivate?: boolean
  // Local test network only: names (or suffixes with a leading dot) that may resolve to private addresses.
  allowPrivateHosts?: string[]
  // Unit tests only.
  testing?: { resolve?: NameResolver; timeoutMs?: number; ca?: string | Buffer; connectTo?: string }
}

function discard(body: Readable) {
  body.on('error', () => undefined)
  body.destroy()
}

const REDIRECT_STATUS = new Set([301, 302, 303, 307, 308])
const MAX_ENCODING_LAYERS = 4

const askNameServers = publicNames()

function decoders(header: string | string[] | undefined) {
  const raw = Array.isArray(header) ? header.join(',') : (header ?? '')
  const tokens = raw
    .toLowerCase()
    .split(',')
    .map((t) => t.trim())
    .filter((t) => t && t !== 'identity')
  if (tokens.length > MAX_ENCODING_LAYERS) return null
  const layers = []
  for (const token of tokens.reverse()) {
    if (token === 'gzip' || token === 'x-gzip') layers.push(createGunzip())
    else if (token === 'deflate') layers.push(createInflate())
    else if (token === 'br') layers.push(createBrotliDecompress())
    else {
      for (const l of layers) l.destroy()
      return null
    }
  }
  return layers
}

export async function fetchResource(url: string, opts: FetchOptions = {}): Promise<FetchResult> {
  const allowPrivate = opts.allowPrivate === true
  const privateHosts = (opts.allowPrivateHosts ?? []).map((h) => h.toLowerCase())
  const privateName = (name: string) =>
    privateHosts.some((h) => (h.startsWith('.') ? name.toLowerCase().endsWith(h) : name.toLowerCase() === h))
  const timeoutMs = opts.testing?.timeoutMs ?? FETCH_TIMEOUT_MS
  const elapsed = opts.since === undefined ? 0 : performance.now() - opts.since
  const maxBytes = opts.maxBytes ?? MAX_BODY_BYTES
  if (elapsed >= timeoutMs) return { ok: false, code: 'TIMEOUT' }
  const abort = new AbortController()
  let failure: FetchErrorCode | null = null
  const fail = (code: FetchErrorCode) => {
    failure ??= code
    return code
  }

  const timer = setTimeout(() => {
    fail('TIMEOUT')
    abort.abort()
  }, timeoutMs - elapsed)
  // undici looks at the signal only once a connection is open
  const stopped = new Promise<never>((_, reject) => {
    abort.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true })
  })
  stopped.catch(() => undefined)

  const agent = new Agent({
    connect: {
      ca: opts.testing?.ca,
      lookup: ((hostname, options, cb) => {
        const local = allowPrivate || privateName(hostname)
        const names = opts.testing?.resolve ?? (local ? systemNames : askNameServers)
        names(hostname, abort.signal).then(
          (found) => {
            const family = Number(options.family) || 0
            const list = family ? found.filter((f) => f.family === family) : found
            if (list.length === 0)
              return cb(Object.assign(new Error(`no address for ${hostname}`), { code: 'ENOTFOUND' }), '', 4)
            if (!local && list.some((f) => isRefusedAddress(f.address))) {
              fail('ADDRESS_NOT_ALLOWED')
              return cb(Object.assign(new Error('address not allowed'), { code: 'ADDRESS_NOT_ALLOWED' }), '', 4)
            }
            const to = opts.testing?.connectTo
            const out = to ? list.map(() => ({ address: to, family: 4 })) : list
            if (options.all) cb(null, out)
            else cb(null, out[0].address, out[0].family)
          },
          (err) => cb(err, '', 4)
        )
      }) as LookupFunction,
    },
  })

  try {
    let current: URL
    try {
      current = new URL(url)
    } catch {
      return { ok: false, code: 'UNREACHABLE' }
    }
    for (let hop = 0; ; hop++) {
      if (current.protocol !== 'https:') return { ok: false, code: fail('SCHEME_NOT_ALLOWED') }
      const host = current.hostname.replace(/^\[|\]$/g, '')
      if (isIP(host) && !allowPrivate && isRefusedAddress(host)) return { ok: false, code: fail('ADDRESS_NOT_ALLOWED') }

      const answer = agent.request({
        origin: current.origin,
        path: current.pathname + current.search,
        method: 'GET',
        headers: { 'accept-encoding': 'gzip, deflate, br', 'user-agent': 'verana-indexer' },
        signal: abort.signal,
      })
      answer.catch(() => undefined)
      const res = await Promise.race([answer, stopped])

      if (REDIRECT_STATUS.has(res.statusCode)) {
        discard(res.body)
        const location = res.headers.location
        if (hop >= MAX_REDIRECTS) return { ok: false, code: fail('TOO_MANY_REDIRECTS') }
        if (typeof location !== 'string') return { ok: false, code: 'UNREACHABLE' }
        try {
          current = new URL(location, current)
        } catch {
          return { ok: false, code: 'UNREACHABLE' }
        }
        continue
      }
      if (res.statusCode < 200 || res.statusCode > 299) {
        discard(res.body)
        return { ok: false, code: 'UNREACHABLE' }
      }

      const layers = decoders(res.headers['content-encoding'])
      if (!layers) {
        discard(res.body)
        return { ok: false, code: 'UNREACHABLE' }
      }
      const chunks: Buffer[] = []
      let total = 0
      const sink = new Writable({
        write(chunk: Buffer, _enc, done) {
          total += chunk.length
          if (total > maxBytes) {
            fail('TOO_LARGE')
            return done(new Error('too large'))
          }
          chunks.push(chunk)
          done()
        },
      })
      await pipeline([res.body, ...layers, sink], { signal: abort.signal })
      const type = res.headers['content-type']
      return {
        ok: true,
        bytes: Buffer.concat(chunks),
        finalUrl: current.href,
        contentType: typeof type === 'string' ? type : null,
      }
    }
  } catch {
    return { ok: false, code: failure ?? 'UNREACHABLE' }
  } finally {
    clearTimeout(timer)
    // it ends only with the connection attempt, which can outlast the time of the fetch
    void agent.destroy().catch(() => undefined)
  }
}
