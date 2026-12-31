import { Buffer } from 'node:buffer'
import { randomBytes } from 'node:crypto'
import type { ServerResponse } from 'node:http'
import { type AddressInfo, createServer } from 'node:net'
import { brotliCompressSync, constants, deflateSync, gzipSync } from 'node:zlib'
import { afterAll, afterEach, describe, expect, test } from '@jest/globals'
import { FETCH_TIMEOUT_MS, MAX_BODY_BYTES, MAX_REDIRECTS } from '../../../../src/resolver/fetch/limits'
import { type FetchResult, fetchResource } from '../../../../src/resolver/fetch/transport'
import { closeServers, MIB, PUBLIC_ADDRESS, publicNames, selfSigned, startServer } from './helpers'

afterEach(closeServers)
afterAll(closeServers)

const body = (res: ServerResponse, data: Buffer | string, headers: Record<string, string> = {}) => {
  res.writeHead(200, { 'content-type': 'application/json', ...headers })
  res.end(data)
}
const code = (r: FetchResult) => (r.ok ? 'ok' : r.code)

describe('limits are constants', () => {
  test('spec values', () => {
    expect(MAX_BODY_BYTES).toBe(1_048_576)
    expect(MAX_REDIRECTS).toBe(3)
    expect(FETCH_TIMEOUT_MS).toBe(10_000)
  })
})

describe('success', () => {
  test('returns bytes, final url and content type', async () => {
    const s = await startServer((_, res) => body(res, '{"a":1}'))
    const r = await fetchResource(`https://a.example:${s.port}/doc?x=1#frag`, publicNames())
    expect(r.ok).toBe(true)
    if (r.ok) {
      expect(r.bytes.toString()).toBe('{"a":1}')
      expect(r.finalUrl).toBe(`https://a.example:${s.port}/doc?x=1#frag`)
      expect(r.contentType).toBe('application/json')
    }
  })

  test('local test network: private address allowed only with the switch', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const url = `https://127.0.0.1:${s.port}/`
    const testing = { ca: selfSigned().cert }
    expect(code(await fetchResource(url, { testing }))).toBe('ADDRESS_NOT_ALLOWED')
    expect(s.hits).toBe(0)
    expect(code(await fetchResource(url, { allowPrivate: true, testing }))).toBe('ok')
    expect(s.hits).toBe(1)
  })

  test('private name resolves and connects with the switch on', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const testing = { resolve: async () => [{ address: '127.0.0.1', family: 4 as const }], ca: selfSigned().cert }
    expect(code(await fetchResource(`https://localhost:${s.port}/`, { testing }))).toBe('ADDRESS_NOT_ALLOWED')
    expect(code(await fetchResource(`https://localhost:${s.port}/`, { allowPrivate: true, testing }))).toBe('ok')
  })

  test('listed host names may be private, nothing else', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const private4 = async () => [{ address: '127.0.0.1', family: 4 as const }]
    const testing = { resolve: private4, ca: selfSigned().cert }
    const exact = { allowPrivateHosts: ['a.example'], testing }
    expect(code(await fetchResource(`https://a.example:${s.port}/`, exact))).toBe('ok')
    expect(code(await fetchResource(`https://b.example:${s.port}/`, exact))).toBe('ADDRESS_NOT_ALLOWED')
    const suffix = { allowPrivateHosts: ['.example'], testing }
    expect(code(await fetchResource(`https://c.example:${s.port}/`, suffix))).toBe('ok')
    expect(code(await fetchResource(`https://localhost:${s.port}/`, suffix))).toBe('ADDRESS_NOT_ALLOWED')
    expect(code(await fetchResource(`https://127.0.0.1:${s.port}/`, suffix))).toBe('ADDRESS_NOT_ALLOWED')
  })

  test('a redirect from a listed host to an unlisted private name or address is refused', async () => {
    let to = ''
    const s = await startServer((_, res) => {
      res.writeHead(302, { location: to }).end()
    })
    const testing = { resolve: async () => [{ address: '127.0.0.1', family: 4 as const }], ca: selfSigned().cert }
    const allow = { allowPrivateHosts: ['.example'], testing }
    to = `https://localhost:${s.port}/x`
    expect(code(await fetchResource(`https://a.example:${s.port}/`, allow))).toBe('ADDRESS_NOT_ALLOWED')
    to = 'https://169.254.169.254/latest/meta-data/'
    expect(code(await fetchResource(`https://a.example:${s.port}/`, allow))).toBe('ADDRESS_NOT_ALLOWED')
  })

  test('empty 204 body is empty bytes', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(204)
      res.end()
    })
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(r.ok && r.bytes.length).toBe(0)
  })
})

describe('FETCH-2 scheme', () => {
  test.each([
    'http://a.example/',
    'ftp://a.example/',
    'file:///etc/passwd',
    'ws://a.example/',
    'data:text/plain,hi',
  ])('%s', async (url) => {
    expect(code(await fetchResource(url, publicNames()))).toBe('SCHEME_NOT_ALLOWED')
  })

  test('https redirecting to http', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(302, { location: 'http://a.example/x' })
      res.end()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('SCHEME_NOT_ALLOWED')
  })

  test('https redirecting to another scheme', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(302, { location: 'ftp://a.example/x' })
      res.end()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('SCHEME_NOT_ALLOWED')
  })

  test('unparseable url', async () => {
    expect(code(await fetchResource('not a url', publicNames()))).toBe('UNREACHABLE')
  })
})

describe('FETCH-3 address', () => {
  test.each([
    ['loopback', ['127.0.0.1']],
    ['private', ['10.1.2.3']],
    ['link-local', ['169.254.169.254']],
    ['shared', ['100.64.0.1']],
    ['unspecified', ['0.0.0.0']],
    ['multicast', ['224.0.0.1']],
    ['v6 loopback', ['::1']],
    ['v6 unique-local', ['fd00::1']],
    ['v6 link-local', ['fe80::1']],
    ['v6 multicast', ['ff02::1']],
    ['v4-mapped v6', ['::ffff:127.0.0.1']],
    ['v4-compatible v6', ['::127.0.0.1']],
    ['nat64 over loopback', ['64:ff9b::7f00:1']],
    ['6to4 over private', ['2002:a00:1::1']],
    ['teredo over loopback', ['2001:0:4136:e378:8000:63bf:80ff:fffe']],
    ['one bad address among good ones', [PUBLIC_ADDRESS, '10.0.0.1']],
  ])('name resolving to %s', async (_n, addrs) => {
    const s = await startServer((_, res) => body(res, 'x'))
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames({ 'a.example': addrs }))
    expect(code(r)).toBe('ADDRESS_NOT_ALLOWED')
    expect(s.hits).toBe(0)
  })

  test.each([
    'https://127.0.0.1/',
    'https://[::1]/',
    'https://10.0.0.5/',
    'https://[::ffff:7f00:1]/',
    'https://2130706433/',
    'https://0x7f.1/',
  ])('literal host %s', async (url) => {
    expect(code(await fetchResource(url, publicNames()))).toBe('ADDRESS_NOT_ALLOWED')
  })

  test('NAT64 of a public IPv4 is refused', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames({ 'a.example': ['64:ff9b::808:808'] }))
    expect(code(r)).toBe('ADDRESS_NOT_ALLOWED')
    expect(s.hits).toBe(0)
  })

  test('the connected address is the checked one (single resolution per connect)', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    let calls = 0
    const names = publicNames()
    const resolve = async () => {
      calls++
      return [{ address: calls === 1 ? PUBLIC_ADDRESS : '127.0.0.1', family: 4 as const }]
    }
    const r = await fetchResource(`https://a.example:${s.port}/`, { testing: { ...names.testing, resolve } })
    expect(code(r)).toBe('ok')
    expect(calls).toBe(1)
  })

  test('resolution failure', async () => {
    const resolve = async () => {
      throw Object.assign(new Error('nx'), { code: 'ENOTFOUND' })
    }
    expect(code(await fetchResource('https://a.example/', { testing: { resolve } }))).toBe('UNREACHABLE')
    expect(code(await fetchResource('https://a.example/', { testing: { resolve: async () => [] } }))).toBe(
      'UNREACHABLE'
    )
  })
})

describe('FETCH-4 redirects', () => {
  const chain = async (n: number, extra?: (path: string) => void) =>
    startServer((req, res) => {
      const m = /^\/r\/(\d+)$/.exec(req.url ?? '')
      extra?.(req.url ?? '')
      if (m && Number(m[1]) > 0) {
        res.writeHead(302, { location: `/r/${Number(m[1]) - 1}` })
        res.end()
      } else body(res, `end after ${n}`)
    })

  test('3 redirects are followed', async () => {
    const s = await chain(3)
    const r = await fetchResource(`https://a.example:${s.port}/r/3`, publicNames())
    expect(r.ok && r.finalUrl).toBe(`https://a.example:${s.port}/r/0`)
    expect(s.hits).toBe(4)
  })

  test('the 4th redirect fails', async () => {
    const s = await chain(4)
    const r = await fetchResource(`https://a.example:${s.port}/r/4`, publicNames())
    expect(code(r)).toBe('TOO_MANY_REDIRECTS')
    expect(s.hits).toBe(4)
  })

  test('a loop fails', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(307, { location: '/' })
      res.end()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('TOO_MANY_REDIRECTS')
  })

  test.each([301, 302, 303, 307, 308])('status %i is followed', async (status) => {
    const s = await startServer((req, res) => {
      if (req.url === '/') {
        res.writeHead(status, { location: '/done' })
        res.end()
      } else body(res, 'ok')
    })
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(r.ok && r.finalUrl).toBe(`https://a.example:${s.port}/done`)
  })

  test('absolute redirect to another name', async () => {
    const s = await startServer((req, res) => {
      if (req.headers.host?.startsWith('a.example')) {
        res.writeHead(302, { location: `https://b.example:${s.port}/` })
        res.end()
      } else body(res, 'b')
    })
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(r.ok && r.bytes.toString()).toBe('b')
  })

  test('redirect to a refused address is not connected', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(302, { location: `https://b.example:${s.port}/` })
      res.end()
    })
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames({ 'b.example': ['10.0.0.9'] }))
    expect(code(r)).toBe('ADDRESS_NOT_ALLOWED')
    expect(s.hits).toBe(1)
  })

  test('redirect to a literal private address', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(302, { location: 'https://127.0.0.1:9/' })
      res.end()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('ADDRESS_NOT_ALLOWED')
  })

  test('redirect without Location is unreachable', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(302)
      res.end()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })
})

describe('FETCH-5 size', () => {
  const encoders: Record<string, (b: Buffer) => Buffer> = {
    identity: (b) => b,
    gzip: gzipSync,
    deflate: deflateSync,
    br: brotliCompressSync,
  }

  test.each(Object.keys(encoders))('%s: exactly 1 MiB passes, 1 MiB + 1 fails', async (enc) => {
    for (const [size, expected] of [
      [MIB, 'ok'],
      [MIB + 1, 'TOO_LARGE'],
    ] as const) {
      const plain = randomBytes(size)
      const wire = encoders[enc](plain)
      const s = await startServer((_, res) => body(res, wire, enc === 'identity' ? {} : { 'content-encoding': enc }))
      const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
      expect([enc, size, code(r)]).toEqual([enc, size, expected])
      if (r.ok) expect(r.bytes.equals(plain)).toBe(true)
      await s.close()
    }
  })

  test.each(['gzip', 'deflate', 'br'])('%s: compressible 1 MiB passes, 1 MiB + 1 fails', async (enc) => {
    for (const [size, expected] of [
      [MIB, 'ok'],
      [MIB + 1, 'TOO_LARGE'],
    ] as const) {
      const wire = encoders[enc](Buffer.alloc(size, 0x61))
      expect(wire.length).toBeLessThan(MIB)
      const s = await startServer((_, res) => body(res, wire, { 'content-encoding': enc }))
      expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe(expected)
      await s.close()
    }
  })

  test('stacked encodings are decoded in order', async () => {
    const plain = Buffer.alloc(1000, 0x62)
    const s = await startServer((_, res) =>
      body(res, gzipSync(brotliCompressSync(plain)), { 'content-encoding': 'br, gzip' })
    )
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(r.ok && r.bytes.equals(plain)).toBe(true)
  })

  test.each(['gzip', 'br'])('%s bomb stops early', async (enc) => {
    const wire =
      enc === 'br'
        ? brotliCompressSync(Buffer.alloc(64 * MIB, 0), { params: { [constants.BROTLI_PARAM_QUALITY]: 5 } })
        : gzipSync(Buffer.alloc(256 * MIB, 0))
    expect(wire.length).toBeLessThan(2 * MIB)
    const s = await startServer((_, res) => body(res, wire, { 'content-encoding': enc }))
    const t = Date.now()
    const r = await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(code(r)).toBe('TOO_LARGE')
    expect(Date.now() - t).toBeLessThan(2000)
  }, 20000)

  test('endless identity body stops at the limit', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(200)
      const block = Buffer.alloc(65536, 1)
      const pump = () => {
        while (res.write(block)) if (res.destroyed) return
        res.once('drain', pump)
      }
      res.on('close', () => res.destroy())
      pump()
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('TOO_LARGE')
  })
})

describe('FETCH-5 time', () => {
  const testing = (timeoutMs: number) => publicNames({}, { timeoutMs })

  test('no response', async () => {
    const s = await startServer(() => undefined)
    const t = Date.now()
    expect(code(await fetchResource(`https://a.example:${s.port}/`, testing(300)))).toBe('TIMEOUT')
    expect(Date.now() - t).toBeLessThan(1500)
  })

  test('slow bytes past the budget', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(200)
      const iv = setInterval(() => res.write('x'), 50)
      res.on('close', () => clearInterval(iv))
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, testing(400)))).toBe('TIMEOUT')
  })

  test('a fast body inside the budget completes', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(200)
      res.write('a')
      setTimeout(() => res.end('b'), 100)
    })
    const r = await fetchResource(`https://a.example:${s.port}/`, testing(2000))
    expect(r.ok && r.bytes.toString()).toBe('ab')
  })

  test('one budget covers the redirects', async () => {
    const s = await startServer((req, res) => {
      const n = Number(/\d+$/.exec(req.url ?? '')?.[0] ?? 0)
      setTimeout(() => {
        if (n > 0) {
          res.writeHead(302, { location: `/r/${n - 1}` })
          res.end()
        } else body(res, 'x')
      }, 200)
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/r/3`, testing(500)))).toBe('TIMEOUT')
    expect(code(await fetchResource(`https://a.example:${s.port}/r/3`, testing(3000)))).toBe('ok')
  })

  test('the budget ends a connection that a redirect opened late', async () => {
    const silent = createServer((socket) => socket.on('error', () => undefined))
    await new Promise<void>((done) => silent.listen(0, '127.0.0.1', done))
    const { port } = silent.address() as AddressInfo
    const s = await startServer((_, res) => {
      setTimeout(() => {
        res.writeHead(302, { location: `https://b.example:${port}/` })
        res.end()
      }, 250)
    })
    const t = Date.now()
    expect(code(await fetchResource(`https://a.example:${s.port}/`, testing(400)))).toBe('TIMEOUT')
    expect(Date.now() - t).toBeLessThan(1500)
    silent.close()
  })

  test('the shipped budget is 10 seconds', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('ok')
    expect(FETCH_TIMEOUT_MS).toBe(10_000)
  })
})

describe('UNREACHABLE', () => {
  test.each([404, 500, 503, 304, 401])('status %i', async (status) => {
    const s = await startServer((_, res) => {
      res.writeHead(status)
      res.end('no')
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('connection reset', async () => {
    const s = await startServer((req) => req.socket.destroy())
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('connection refused', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const port = s.port
    await s.close()
    expect(code(await fetchResource(`https://a.example:${port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('untrusted certificate', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const names = publicNames({}, { ca: undefined })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, names))).toBe('UNREACHABLE')
  })

  test('certificate for another name', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    expect(code(await fetchResource(`https://other.test:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('unknown content encoding', async () => {
    const s = await startServer((_, res) => body(res, 'x', { 'content-encoding': 'zstd' }))
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('corrupt gzip', async () => {
    const s = await startServer((_, res) => body(res, Buffer.from('not gzip at all'), { 'content-encoding': 'gzip' }))
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })

  test('truncated body', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(200, { 'content-length': '100' })
      res.write('short')
      setTimeout(() => res.destroy(), 20)
    })
    expect(code(await fetchResource(`https://a.example:${s.port}/`, publicNames()))).toBe('UNREACHABLE')
  })
})

describe('no ambient state', () => {
  test('no cookies, credentials or proxy', async () => {
    const seen: Record<string, unknown>[] = []
    const s = await startServer((req, res) => {
      seen.push({ cookie: req.headers.cookie, auth: req.headers.authorization })
      if (req.url === '/') {
        res.writeHead(302, { location: '/two', 'set-cookie': 'sid=1' })
        res.end()
      } else body(res, 'x')
    })
    const saved = { p: process.env.HTTPS_PROXY, q: process.env.https_proxy }
    process.env.HTTPS_PROXY = 'http://127.0.0.1:9'
    process.env.https_proxy = 'http://127.0.0.1:9'
    try {
      const r = await fetchResource(`https://user:pass@a.example:${s.port}/`, publicNames())
      expect(code(r)).toBe('ok')
    } finally {
      process.env.HTTPS_PROXY = saved.p
      process.env.https_proxy = saved.q
      if (saved.p === undefined) delete process.env.HTTPS_PROXY
      if (saved.q === undefined) delete process.env.https_proxy
    }
    expect(seen).toEqual([
      { cookie: undefined, auth: undefined },
      { cookie: undefined, auth: undefined },
    ])
  })

  test('no retry after a failure', async () => {
    const s = await startServer((_, res) => {
      res.writeHead(500)
      res.end()
    })
    await fetchResource(`https://a.example:${s.port}/`, publicNames())
    expect(s.hits).toBe(1)
  })
})

describe('the body limit of one fetch (IDX-VT-FETCH-5)', () => {
  test('smaller and larger than the default, after content decoding', async () => {
    const s = await startServer((req, res) =>
      req.url === '/zip'
        ? body(res, gzipSync(Buffer.alloc(101)), { 'content-encoding': 'gzip' })
        : body(res, Buffer.alloc(Number(req.url?.slice(1))))
    )
    const get = async (path: string, maxBytes?: number) =>
      code(await fetchResource(`https://a.example:${s.port}${path}`, { ...publicNames(), maxBytes }))
    expect(await get('/100', 100)).toBe('ok')
    expect(await get('/101', 100)).toBe('TOO_LARGE')
    expect(await get('/zip', 100)).toBe('TOO_LARGE')
    expect(await get(`/${MIB + 1}`)).toBe('TOO_LARGE')
    expect(await get(`/${MIB + 1}`, 2 * MIB)).toBe('ok')
  })

  test('the time already spent counts against the 10 seconds', async () => {
    const s = await startServer((_, res) => body(res, 'x'))
    const since = performance.now() - FETCH_TIMEOUT_MS
    const r = await fetchResource(`https://a.example:${s.port}/`, { ...publicNames(), since })
    expect(code(r)).toBe('TIMEOUT')
    expect(s.hits).toBe(0)
  })
})
