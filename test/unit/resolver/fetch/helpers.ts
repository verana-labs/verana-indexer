import { execFileSync } from 'node:child_process'
import fs from 'node:fs'
import type { IncomingMessage, ServerResponse } from 'node:http'
import https from 'node:https'
import type { AddressInfo } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import type { NameResolver } from '../../../../src/resolver/fetch/names'
import type { FetchOptions } from '../../../../src/resolver/fetch/transport'

export const PUBLIC_ADDRESS = '93.184.216.34'
const NAMES = ['a.example', 'b.example', 'c.example', 'd.example', 'e.example', 'localhost']

let material: { key: string; cert: string } | null = null

export function selfSigned() {
  if (material) return material
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fetch-cert-'))
  const keyFile = path.join(dir, 'key.pem')
  const certFile = path.join(dir, 'cert.pem')
  const san = ['IP:127.0.0.1', ...NAMES.map((n) => `DNS:${n}`)].join(',')
  execFileSync(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'ec',
      '-pkeyopt',
      'ec_paramgen_curve:prime256v1',
      '-nodes',
      '-days',
      '2',
      '-subj',
      '/CN=fetch-test',
      '-addext',
      `subjectAltName=${san}`,
      '-keyout',
      keyFile,
      '-out',
      certFile,
    ],
    { stdio: 'ignore' }
  )
  material = { key: fs.readFileSync(keyFile, 'utf8'), cert: fs.readFileSync(certFile, 'utf8') }
  fs.rmSync(dir, { recursive: true, force: true })
  return material
}

export type Handler = (req: IncomingMessage, res: ServerResponse) => void

export interface TestServer {
  port: number
  hits: number
  close: () => Promise<void>
}

const open: TestServer[] = []

export async function startServer(handler: Handler): Promise<TestServer> {
  const { key, cert } = selfSigned()
  const server = https.createServer({ key, cert }, (req, res) => {
    srv.hits++
    handler(req, res)
  })
  const srv: TestServer = {
    port: 0,
    hits: 0,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections()
        server.close(() => resolve())
      }),
  }
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  srv.port = (server.address() as AddressInfo).port
  open.push(srv)
  return srv
}

export async function closeServers() {
  await Promise.all(open.splice(0).map((s) => s.close()))
}

// Every name resolves to a public address (so the check passes), the socket goes to the local server.
export function publicNames(extra: Record<string, string[]> = {}, overrides: FetchOptions['testing'] = {}) {
  const resolve: NameResolver = async (host) => {
    const list = extra[host] ?? [PUBLIC_ADDRESS]
    return list.map((address) => ({ address, family: address.includes(':') ? 6 : 4 }))
  }
  return { testing: { resolve, connectTo: '127.0.0.1', ca: selfSigned().cert, ...overrides } } satisfies FetchOptions
}

export const MIB = 1_048_576
