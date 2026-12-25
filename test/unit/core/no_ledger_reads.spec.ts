import { readdirSync, readFileSync, statSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'

// R3: the indexer never reads ledger state. A unit test rather than a kit gate, so that it runs with test:unit in CI.

const ROOT = process.cwd()

// RPC methods the block reader may call
const RPC_METHODS = new Set(['status', 'block', 'block_results', 'genesis', 'genesis_chunked'])

const stripComments = (text: string): string =>
  text.replace(/\/\*[\s\S]*?\*\//g, ' ').replace(/(^|[\s;{}),])\/\/.*$/gm, '$1')

const FORBIDDEN: [string, RegExp][] = [
  ['abci_query', /abci[_]?query/i],
  [
    'state client import',
    /from\s+['"](?:@cosmjs\/(?:stargate|tendermint-rpc|cosmwasm-stargate|launchpad)|@grpc\/|grpc|@improbable-eng\/|@connectrpc\/|@bufbuild\/connect|axios|ky|got|node-fetch|undici)(?:\/[^'"]*)?['"]/,
  ],
  ['query service import', /from\s+['"][^'"]*\/query(?:\.grpc-gateway|\.grpc|_grpc)?['"]/],
  ['query client', /\b(?:QueryClient|QueryClientImpl|createProtobufRpcClient|setup\w+Extension|ServiceClientImpl)\b/],
  ['LCD', /\blcd\b/i],
  ['REST state path', /(?<![\w-])\/(?:cosmos|verana|ibc)\/[a-z_]+\/v\d[a-z0-9]*\//],
  ['rest endpoint setting', /\b(?:rest|lcd|grpc)_?(?:url|endpoint|addr)\b/i],
]

const PROXY_IMPORT =
  /(?:from\s*|import\s*\(\s*|require\s*\(\s*)['"][^'"]*\/core\/proxy(?:\/[^'"]*)?['"]|(?:from\s*|import\s*\(\s*|require\s*\(\s*)['"](?:\.{1,2}\/)+proxy(?:\/[^'"]*)?['"]/

export interface Source {
  file: string
  text: string
}

export function scanLedgerReads(sources: Source[]): string[] {
  const hits: string[] = []
  for (const { file, text } of sources) {
    const code = stripComments(text)
    if (!file.startsWith('src/core/proxy/')) {
      for (const [name, re] of FORBIDDEN) if (re.test(code)) hits.push(`${file}: ${name}`)
    }
    const guarded =
      !file.startsWith('src/core/proxy/') && (file.startsWith('src/core/') || file.startsWith('src/modules/'))
    if (guarded && PROXY_IMPORT.test(code)) hits.push(`${file}: imports the chain proxy`)
    if (file.startsWith('src/core/fetch/')) {
      for (const m of code.matchAll(/(?:method\s*:|\.call\(\s*)\s*['"]([a-z_]+)['"]/g)) {
        if (!RPC_METHODS.has(m[1])) hits.push(`${file}: rpc method ${m[1]}`)
      }
    }
  }
  return hits
}

function walk(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    const full = path.join(dir, name)
    if (statSync(full).isDirectory()) walk(full, out)
    else if (/\.ts$/.test(name)) out.push(full)
  }
  return out
}

const load = (...dirs: string[]): Source[] =>
  dirs.flatMap((d) =>
    walk(path.join(ROOT, d)).map((f) => ({
      file: path.relative(ROOT, f).split(path.sep).join('/'),
      text: readFileSync(f, 'utf8'),
    }))
  )

describe('R3 the indexer never reads ledger state', () => {
  test('src/core and src/modules hold no ABCI, LCD or gRPC state client and call no ledger RPC method', () => {
    const sources = load('src/core', 'src/modules')
    expect(sources.length).toBeGreaterThan(50)
    expect(scanLedgerReads(sources)).toEqual([])
  })

  test('the chain proxy is not imported from core or modules, the proxy files excepted', () => {
    const sources = load('src/core', 'src/modules')
    expect(sources.some((s) => s.file.startsWith('src/core/proxy/'))).toBe(true)
    expect(
      sources.filter((s) => PROXY_IMPORT.test(stripComments(s.text)) && !s.file.startsWith('src/core/proxy/'))
    ).toEqual([])
  })

  test('the scanner does fail on each kind of hit', () => {
    const cases: [string, string, string][] = [
      ['src/core/apply/x.ts', "await client.abciQuery({ path: '/store/x' })", 'abci_query'],
      ['src/core/apply/x.ts', "const r = await rpc.call('abci_query', {})", 'abci_query'],
      ['src/modules/co/x.ts', "import { StargateClient } from '@cosmjs/stargate'", 'state client import'],
      [
        'src/modules/co/x.ts',
        "import { QueryClientImpl } from 'cosmjs-types/cosmos/bank/v1beta1/query'",
        'query service import',
      ],
      ['src/core/genesis/x.ts', "import { x } from '../../gen/verana/co/v1/query'", 'query service import'],
      ['src/core/genesis/x.ts', 'const c = new QueryClient(tm)', 'query client'],
      ['src/core/apply/x.ts', 'const lcd = process.env.LCD', 'LCD'],
      ['src/core/apply/x.ts', "fetch(base + '/cosmos/bank/v1beta1/balances/' + a)", 'REST state path'],
      ['src/modules/vs/x.ts', "fetch(base + '/verana/vs/v1/get/1')", 'REST state path'],
      ['src/core/apply/x.ts', "import { ChainProxy } from '../proxy/chain_proxy'", 'imports the chain proxy'],
      ['src/core/genesis/x.ts', "import { asChainProxy } from '../../core/proxy'", 'imports the chain proxy'],
      ['src/modules/ac/x.ts', "import { ChainProxy } from '../../core/proxy/chain_proxy'", 'imports the chain proxy'],
      ['src/core/fetch/x.ts', "this.call('abci_info')", 'rpc method abci_info'],
      ['src/core/fetch/x.ts', "{ method: 'tx_search', params: {} }", 'rpc method tx_search'],
    ]
    for (const [file, text, kind] of cases) {
      expect(scanLedgerReads([{ file, text }]).join('|')).toContain(kind)
    }
  })

  test('the scanner passes what the block reader and the proxy legitimately hold', () => {
    const ok: Source[] = [
      { file: 'src/core/fetch/x.ts', text: "this.call('block_results', { height }); { method: 'genesis_chunked' }" },
      { file: 'src/core/proxy/x.ts', text: "const NODE_INFO = '/cosmos/base/tendermint/v1beta1/node_info'" },
      { file: 'src/core/apply/x.ts', text: "// no abci_query here\nimport { x } from './event_key'" },
      { file: 'src/core/decode/x.ts', text: "import { TxRaw } from 'cosmjs-types/cosmos/tx/v1beta1/tx'" },
    ]
    expect(scanLedgerReads(ok)).toEqual([])
  })
})
