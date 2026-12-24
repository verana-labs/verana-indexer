import { readFileSync } from 'node:fs'
import path from 'node:path'
import { asChainProxy } from '../../core/proxy'
import { defineRoute } from '../framework'

// The draft marked `spec v5-draft1` in the specification's front matter
export const SPEC_VERSION = '5.0.0-draft.1'

let appVersion: string | null = null

export function readAppVersion(cwd: string = process.cwd()): string {
  const version = (JSON.parse(readFileSync(path.join(cwd, 'package.json'), 'utf8')) as { version?: unknown }).version
  if (typeof version !== 'string' || !/^5\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(version)) {
    throw new Error(`package.json version "${String(version)}" is not a 5.y.z SemVer`)
  }
  return version
}

export default defineRoute({
  path: '/v5/indexer/version',
  response: 'IndexerVersion',
  atBlockHeight: false,
  echoBlockHeight: false,
  handler: async (ctx) => {
    appVersion ??= readAppVersion()
    const info = (await asChainProxy(ctx.proxy)?.node.nodeInfo()) ?? null
    return {
      app_version: appVersion,
      spec_version: SPEC_VERSION,
      environment: {
        network: {
          chain_id: info?.chain_id ?? ctx.state.segments[ctx.state.segments.length - 1].chainId,
          app_name: info?.app_name ?? null,
          node_version: info?.node_version ?? null,
          cosmos_sdk_version: info?.cosmos_sdk_version ?? null,
        },
      },
    }
  },
})
