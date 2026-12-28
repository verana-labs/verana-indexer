import { readFileSync } from 'node:fs'
import path from 'node:path'
import { asChainProxy } from '../../core/proxy'
import { defineRoute } from '../framework'

// The draft marked `spec v5-draft1` in the specification's front matter
export const SPEC_VERSION = '5.0.0-draft.1'

let appVersion: string | null = null

export function asAppVersion(version: unknown): string {
  if (typeof version !== 'string' || !/^5\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(version)) {
    throw new Error(`version "${String(version)}" is not a 5.y.z SemVer`)
  }
  return version
}

export function readAppVersion(cwd: string = process.cwd()): string {
  return asAppVersion(
    (JSON.parse(readFileSync(path.join(cwd, 'package.json'), 'utf8')) as { version?: unknown }).version
  )
}

function packageVersion(): string {
  appVersion ??= readAppVersion()
  return appVersion
}

export default defineRoute({
  path: '/v5/indexer/version',
  response: 'IndexerVersion',
  atBlockHeight: false,
  echoBlockHeight: false,
  handler: async (ctx) => {
    const version = ctx.config.appVersion === undefined ? packageVersion() : asAppVersion(ctx.config.appVersion)
    const info = (await asChainProxy(ctx.proxy)?.node.nodeInfo()) ?? null
    return {
      app_version: version,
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
