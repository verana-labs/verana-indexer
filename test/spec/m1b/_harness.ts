// Seam between the spec-first M1b tests and the system. Modules load lazily; the real helpers live in
// test/helper/api_harness.ts, outside the production build.
import type { FakeNode } from './_fake_node'

export interface Api {
  // http://127.0.0.1:<port>, no trailing slash
  url: string
  // ws://127.0.0.1:<port>, the subscribe endpoint is `${wsUrl}/v5/indexer/subscribe`
  wsUrl: string
  close(): Promise<void>
}

export interface StatePatch {
  is_running?: boolean
  is_crawling?: boolean
  // sign of life now: a crawling state older than the heartbeat window reads as not crawling
  heartbeat_now?: boolean
  // the node height of the applier's last read, null when that read failed
  node_latest_height?: string | null
  stopped_reason?: string | null
  last_error?: { message: string; service: string } | null
}

export interface Harness {
  // Sync a gzip JSONL recording into database `dbName` (created fresh on the first call for that name in this
  // process), up to height `to` (default: all). `to: 0` migrates and seeds nothing: no block is processed.
  // A call with the same recording and a higher `to` continues; a call with another recording whose
  // initial_height is above the last processed height opens the next segment (the restart recording).
  syncRecording(dbName: string, recording: string, opts?: { to?: number }): Promise<void>
  // HTTP and WebSocket API over that database on a free port. `proxy` is the fake node every node call goes to
  // (node_info, latest block, the earliest_proxy_height probe); without it the node is unreachable. With
  // `allChains` it also answers for the earlier chains of the recording, else their blocks have no node (L5491).
  startApi(dbName: string, opts?: { proxy?: FakeNode; allChains?: boolean }): Promise<Api>
  setIndexerState(dbName: string, patch: StatePatch): Promise<void>
  // Tells a running API that blocks were committed (the applier does it in the real system)
  notifyProcessed(dbName: string): Promise<void>
}

interface Where {
  files: string[]
  name: string
}

const WHERE: { [K in keyof Harness]: Where } = {
  syncRecording: { files: ['helper/api_harness'], name: 'syncRecording' },
  startApi: { files: ['helper/api_harness'], name: 'startApi' },
  setIndexerState: { files: ['helper/api_harness'], name: 'setIndexerState' },
  notifyProcessed: { files: ['helper/api_harness'], name: 'notifyProcessed' },
}

function load(where: Where): unknown {
  const tried: string[] = []
  for (const file of where.files) {
    let mod: Record<string, unknown> | undefined
    try {
      mod = require(`../../${file}`)
    } catch (error) {
      tried.push(`${file}: ${(error as Error).message.split('\n')[0]}`)
      continue
    }
    if (mod && typeof mod[where.name] !== 'undefined') return mod[where.name]
    tried.push(`${file}: no export ${where.name}`)
  }
  throw new Error(`not implemented yet: ${where.name} (${tried.join('; ')})`)
}

const cache = new Map<string, unknown>()

const harness = new Proxy({} as Harness, {
  get(_target, prop: string) {
    const where = WHERE[prop as keyof Harness]
    if (!where) throw new Error(`unknown seam entry ${prop}`)
    return async (...args: unknown[]) => {
      let fn = cache.get(prop)
      if (!fn) {
        fn = load(where)
        cache.set(prop, fn)
      }
      return (fn as (...a: unknown[]) => unknown)(...args)
    }
  },
})

export const syncRecording: Harness['syncRecording'] = (...a) => harness.syncRecording(...a)
export const startApi: Harness['startApi'] = (...a) => harness.startApi(...a)
export const setIndexerState: Harness['setIndexerState'] = (...a) => harness.setIndexerState(...a)
export const notifyProcessed: Harness['notifyProcessed'] = (...a) => harness.notifyProcessed(...a)

// One database name per scenario, derived from the worktree database
export const dbName = (tag: string): string => `${process.env.TEST_DB_NAME ?? 'idx5_w3'}_m1b_${tag}`
