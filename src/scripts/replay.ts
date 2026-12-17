import type { Knex } from 'knex'
import { Applier, type RunResult } from '../core/apply/applier'
import { RecordingSource } from '../core/fetch/recording_source'
import type { Registry } from '../core/registry'
import type { Logger } from '../core/types'

export interface ReplayOptions {
  db: Knex
  registry: Registry
  // gzip JSONL recordings, one segment each, in chain order
  files: string[]
  vprId?: string
  commitBlocks?: number
  commitMs?: number
  log?: Logger
}

// Runs the applier over recordings one after the other, as the segments of one index; stops at the first failure
export async function replayRecordings(opts: ReplayOptions): Promise<RunResult[]> {
  const results: RunResult[] = []
  for (const file of opts.files) {
    const applier = new Applier({
      db: opts.db,
      registry: opts.registry,
      source: new RecordingSource(file),
      vprId: opts.vprId,
      commitBlocks: opts.commitBlocks,
      commitMs: opts.commitMs,
      follow: false,
      log: opts.log,
    })
    const result = await applier.run()
    results.push(result)
    if (result.status !== 'done') break
  }
  return results
}
