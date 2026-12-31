import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { type ChainEvent, readLines } from './recording'

// the m5a2 and m5b recordings hold no delegate authorization
const SETS = RECORDING_SETS.filter(([name]) => name !== 'm5a2' && name !== 'm5b')

interface Model {
  // `<corporation>/<delegate>` of the live entries with their accepted version
  live: Map<string, number>
  grants: number
  revokes: number
  accepts: number
  replaced: number
  removed: number
  genesis: number
  first: number
}

const attrs = (ev: ChainEvent): Record<string, string> => Object.fromEntries(ev.attributes.map((a) => [a.key, a.value]))
const lower = (s: string): string => s.toLowerCase()

// What the events of the recording say, read in order and nothing else
async function oracle(files: string[]): Promise<Model> {
  const m: Model = {
    live: new Map(),
    grants: 0,
    revokes: 0,
    accepts: 0,
    replaced: 0,
    removed: 0,
    genesis: 0,
    first: -1,
  }
  for (const file of files) {
    for await (const line of readLines(file)) {
      if (line.kind === 'header') {
        const state = line.genesis.app_state as { de?: { delegate_authorizations?: Record<string, unknown>[] } }
        const list = state.de?.delegate_authorizations ?? []
        const next = new Map<string, number>()
        for (const a of list)
          next.set(`${a.corporation_id}/${lower(String(a.delegate))}`, Number(a.accepted_cgf_version ?? 0))
        for (const key of m.live.keys()) if (!next.has(key)) m.removed++
        m.live = next
        m.genesis += list.length
        if (m.first < 0) m.first = list.length
        continue
      }
      const events: ChainEvent[] = [
        ...(line.block_results.txs_results ?? []).filter((r) => r.code === 0).flatMap((r) => r.events),
        ...(line.block_results.finalize_block_events ?? []),
      ]
      for (const ev of events) {
        const a = attrs(ev)
        if (ev.type === 'grant_delegate_authorization') {
          const key = `${a.corporation_id}/${lower(a.delegate)}`
          m.grants++
          if (m.live.has(key)) m.replaced++
          m.live.set(key, m.live.get(key) ?? 0)
        } else if (ev.type === 'revoke_delegate_authorization') {
          m.revokes++
          m.live.delete(`${a.corporation_id}/${lower(a.delegate)}`)
        } else if (ev.type === 'accept_corporation_governance_framework') {
          m.accepts++
          m.live.set(`${a.corporation_id}/${lower(a.signer)}`, Number(a.version))
        }
      }
    }
  }
  return m
}

describe.each(SETS)('delegate authorizations over the %s recording', (name, dir) => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  let t: TestDb
  let want: Model
  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
    want = await oracle(files)
  }, 300000)
  afterAll(async () => {
    await t?.close()
  })

  test('the recording holds grants and acceptances to check', () => {
    expect(want.grants).toBeGreaterThan(0)
    expect(want.accepts).toBeGreaterThan(0)
    expect(name.length).toBeGreaterThan(0)
  })

  test('D1 D4 D5 D7 the live rows are the keys the events leave, with the accepted version they leave', async () => {
    const rows = await t.db('delegate_authorization_v').whereNull('valid_to').where('deleted', false)
    const got = new Map(rows.map((r) => [`${r.corporation_id}/${r.delegate}`, Number(r.accepted_cgf_version)]))
    expect([...got].sort()).toEqual([...want.live].sort())
  })

  test('D2 D5 D7 every grant, revoke and acceptance of a successful transaction wrote one item', async () => {
    const count = async (type: string) =>
      Number(
        (
          await t
            .db('activity_items')
            .where({ entity_type: 'DELEGATE_AUTHORIZATION', event_type: type })
            .count('* as n')
            .first()
        )?.n
      )
    expect(await count('grant_delegate_authorization')).toBe(want.grants)
    expect(await count('revoke_delegate_authorization')).toBe(want.revokes)
    expect(await count('accept_corporation_governance_framework')).toBe(want.accepts)
  })

  test('D4 D5 D6 the rows closed by a regrant, a revoke and a restart carry the reason', async () => {
    const ended = async (reason: string) =>
      Number(
        (
          await t
            .db('delegate_authorization_v')
            .whereNull('valid_to')
            .where('end_reason', reason)
            .count('* as n')
            .first()
        )?.n
      )
    expect(await ended('REPLACED')).toBe(want.replaced)
    expect(await ended('REVOKED')).toBe(want.revokes)
    expect(await ended('GENESIS_REMOVED')).toBe(want.removed)
  })

  test('D6 every entry of the first genesis has a GENESIS item, a restart adds those that changed', async () => {
    const n = Number(
      (
        await t
          .db('activity_items')
          .where({ entity_type: 'DELEGATE_AUTHORIZATION', origin: 'GENESIS' })
          .count('* as n')
          .first()
      )?.n
    )
    expect(n).toBeGreaterThanOrEqual(want.first)
    expect(n).toBeLessThanOrEqual(want.genesis)
  })
})
