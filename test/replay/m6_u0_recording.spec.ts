import { existsSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { moduleOfEvent, VPR_MODULES } from '../../src/core/apply/event_key'
import { splitBlockWithProposals } from '../../src/core/batch/split'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import type { Batch, ChainEvent, DecodedBlock } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import { dsBeforeTd, isDsClose, isDsPay, isTdClose, pairEpochCloses, payoutStatus } from '../../src/modules/ds/pairing'
import { dsPoolAccount } from '../../src/modules/ds/pool'
import { readSettlement, storedSettlement } from '../../src/modules/ex/settlement'
import { syncRecording } from '../helper/api_harness'
import { M6_DIR, M6_SYNTHETIC_DIR } from '../helper/recordings'

const seg = (name: string): string => path.join(M6_DIR, name)
const synthetic = (name: string): string => path.join(M6_SYNTHETIC_DIR, name)
const have = (...files: string[]): boolean => files.every((f) => existsSync(f))
const run = (ok: boolean) => (ok ? test : test.skip)
const RECORDED = have(seg('seg1.jsonl.gz'), seg('seg2.jsonl.gz'))

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

interface Decoded {
  block: DecodedBlock
  batches: Batch[]
}

// Every block of the recordings with its batches, proposals carried across blocks as the applier does
async function decodeAll(files: string[]): Promise<Decoded[]> {
  const known = new Map<string, never>()
  const out: Decoded[] = []
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    const codecs = createCodecs()
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      const split = splitBlockWithProposals(block, { proposal: (id: string) => (known.get(id) as never) ?? null })
      for (const [id, record] of split.proposals) known.set(id, record as never)
      out.push({ block, batches: split.batches })
    }
  }
  return out
}

let cache: Promise<Decoded[]> | undefined
const blocks = (): Promise<Decoded[]> => {
  cache ??= decodeAll([seg('seg1.jsonl.gz'), seg('seg2.jsonl.gz')])
  return cache
}

const CLOSING = new Set(['credential_issuance', 'credential_presentation'])
const closingOf = (batch: Batch): ChainEvent | undefined => batch.events.find((e) => CLOSING.has(e.type))

describe('the settlement reader over the m6 recording', () => {
  run(RECORDED)(
    'every exchange batch reads: the exchange id of the message, the first transfer as funder, the pool as module',
    async () => {
      const deps = { corporationOf: async () => null, pool: dsPoolAccount() }
      let seen = 0
      for (const { block, batches } of await blocks()) {
        for (const batch of batches) {
          const closing = closingOf(batch)
          if (!closing) continue
          seen++
          const parts = await readSettlement(batch.events, closing, deps)
          const where = `block ${block.height}`
          const value = batch.msg?.value as { exchangeId?: string } | null
          expect({ where, id: parts.exchange_id }).toEqual({ where, id: value?.exchangeId })
          expect(parts.transfers.length).toBeGreaterThan(0)
          expect(parts.funder).toBe(parts.transfers[0].sender)
          const spenders = new Set(batch.events.filter((e) => e.type === 'coin_spent').map((e) => e.attrs.spender))
          expect({ where, spenders: [...spenders] }).toEqual({ where, spenders: [parts.funder] })
          expect(parts.mints.length).toBeGreaterThan(0)
          expect(parts.transfers.some((t) => t.recipient_module === 'ds')).toBe(true)
          for (const t of parts.transfers) expect(t.recipient_module === 'ds').toBe(t.recipient === dsPoolAccount())
          const stored = storedSettlement(parts)
          expect(stored).not.toHaveProperty('sponsor_could_not_pay')
          expect(Object.keys(stored).sort()).toEqual(['funder', 'funder_corporation_id', 'mints', 'transfers'])
        }
      }
      expect(seen).toBe(46)
    },
    300000
  )

  run(RECORDED)(
    'a sponsor that could not pay is read at blocks 261 and 263 and the payer funds the exchange; a sponsor that paid funds it',
    async () => {
      const deps = { corporationOf: async () => null, pool: dsPoolAccount() }
      const failed: number[] = []
      const sponsored: number[] = []
      for (const { block, batches } of await blocks()) {
        for (const batch of batches) {
          const closing = closingOf(batch)
          if (!closing) continue
          const parts = await readSettlement(batch.events, closing, deps)
          const payer = (batch.msg?.value as { corporation?: string }).corporation
          if (parts.sponsor_could_not_pay !== null) {
            failed.push(block.height)
            expect(parts.sponsor_could_not_pay).toMatchObject({ module: 'de', msg_index: String(batch.msgIndex) })
            expect(parts.funder).toBe(payer)
          } else if (parts.funder !== payer) {
            sponsored.push(block.height)
          }
        }
      }
      expect(failed).toEqual([261, 263])
      expect(sponsored).toContain(266)
      expect(sponsored.length).toBeGreaterThan(0)
    },
    300000
  )

  run(RECORDED)(
    'the trailing expire_digest after an issuance at block 206 is in the batch order and the issuance is a settled exchange',
    async () => {
      const at = (await blocks()).find((b) => b.block.height === 206) as Decoded
      const types = at.block.txs.flatMap((t) => t.events.map((e) => `${moduleOfEvent(e)}/${e.type}`))
      const issuance = types.indexOf('ac/credential_issuance')
      expect(issuance).toBeGreaterThanOrEqual(0)
      expect(types.slice(issuance)).toContain('di/expire_digest')
    },
    300000
  )
})

const statusOfRecorded = (close: ReturnType<typeof pairEpochCloses>[number]) =>
  payoutStatus(
    close.ds === null ? null : { skipped: close.ds.attrs.skipped === 'true' },
    close.td?.attrs.payout_error ?? null
  )

describe('the epoch closes over the m6 recording', () => {
  run(RECORDED)(
    'every ds close pairs with the td close of its epoch by the attribute and comes before it',
    async () => {
      let closes = 0
      let pays = 0
      for (const { block } of await blocks()) {
        const events = block.endBlock
        if (!events.some((e) => isDsClose(e) || isDsPay(e) || isTdClose(e))) continue
        for (const close of pairEpochCloses(events)) {
          closes++
          expect(close.td).not.toBeNull()
          expect(dsBeforeTd(close)).toBe(true)
          const status = statusOfRecorded(close)
          expect(status.unreachable).toBe(false)
          if (close.ds !== null) expect(close.ds.attrs.epoch).toBe(close.epoch)
          for (const p of close.pays) expect(p.attrs.epoch).toBe(close.epoch)
          pays += close.pays.length
        }
      }
      expect(closes).toBeGreaterThan(0)
      expect(pays).toBeGreaterThan(0)
    },
    300000
  )
})

describe('closed world over the m6 recording', () => {
  run(RECORDED)(
    'every VPR event of both segments is handled or skipped by a module, the payout events included',
    async () => {
      const registry = await loadRegistry()
      const open = new Set<string>()
      const sdk = new Set<string>()
      for (const { batches } of await blocks())
        for (const batch of batches)
          for (const e of batch.events) {
            const module = moduleOfEvent(e)
            const key = `${module}/${e.type}`
            if (registry.handler(key) || registry.skips.has(key)) continue
            if (VPR_MODULES.has(module)) open.add(key)
            else sdk.add(key)
          }
      expect([...open]).toEqual([])
      // events of other modules fall to the unlisted skip, none of them one the registry means to skip
      for (const key of ['bank/burn', 'bank/transfer', 'bank/coin_spent', 'bank/coin_received', 'sdk/message'])
        expect(sdk.has(key)).toBe(false)
    },
    300000
  )

  run(RECORDED)(
    'segment 1 then segment 2 apply with the real modules',
    async () => {
      const name = 'm6u0_closed'
      await syncRecording(name, seg('seg1.jsonl.gz'))
      await syncRecording(name, seg('seg2.jsonl.gz'))
      const db = databaseOf(name)
      try {
        const state = await db('indexer_state').where('id', 1).first()
        expect(state.stopped_reason ?? null).toBeNull()
        const seen = (await db('event_skips').select('event_module', 'event_type', 'kind')) as {
          event_module: string
          event_type: string
          kind: string
        }[]
        const IGNORED = ['bank/burn', 'bank/transfer', 'bank/coin_spent', 'bank/coin_received', 'sdk/message']
        const present = new Set<string>()
        for (const { batches } of await blocks())
          for (const batch of batches)
            for (const e of batch.events)
              if (IGNORED.includes(`${moduleOfEvent(e)}/${e.type}`)) present.add(`${moduleOfEvent(e)}/${e.type}`)
        expect([...present].sort()).toEqual([...IGNORED].sort())
        for (const key of IGNORED) {
          const [m, t] = key.split('/')
          const kinds = seen.filter((s) => s.event_module === m && s.event_type === t).map((s) => s.kind)
          expect({ key, kinds }).toEqual({ key, kinds: ['LISTED'] })
        }
      } finally {
        await db.destroy()
      }
    },
    600000
  )
})

describe('the m6 continuations through the continuation API', () => {
  const state = async (name: string) => {
    const db = databaseOf(name)
    try {
      const row = await db('indexer_state').where('id', 1).first()
      const skips = (await db('event_skips').select('event_module', 'event_type', 'kind')) as {
        event_module: string
        event_type: string
        kind: string
      }[]
      const segments = await db('segments').count('* as n').first()
      return { processed: String(row.processed_height), skips, segments: String((segments as { n: string }).n) }
    } finally {
      await db.destroy()
    }
  }
  const has = (skips: { event_module: string; event_type: string }[], module: string, type: string) =>
    skips.some((s) => s.event_module === module && s.event_type === type)

  run(have(seg('seg1.jsonl.gz'), synthetic('blocks-expire-skipped.jsonl.gz')))(
    'the skipped digest sweep continues the chain from block 979 and its event is handled by di, not skipped',
    async () => {
      const name = 'm6u0_skipped'
      await syncRecording(name, seg('seg1.jsonl.gz'))
      expect((await state(name)).processed).toBe('979')
      await syncRecording(name, synthetic('blocks-expire-skipped.jsonl.gz'))
      const after = await state(name)
      expect(after.processed).toBe('981')
      expect(after.segments).toBe('1')
      expect(has(after.skips, 'di', 'expire_digest_skipped')).toBe(false)
    },
    600000
  )

  run(have(seg('seg1.jsonl.gz'), synthetic('blocks-payout-errors.jsonl.gz')))(
    'the payout error blocks continue the chain from block 979 and the ds close and payments are handled by ds, not skipped',
    async () => {
      const name = 'm6u0_payout_errors'
      await syncRecording(name, seg('seg1.jsonl.gz'))
      expect((await state(name)).processed).toBe('979')
      await syncRecording(name, synthetic('blocks-payout-errors.jsonl.gz'))
      const after = await state(name)
      expect(after.processed).toBe('981')
      expect(after.segments).toBe('1')
      expect(has(after.skips, 'ds', 'close_epoch')).toBe(false)
      expect(has(after.skips, 'ds', 'pay_validator')).toBe(false)
    },
    600000
  )

  run(have(synthetic('blocks-payout-errors.jsonl.gz')))(
    'the payout error blocks pair by epoch: a failed ds close carries errors, a failed epoch has no ds event',
    async () => {
      const source = new RecordingSource(synthetic('blocks-payout-errors.jsonl.gz'))
      const chainId = (await source.continuation())?.chainId as string
      const codecs = createCodecs()
      const byHeight = new Map<number, ReturnType<typeof pairEpochCloses>>()
      for await (const raw of source.scan()) {
        const block = decodeBlock(raw, chainId, codecs)
        byHeight.set(block.height, pairEpochCloses(block.endBlock))
      }
      const [first] = byHeight.get(980) ?? []
      expect(first.epoch).toBe('17')
      expect(first.ds).not.toBeNull()
      expect(first.pays.length).toBeGreaterThan(0)
      expect(first.td).not.toBeNull()
      expect(statusOfRecorded(first).status).toBe('PAID')
      const [second] = byHeight.get(981) ?? []
      expect(second.epoch).toBe('18')
      expect(second.ds).toBeNull()
      expect(statusOfRecorded(second)).toEqual({ status: 'FAILED', unreachable: false })
    },
    300000
  )
})
