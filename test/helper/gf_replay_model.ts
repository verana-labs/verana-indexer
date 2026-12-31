import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { parseTimeNs } from '../../src/core/decode/time'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import type { ChainEvent } from '../../src/core/types'
import {
  checkEcosystem,
  type EcosystemRows,
  inGrace,
  networkVersionInForce,
  ngfPending,
  type VersionRow,
} from '../../src/modules/gf/check_acceptance'

export interface NetworkRows {
  versions: VersionRow[]
  acceptanceDeadline: bigint | null
}

// The gf state a recording leaves, rebuilt from the events alone: what the stored rows hold at each block

interface EcosystemState {
  activeVersion: number
  deadline: bigint | null
  versions: Map<number, VersionRow>
}

export interface Flip {
  kind: 'ecosystem' | 'network'
  key: string
  height: number
  before: string
  after: string
}

const py = (v: boolean | number): string => (typeof v === 'boolean' ? (v ? 'True' : 'False') : String(v))
const tuple = (values: (boolean | number)[]): string => `(${values.map(py).join(', ')})`

export class GfModel {
  versions: VersionRow[] = []
  networkDeadline: bigint | null = null
  accepted = new Map<number, number>()
  ecosystems = new Map<number, EcosystemState>()
  acceptances = new Map<string, { id: number; version: number; accepted: bigint }>()
  private nextRow = 1

  seed(appState: {
    gf?: { network_governance?: Record<string, unknown> }
    co?: { corporations?: Record<string, unknown>[] }
  }) {
    const listed = (appState.gf?.network_governance?.network_governance_framework_versions ?? []) as string[]
    this.versions = listed.map((id, i) => ({
      gfvId: Number(id),
      version: i + 1,
      activeSince: i === 0 ? 1n : null,
      acceptanceDeadline: null,
    }))
    for (const c of appState.co?.corporations ?? [])
      this.accepted.set(Number(c.id), Number(c.accepted_ngf_version ?? 1))
  }

  apply(event: ChainEvent): void {
    const a = event.attrs
    const type = event.type
    if (type === 'create_corporation') this.accepted.set(Number(a.corporation_id), Number(a.accepted_ngf_version))
    else if (type === 'create_ecosystem') {
      this.ecosystems.set(Number(a.ecosystem_id), {
        activeVersion: 1,
        deadline: null,
        versions: new Map([
          [1, { gfvId: Number(a.gfv_id), version: 1, activeSince: parseTimeNs(a.now), acceptanceDeadline: null }],
        ]),
      })
    } else if (event.module === 'gf') this.applyGf(type, a)
  }

  private applyGf(type: string, a: Record<string, string>): void {
    const msg = a.msg ? (JSON.parse(a.msg) as { network?: boolean; version?: number }) : null
    if (type === 'add_governance_framework_document') {
      if (msg?.network === true && !this.versions.some((v) => v.gfvId === Number(a.gfv_id)))
        this.versions.push({
          gfvId: Number(a.gfv_id),
          version: Number(msg.version),
          activeSince: null,
          acceptanceDeadline: null,
        })
    } else if (type === 'increase_active_governance_framework_version') {
      const row = {
        gfvId: Number(a.gfv_id),
        version: Number(a.version),
        activeSince: parseTimeNs(a.active_since),
        acceptanceDeadline: parseTimeNs(a.acceptance_deadline),
      }
      if (a.network === 'true') {
        const at = this.versions.findIndex((v) => v.gfvId === row.gfvId)
        this.versions[at] = row
        this.networkDeadline = row.acceptanceDeadline
      } else if (a.ecosystem_id) {
        const e = this.ecosystems.get(Number(a.ecosystem_id)) as EcosystemState
        e.versions.set(row.version, row)
        e.activeVersion = row.version
        e.deadline = row.acceptanceDeadline
      }
    } else if (type === 'accept_governance_framework_version') {
      if (a.network === 'true') this.accepted.set(Number(a.corporation_id), Number(a.version))
      else {
        const key = `${a.ecosystem_id}/${a.corporation_id}`
        const row = this.acceptances.get(key)
        this.acceptances.set(key, {
          id: row?.id ?? this.nextRow++,
          version: Number(a.version),
          accepted: parseTimeNs(a.now),
        })
      }
    }
  }

  ecosystemRows(key: string): EcosystemRows {
    const [e] = key.split('/').map(Number)
    const state = this.ecosystems.get(e) as EcosystemState
    return {
      activeVersion: state.activeVersion,
      acceptanceDeadline: state.deadline,
      controller: null,
      versionRow: state.versions.get(state.activeVersion) ?? null,
      acceptance: this.acceptances.get(key) ?? null,
    }
  }

  networkRows(): NetworkRows {
    return { versions: this.versions.map((v) => ({ ...v })), acceptanceDeadline: this.networkDeadline }
  }
}

// What the kit's inventory prints for one state
export const ecosystemTuple = (rows: EcosystemRows, corporation: number, tNs: bigint): string => {
  const c = checkEcosystem(rows, corporation, tNs)
  return tuple([c.accepted, c.inGrace, c.passes, c.versionInForce])
}

export const networkTuple = (rows: NetworkRows, accepted: number, tNs: bigint): string => {
  const pending = ngfPending(accepted, networkVersionInForce(rows.versions))
  return tuple([pending, inGrace(pending, rows.acceptanceDeadline, tNs)])
}

export interface Step {
  height: number
  timeNs: bigint
  model: GfModel
  flips: Flip[]
}

// Replays the recordings in order; `onBlock` sees the model after each block with the flips of that block
export async function replay(files: string[], onBlock: (step: Step) => void): Promise<void> {
  const model = new GfModel()
  const seenEco = new Map<string, string>()
  const seenNet = new Map<number, string>()
  const codecs = createCodecs()
  let first = true
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    if (first) model.seed((header.genesis as unknown as { app_state: Parameters<GfModel['seed']>[0] }).app_state)
    first = false
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      for (const tx of block.txs) {
        if (tx.code !== 0) continue
        for (const event of tx.events) model.apply(event)
      }
      const flips: Flip[] = []
      for (const key of model.acceptances.keys()) {
        const corporation = Number(key.split('/')[1])
        const after = ecosystemTuple(model.ecosystemRows(key), corporation, block.timeNs)
        const before = seenEco.get(key)
        if (before !== after) {
          flips.push({ kind: 'ecosystem', key, height: block.height, before: before ?? 'row', after })
          seenEco.set(key, after)
        }
      }
      const net = model.networkRows()
      for (const [corporation, version] of model.accepted) {
        const after = networkTuple(net, version, block.timeNs)
        const before = seenNet.get(corporation)
        const pending = after.startsWith('(True')
        if (before !== after && (before !== undefined || pending)) {
          flips.push({
            kind: 'network',
            key: `corp ${corporation}`,
            height: block.height,
            before: before ?? 'row',
            after,
          })
        }
        if (before !== after) seenNet.set(corporation, after)
      }
      onBlock({ height: block.height, timeNs: block.timeNs, model, flips })
    }
  }
}

// A recorded case: the rows of one block, the time judged at, and the tuple the kit inventory printed for it
export interface Vector {
  name: string
  kind: 'ecosystem' | 'network'
  corporation: number
  // the version the corporation accepted (network)
  accepted?: number
  t: string
  // JSON text of the rows
  rows: string
  expect: string
}

const big = (v: unknown): bigint | null => (v === null || v === undefined ? null : BigInt(v as string))

const reviveVersion = (v: Record<string, unknown> | null): VersionRow | null =>
  v === null
    ? null
    : {
        gfvId: Number(v.gfvId),
        version: Number(v.version),
        activeSince: big(v.activeSince),
        acceptanceDeadline: big(v.acceptanceDeadline),
      }

export function reviveEcosystemRows(raw: Record<string, unknown>): EcosystemRows {
  const acceptance = raw.acceptance as Record<string, unknown> | null
  return {
    activeVersion: Number(raw.activeVersion),
    acceptanceDeadline: big(raw.acceptanceDeadline),
    controller: raw.controller === null ? null : Number(raw.controller),
    versionRow: reviveVersion(raw.versionRow as Record<string, unknown> | null),
    acceptance: acceptance
      ? {
          id: Number(acceptance.id),
          version: Number(acceptance.version),
          accepted: BigInt(acceptance.accepted as string),
        }
      : null,
  }
}

export function reviveNetworkRows(raw: Record<string, unknown>): NetworkRows {
  return {
    versions: (raw.versions as Record<string, unknown>[]).map((v) => reviveVersion(v) as VersionRow),
    acceptanceDeadline: big(raw.acceptanceDeadline),
  }
}

export const stringify = (value: unknown): unknown =>
  JSON.parse(JSON.stringify(value, (_k, v) => (typeof v === 'bigint' ? v.toString() : v)))
