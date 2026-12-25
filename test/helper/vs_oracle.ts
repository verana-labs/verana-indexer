import { createReadStream } from 'node:fs'
import { createInterface } from 'node:readline'
import { createGunzip } from 'node:zlib'

// Identifier history as the recordings show it, from raw JSON only (no indexer code)
export interface OracleRow {
  vsId: number
  vid: string
  acquiredHeight: number
  replacedHeight: number | null
  transitionUntil: bigint | null
}

export interface OracleEntry {
  id: number
  corporationId: number
  vsAccount: string
  createdHeight: number
}

export interface VsOracle {
  rows: OracleRow[]
  entries: Map<number, OracleEntry>
  blockTimes: Map<number, bigint>
  tip: number
  // events of an entry: the heights that carry one of its events
  touched: Map<number, number[]>
}

const SEC = BigInt(1_000_000_000)

// RFC 3339 text to ns, fractions up to nine digits
export function nsOf(text: string): bigint {
  const m = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z$/.exec(text)
  if (!m) throw new Error(`not a time: ${text}`)
  const seconds = BigInt(Date.parse(`${m[1]}Z`) / 1000)
  return seconds * SEC + BigInt((m[2] ?? '').padEnd(9, '0'))
}

type Attrs = Record<string, string>
const attrsOf = (ev: { attributes: { key: string; value: string }[] }): Attrs =>
  Object.fromEntries(ev.attributes.map((a) => [a.key, a.value]))

export async function readVsOracle(files: string[]): Promise<VsOracle> {
  const out: VsOracle = { rows: [], entries: new Map(), blockTimes: new Map(), tip: 0, touched: new Map() }
  const open = new Map<number, OracleRow>()
  const touch = (id: number, height: number): void => {
    const list = out.touched.get(id) ?? []
    list.push(height)
    out.touched.set(id, list)
  }
  const openRow = (vsId: number, vid: string, height: number): void => {
    const row: OracleRow = { vsId, vid, acquiredHeight: height, replacedHeight: null, transitionUntil: null }
    out.rows.push(row)
    open.set(vsId, row)
  }
  for (const file of files) {
    const lines = createInterface({ input: createReadStream(file).pipe(createGunzip()), crlfDelay: Infinity })
    for await (const line of lines) {
      const row = JSON.parse(line)
      if (row.kind === 'header') {
        // a continuation of the earlier chain has no genesis
        if (row.genesis === undefined) continue
        const initial = Number(row.initial_height)
        for (const e of row.genesis.app_state.vs.verifiable_services ?? []) {
          const id = Number(e.id)
          const current = open.get(id)
          const known = out.entries.get(id)
          if (known) known.vsAccount = e.vs_account
          if (current === undefined) {
            openRow(id, e.vid, initial)
            out.entries.set(id, {
              id,
              corporationId: Number(e.corporation_id),
              vsAccount: e.vs_account,
              createdHeight: initial,
            })
          } else if (current.vid !== e.vid) {
            current.replacedHeight = initial
            current.transitionUntil = null
            openRow(id, e.vid, initial)
          }
        }
        continue
      }
      const height = Number(row.height)
      out.tip = height
      out.blockTimes.set(height, nsOf(row.block.block.header.time))
      for (const tx of row.block_results.txs_results ?? []) {
        if (tx.code !== 0) continue
        for (const ev of tx.events) {
          const a = attrsOf(ev)
          if (a.module !== 'vs' && ev.type !== 'create_corporation') continue
          if (ev.type === 'register_verifiable_service' || ev.type === 'create_corporation') {
            const id = Number(a.vs_id)
            openRow(id, a.vid, height)
            out.entries.set(id, {
              id,
              corporationId: Number(a.corporation_id),
              vsAccount: a.vs_account ?? '',
              createdHeight: height,
            })
            touch(id, height)
          } else if (ev.type === 'update_verifiable_service') {
            const id = Number(a.vs_id)
            const entry = out.entries.get(id)
            if (entry) entry.vsAccount = a.vs_account ?? ''
            touch(id, height)
          } else if (ev.type === 'rotate_verifiable_identifier') {
            const id = Number(a.vs_id)
            const current = open.get(id)
            if (!current || current.vid !== a.former) throw new Error(`rotation of ${id} at ${height}`)
            current.replacedHeight = height
            current.transitionUntil = nsOf(a.transition_until)
            openRow(id, a.vid, height)
            touch(id, height)
          }
        }
      }
    }
  }
  return out
}

// The state of one identifier string at a block, by the rules of the spec
export function holdersAt(
  oracle: VsOracle,
  vid: string,
  height: number
): { current: OracleRow | null; former: OracleRow[] } {
  const time = oracle.blockTimes.get(height)
  if (time === undefined) throw new Error(`no block ${height}`)
  const rows = oracle.rows.filter((r) => r.vid === vid && r.acquiredHeight <= height)
  // two entries holding one string: the lowest entry id
  const holding = rows.filter((r) => r.replacedHeight === null || r.replacedHeight > height)
  const current = holding.sort((a, b) => a.vsId - b.vsId)[0] ?? null
  const former = rows
    .filter(
      (r) =>
        r.replacedHeight !== null &&
        r.replacedHeight <= height &&
        r.transitionUntil !== null &&
        time < r.transitionUntil
    )
    .sort((a, b) => (b.replacedHeight as number) - (a.replacedHeight as number) || rows.indexOf(b) - rows.indexOf(a))
  return { current, former }
}

// The last block a row matches: from its acquisition to the last block inside its window, or just before the rotation
// when none is; null while it still matches
export function lastMatching(oracle: VsOracle, row: OracleRow): number | null {
  if (row.replacedHeight === null) return null
  const until = row.transitionUntil
  let last = row.replacedHeight - 1
  let open = false
  for (const [h, time] of oracle.blockTimes) {
    if (until === null || h < (row.replacedHeight as number) || time >= until) continue
    last = Math.max(last, h)
    if (h === oracle.tip) open = true
  }
  return open ? null : last
}

export interface OracleItem {
  id: string
  height: number
  vsIds: string[]
  corporationIds: string[]
  corporationId: string | null
  // the item concerns every entry of its corporations
  corpAll?: boolean
  event: string
}

// The spec's reading of a vids filter: an event linked to an entry that one of the strings matches at the event's
// block, current or former, or an event of every entry of the corporation that owns it; a row closed with no
// window does not match at the block that closed it
export function vidSelects(oracle: VsOracle, item: OracleItem, vids: string[]): boolean {
  return oracle.rows.some((r) => {
    if (!vids.includes(r.vid)) return false
    const entry = oracle.entries.get(r.vsId)
    const ofCorporation =
      item.corpAll === true &&
      entry !== undefined &&
      item.corporationIds.includes(String(entry.corporationId)) &&
      item.height >= entry.createdHeight
    if (!item.vsIds.includes(String(r.vsId)) && !ofCorporation) return false
    const to = lastMatching(oracle, r)
    return r.acquiredHeight <= item.height && (to === null || item.height <= to)
  })
}

export function corporationSelects(oracle: VsOracle, item: OracleItem, corporation: string): boolean {
  if (item.corporationId === corporation || item.corporationIds.includes(corporation)) return true
  return item.vsIds.some((id) => oracle.entries.get(Number(id))?.corporationId === Number(corporation))
}
