import { parseTimeNs } from '../../core/decode/time'
import { type SeedCtx, type SeedRecord, type Trx, toRowNumber } from '../../core/types'
import { VERIFIABLE_SERVICE_TYPE } from './entities'
import { seedVsParams } from './params'
import { configFields, configOfExport } from './values'
import { closeVidRow, openVidRow, VID_HISTORY } from './vid_history'

const CHUNK = 2000

interface Exported {
  id: number
  vid: string
  created: bigint
}

// One open `vid_history` row per entry: a first row at the entry's `created`, and, for an entry whose exported `vid`
// differs from its open row (restart step 4), the old row closed at `genesis_time` with no window and a new one
async function syncVidRows(trx: Trx, entries: Exported[], height: number, genesisTime: bigint): Promise<void> {
  for (let at = 0; at < entries.length; at += CHUNK) {
    const chunk = entries.slice(at, at + CHUNK)
    const ids = chunk.map((e) => String(e.id))
    const open = new Map<number, string>()
    for (const r of await trx(VID_HISTORY).whereIn('vs_id', ids).whereNull('replaced_at').select('vs_id', 'vid')) {
      open.set(toRowNumber(r.vs_id as string), r.vid as string)
    }
    const known = new Set<number>()
    for (const r of await trx(VID_HISTORY).whereIn('vs_id', ids).distinct('vs_id')) {
      known.add(toRowNumber(r.vs_id as string))
    }
    for (const e of chunk) {
      const current = open.get(e.id)
      if (current === e.vid) continue
      if (current !== undefined) {
        await closeVidRow(trx, { vsId: e.id, at: genesisTime, height, transitionUntil: null })
        await openVidRow(trx, { vsId: e.id, vid: e.vid, at: genesisTime, height })
      } else {
        const first = !known.has(e.id)
        await openVidRow(trx, { vsId: e.id, vid: e.vid, at: first ? e.created : genesisTime, height })
      }
    }
  }
}

const exportedOf = (appState: unknown): Record<string, unknown>[] =>
  (appState as { vs?: { verifiable_services?: Record<string, unknown>[] } } | null)?.vs?.verifiable_services ?? []

const budgetsOf = (appState: unknown): Map<string, unknown> => {
  const rows = (appState as { vs?: { vs_account_budgets?: Record<string, unknown>[] } } | null)?.vs?.vs_account_budgets
  const byId = new Map<string, unknown>()
  for (const r of rows ?? []) byId.set(String(r.vs_id), r.spend_limit)
  return byId
}

// Genesis `vs`: the params, `verifiable_services[]` and the budgets of `vs_account_budgets[]`
export function seedVs(appState: unknown): SeedRecord[] {
  const budgets = budgetsOf(appState)
  const records: SeedRecord[] = exportedOf(appState).map((e) => {
    const created = parseTimeNs(String(e.created))
    const id = Number(e.id)
    return {
      entityType: VERIFIABLE_SERVICE_TYPE,
      key: String(e.id),
      fields: {
        id,
        corporation_id: Number(e.corporation_id),
        vid: String(e.vid),
        reserved_vid: typeof e.reserved_vid === 'string' && e.reserved_vid !== '' ? e.reserved_vid : null,
        vs_account: typeof e.vs_account === 'string' ? e.vs_account.toLowerCase() : '',
        ...configFields(configOfExport(e, budgets.get(String(e.id)))),
        created,
      },
    }
  })
  return [...seedVsParams(appState), ...records]
}

// The identifier rows, before the GENESIS items that link them. A restart only touches an entry whose `vid` changed.
export async function seedVsRows(appState: unknown, ctx: SeedCtx): Promise<void> {
  const exported = exportedOf(appState).map((e) => ({
    id: Number(e.id),
    vid: String(e.vid),
    created: parseTimeNs(String(e.created)),
  }))
  await syncVidRows(ctx.trx, exported, ctx.genesis.initialHeight, ctx.genesis.genesisTimeNs)
}
