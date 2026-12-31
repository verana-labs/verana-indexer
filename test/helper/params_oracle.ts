import { readLines } from '../replay/recording'

export const PARAMS_MODULES = ['vs', 'cs', 'ac', 'td', 'ds', 'xr'] as const
export type ParamsModule = (typeof PARAMS_MODULES)[number]

export interface ParamsState {
  params: Record<string, unknown>
  pending: string | null
}

interface Entry {
  from: number
  update: boolean
  state: ParamsState
}

const UNIT_SECONDS: Record<string, number> = { s: 1, m: 60, h: 3600 }

// "1m", "1h30m" or "60s" as "<n>s"
export function seconds(text: string): string {
  const parts = [...text.matchAll(/(\d+)([smh])/g)]
  if (parts.map((p) => p[0]).join('') !== text) throw new Error(`not a duration: ${text}`)
  return `${parts.reduce((sum, p) => sum + Number(p[1]) * UNIT_SECONDS[p[2]], 0)}s`
}

const DURATIONS = new Set(['epoch_length', 'vid_rotation_max_transition', 'twap_window', 'unbonding_period'])

// the node gives them as uint64 text, the response as numbers
const NUMBERS = new Set(['vs_max_published_credentials', 'vs_max_document_size'])

export function normalize(params: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {}
  for (const [name, value] of Object.entries(params))
    out[name] = DURATIONS.has(name) ? seconds(String(value)) : NUMBERS.has(name) ? Number(value) : value
  return out
}

const UPDATE_EVENTS = new Set(['update_module_parameters', 'update_accreditation_module_parameters'])
const attr = (event: { attributes: { key: string; value: string }[] }, key: string): string | undefined =>
  event.attributes.find((a) => a.key === key)?.value

// The params of each module over time, from the recordings alone: genesis app_state, then the `msg` of each update event
export async function buildOracle(files: string[]) {
  const timeline = new Map<ParamsModule, Entry[]>(PARAMS_MODULES.map((m) => [m, []]))
  const last = (mod: ParamsModule): ParamsState => {
    const list = timeline.get(mod) as Entry[]
    return list[list.length - 1].state
  }
  const push = (mod: ParamsModule, from: number, state: ParamsState, update = true) => {
    ;(timeline.get(mod) as Entry[]).push({ from, update, state })
  }
  for (const file of files) {
    for await (const line of readLines(file)) {
      if (line.kind === 'header') {
        const app = line.genesis.app_state as Record<
          string,
          { params: Record<string, unknown>; pending_tu_decay_rate?: string | null }
        >
        for (const mod of PARAMS_MODULES) {
          push(
            mod,
            line.initial_height,
            {
              params: normalize(app[mod].params),
              pending: mod === 'td' ? (app.td.pending_tu_decay_rate ?? null) : null,
            },
            false
          )
        }
        continue
      }
      const events = [
        ...(line.block_results.finalize_block_events ?? []),
        ...(line.block_results.txs_results ?? []).flatMap((t) => t.events ?? []),
      ]
      for (const event of events) {
        const mod = attr(event, 'module') as ParamsModule | undefined
        if (!mod || !PARAMS_MODULES.includes(mod)) continue
        if (UPDATE_EVENTS.has(event.type)) {
          const msg = JSON.parse(attr(event, 'msg') as string) as { params: Record<string, unknown>; keys?: string[] }
          const before = last(mod)
          const named = msg.keys?.length ? msg.keys : Object.keys(msg.params)
          const params = { ...before.params }
          for (const name of named) {
            if (mod === 'td' && name === 'tu_decay_rate') continue
            if (!(name in msg.params)) throw new Error(`${mod} update names ${name} with no value`)
            params[name] = msg.params[name]
          }
          const rateNamed = mod === 'td' && (!msg.keys?.length || msg.keys.includes('tu_decay_rate'))
          push(mod, line.height, {
            params: normalize(params),
            pending:
              mod === 'td' ? (rateNamed ? (attr(event, 'pending_tu_decay_rate') ?? null) : before.pending) : null,
          })
        } else if (mod === 'td' && event.type === 'close_epoch') {
          const applied = attr(event, 'applied_tu_decay_rate')
          if (applied)
            push(mod, line.height, { params: { ...last(mod).params, tu_decay_rate: applied }, pending: null })
        }
      }
    }
  }
  return {
    at(mod: ParamsModule, height: number): ParamsState {
      const list = timeline.get(mod) as Entry[]
      const hit = [...list].reverse().find((e) => e.from <= height)
      if (!hit) throw new Error(`${mod}: nothing at ${height}`)
      return hit.state
    },
    // heights of the update events and of the closed epochs that applied a rate
    updateHeights(mod: ParamsModule): number[] {
      const heights = (timeline.get(mod) as Entry[]).filter((e) => e.update).map((e) => e.from)
      return [...new Set(heights)]
    },
  }
}
