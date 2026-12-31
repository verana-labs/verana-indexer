// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Oracle of VerifiableService.spend_limit: the value each message sets, and the genesis budget rows.
import { type ChainM2, loadChain } from '../m2/_recording'

export interface Coin {
  denom: string
  amount: string
}

export const sortCoins = (c: Coin[]): Coin[] =>
  [...c].sort((a, b) => (a.denom < b.denom ? -1 : a.denom > b.denom ? 1 : 0))

export interface Version {
  h: number
  value: Coin[]
  // the event that set it, null for a seed
  kind: 'seed' | 'create_corporation' | 'register_verifiable_service' | 'update_verifiable_service'
}

// spend_limit of a seeded entry: its row of vs_account_budgets, [] when it has none
export function seedOf(appState: any, id: string): Coin[] {
  const row = (appState.vs.vs_account_budgets ?? []).find((b: any) => b.vs_id === id)
  return sortCoins(row?.spend_limit ?? [])
}

const msgOf = (tx: any, ev: any): any => {
  if (ev.attrs.msg !== undefined) return JSON.parse(ev.attrs.msg)
  if (ev.msgIndex !== null && tx.msgs[ev.msgIndex]) return tx.msgs[ev.msgIndex].body
  return {}
}

// Every version of spend_limit per entry over the chains, in order. An exported genesis after the first compares
// with the indexed state: a different or new entry takes the exported value.
export function timeline(paths: string[]): Map<string, Version[]> {
  const out = new Map<string, Version[]>()
  const put = (id: string, v: Version) => {
    const list = out.get(id) ?? []
    const last = list[list.length - 1]
    if (last && last.h === v.h) list[list.length - 1] = v
    else list.push(v)
    out.set(id, list)
  }
  const cur = (id: string): Coin[] | undefined => out.get(id)?.at(-1)?.value
  paths.forEach((p, n) => {
    const c: ChainM2 = loadChain(p)
    for (const v of c.appState.vs.verifiable_services as any[]) {
      const want = seedOf(c.appState, v.id)
      const have = cur(v.id)
      if (n === 0 || have === undefined || JSON.stringify(have) !== JSON.stringify(want))
        put(v.id, { h: c.initialHeight, value: want, kind: 'seed' })
    }
    for (const b of c.blocks) {
      for (const tx of b.txs) {
        for (const ev of tx.events) {
          const key = `${ev.module}/${ev.type}`
          if (key === 'co/create_corporation' || key === 'vs/register_verifiable_service') {
            const msg = msgOf(tx, ev)
            const on = (msg.vs_account_msg_types ?? []).length > 0
            put(ev.attrs.vs_id, {
              h: b.height,
              value: on ? sortCoins(msg.vs_account_spend_limit ?? []) : [],
              kind: key === 'co/create_corporation' ? 'create_corporation' : 'register_verifiable_service',
            })
          }
          if (key === 'vs/update_verifiable_service') {
            const msg = msgOf(tx, ev)
            const account = ev.attrs.vs_account ?? ''
            const on = account !== '' && (msg.vs_account_msg_types ?? []).length > 0
            put(ev.attrs.vs_id, {
              h: b.height,
              value: on ? sortCoins(msg.vs_account_spend_limit ?? []) : [],
              kind: 'update_verifiable_service',
            })
          }
        }
      }
    }
  })
  return out
}

// The value at a height, undefined before the entry exists
export function spendAt(tl: Map<string, Version[]>, id: string, h: number): Coin[] | undefined {
  let found: Coin[] | undefined
  for (const v of tl.get(id) ?? []) {
    if (v.h > h) break
    found = v.value
  }
  return found
}
