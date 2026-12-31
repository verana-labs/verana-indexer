// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Oracle of the vs_accounts filter: an event is selected when one of its entries (vs_ids) had one of the accounts at the
// event's block or at the block before.
import { type Model, model } from '../m2/_model'

export const lc = (a: string): string => a.toLowerCase()

export function acctAt(m: Model, id: string, h: number): string | null {
  const s = m.vsAt(id, h)
  return s && s.vs_account !== '' ? lc(s.vs_account) : null
}

export function matches(m: Model, event: any, accounts: string[]): boolean {
  const set = new Set(accounts.map(lc))
  const h = Number(event.height)
  return (event.vs_ids as string[]).some((id) => {
    const now = acctAt(m, id, h)
    const before = acctAt(m, id, h - 1)
    return (now !== null && set.has(now)) || (before !== null && set.has(before))
  })
}

export const select = (m: Model, events: any[], accounts: string[]): any[] =>
  events.filter((e) => matches(m, e, accounts))

// Every account an entry of the recording ever held, with the entries that held it
export function accountsOf(m: Model): Map<string, Set<string>> {
  const out = new Map<string, Set<string>>()
  for (const [id, versions] of m.vs) {
    for (const { v } of versions) {
      if (v.vs_account === '') continue
      const set = out.get(lc(v.vs_account)) ?? new Set()
      set.add(id)
      out.set(lc(v.vs_account), set)
    }
  }
  return out
}

export { model }
