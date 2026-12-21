import type { Db } from '../../core/types'

// The owner of an entry; ownership never changes, `from` is the block that created the entry
export interface EntryOwner {
  entry: string
  corporation: string
  from: number
}

// An identifier an entry held: `from` is the first block, `to` the last one (null: still held)
export interface VidRow {
  ref: string
  entry: string
  vid: string
  from: number
  to: number | null
}

// A period in which an entry held a `vs_account`: the account is held at the end of every block from `from` to `until`,
// null while it is held
export interface AccountRow {
  entry: string
  account: string
  from: number
  until: number | null
}

export interface OwnerQuery {
  entries?: string[]
  corporations?: string[]
  // every entry there is
  all?: boolean
}

export interface VidQuery {
  vids?: string[]
  entries?: string[]
  refs?: string[]
}

// Modules register what they know; every method may be left out
export interface RoutingResolver {
  owners?(db: Db, query: OwnerQuery): Promise<EntryOwner[]>
  vidRows?(db: Db, query: VidQuery): Promise<VidRow[]>
  // the periods in which one of the accounts (lower case) was the `vs_account` of an entry
  accountRows?(db: Db, accounts: string[]): Promise<AccountRow[]>
}

const registry = new Map<string, RoutingResolver>()

export function registerRoutingResolver(name: string, resolver: RoutingResolver): void {
  if (registry.has(name)) throw new Error(`routing resolver ${name} is registered twice`)
  registry.set(name, resolver)
}

export const unregisterRoutingResolver = (name: string): void => {
  registry.delete(name)
}

export const listRoutingResolvers = (): RoutingResolver[] => [...registry.values()]

export async function ownersOf(db: Db, query: OwnerQuery, resolvers: RoutingResolver[]): Promise<EntryOwner[]> {
  if (!query.all && !query.entries?.length && !query.corporations?.length) return []
  if (resolvers.length === 1) return (await resolvers[0].owners?.(db, query)) ?? []
  const seen = new Map<string, EntryOwner>()
  for (const resolver of resolvers) {
    for (const row of (await resolver.owners?.(db, query)) ?? []) seen.set(`${row.entry}/${row.corporation}`, row)
  }
  return [...seen.values()]
}

export async function vidRowsOf(db: Db, query: VidQuery, resolvers: RoutingResolver[]): Promise<VidRow[]> {
  if (!query.vids?.length && !query.entries?.length && !query.refs?.length) return []
  if (resolvers.length === 1) return (await resolvers[0].vidRows?.(db, query)) ?? []
  const seen = new Map<string, VidRow>()
  for (const resolver of resolvers) {
    for (const row of (await resolver.vidRows?.(db, query)) ?? []) seen.set(row.ref, row)
  }
  return [...seen.values()]
}

export async function accountRowsOf(db: Db, accounts: string[], resolvers: RoutingResolver[]): Promise<AccountRow[]> {
  if (accounts.length === 0) return []
  if (resolvers.length === 1) return (await resolvers[0].accountRows?.(db, accounts)) ?? []
  const seen = new Map<string, AccountRow>()
  for (const resolver of resolvers) {
    for (const row of (await resolver.accountRows?.(db, accounts)) ?? []) {
      seen.set(`${row.entry}/${row.account}/${row.from}`, row)
    }
  }
  return [...seen.values()]
}

export const inWindow = (row: { from: number; to: number | null }, height: number): boolean =>
  row.from <= height && (row.to === null || height <= row.to)
