// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Matching of API activity items to the items of the model
import type { Item } from './_model'

export const HIST_TYPES = [
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'NETWORK_GOVERNANCE',
]

export const keyOf = (i: any): string =>
  [
    i.entity_type,
    i.entity_key,
    i.event ? `${i.event.module}/${i.event.type}` : '',
    i.origin,
    i.tx_hash ?? '',
    i.msg_index ?? '',
  ].join('|')

export const apiIsM3b = (i: any): boolean =>
  HIST_TYPES.includes(i.entity_type) ||
  (i.event?.module === 'gf' && (i.entity_type === 'CORPORATION' || i.entity_type === 'ECOSYSTEM'))

export const strip = (o: Record<string, any>, drop: Set<string>) =>
  Object.fromEntries(Object.entries(o).filter(([k]) => !drop.has(k)))
export const num = (a: string[]) => [...a].sort((x, y) => Number(x) - Number(y))

// One API item against the model item that stands for it
export function same(a: any, m: Item): void {
  try {
    sameItem(a, m)
  } catch (e) {
    const where = `${a.entity_type} ${a.entity_key} ${a.event?.type ?? a.origin} msg=${a.msg} corp=${a.corporation_id}`
    throw new Error(`${where}\n${(e as Error).message}`)
  }
}

function sameItem(a: any, m: Item): void {
  expect(a.height).toBe(String(m.height))
  expect(a.corporation_id).toBe(m.corporation_id)
  const drop = new Set(m.optional)
  expect(strip(a.changes, drop)).toEqual(strip(m.changes, drop))
  const prev = new Set(['modified', ...m.optional])
  expect(strip(a.previous, prev)).toEqual(strip(m.previous, prev))
}

export function pairUp(api: any[], model: Item[]): [any, Item][] {
  const byKey = new Map<string, { a: any[]; m: Item[] }>()
  for (const a of api)
    byKey.set(keyOf(a), { a: [...(byKey.get(keyOf(a))?.a ?? []), a], m: byKey.get(keyOf(a))?.m ?? [] })
  for (const m of model)
    byKey.set(keyOf(m), { a: byKey.get(keyOf(m))?.a ?? [], m: [...(byKey.get(keyOf(m))?.m ?? []), m] })
  expect([...byKey.entries()].map(([k, v]) => [k, v.a.length, v.m.length]).filter(([, x, y]) => x !== y)).toEqual([])
  const out: [any, Item][] = []
  const j = (x: any) => JSON.stringify(x.changes)
  for (const v of byKey.values()) {
    const a = [...v.a].sort((x, y) => (j(x) < j(y) ? -1 : 1))
    const m = [...v.m].sort((x, y) => (j(x) < j(y) ? -1 : 1))
    for (const [i, x] of a.entries()) out.push([x, m[i]])
  }
  return out
}
