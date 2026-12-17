// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Who participates where, from the model's live entries and deposits and the schemas and ecosystems of the API
import { at, type Fx, pages } from './_fixture'

export interface Ecos {
  // ecosystem id -> row of the ecosystem list
  ecos: Map<string, any>
  // schema id -> ecosystem id
  schemaEco: Map<string, string>
}

const cache = new WeakMap<Fx, Map<number, Ecos>>()

// The ecosystems and schemas that exist at a height
export async function ecosAt(fx: Fx, h: number): Promise<Ecos> {
  let m = cache.get(fx)
  if (!m) {
    m = new Map()
    cache.set(fx, m)
  }
  const hit = m.get(h)
  if (hit) return hit
  const ecos = new Map<string, any>(
    (await pages(fx, '/v5/ecosystem/list', 'ecosystems', '', at(h))).map((e: any) => [e.id, e])
  )
  const schemaEco = new Map<string, string>(
    (await pages(fx, '/v5/credential-schema/list', 'schemas', '', at(h))).map((s: any) => [s.id, s.ecosystem_id])
  )
  const out = { ecos, schemaEco }
  m.set(h, out)
  return out
}

// The corporations that hold a live accreditation or a live deposit under a schema, with the entries
export function holders(fx: Fx, h: number, schema?: string): { corporation: string; vs: string; schema: string }[] {
  const w = fx.w
  const out: { corporation: string; vs: string; schema: string }[] = []
  for (const r of w.liveAc(h)) {
    const st = w.stateOf(r, h)
    if (schema === undefined || st.schema_id === schema)
      out.push({ corporation: w.ownerOf(st.vs_id) as string, vs: st.vs_id, schema: st.schema_id })
  }
  for (const r of w.livePtd(h)) {
    if (schema === undefined || r.schema === schema)
      out.push({ corporation: w.ownerOf(r.vs) as string, vs: r.vs, schema: r.schema })
  }
  return out
}

// Corporations that hold something under an ecosystem's schemas, the controller included (the filter of L2024 matches it)
export function holdersOf(fx: Fx, e: Ecos, ecoId: string, h: number): string[] {
  const set = new Set<string>()
  for (const x of holders(fx, h)) if (e.schemaEco.get(x.schema) === ecoId) set.add(x.corporation)
  return [...set].sort((a, b) => Number(a) - Number(b))
}

// Parties of an ecosystem: the holders other than the controller (L1980); control alone is not a party
export function partiesOf(fx: Fx, e: Ecos, ecoId: string, h: number): string[] {
  const controller = e.ecos.get(ecoId)?.corporation_id
  return holdersOf(fx, e, ecoId, h).filter((c) => c !== controller)
}
