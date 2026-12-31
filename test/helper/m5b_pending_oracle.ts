import type { Knex } from 'knex'

// Reads of a recording apart from the code under test: the tasks of AC-QRY-5 from the versioned rows, in plain code

export type Row = Record<string, unknown>

// The rows of a versioned table in force at a block
async function rowsAt(db: Knex, table: string, h: number): Promise<Row[]> {
  return (await db(table)
    .where('valid_from', '<=', h)
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', h))) as Row[]
}

export interface Model {
  // time of the response block, ns
  time: bigint
  entries: Map<string, Row>
  services: Map<string, Row>
  schemas: Map<string, Row>
  ecosystems: Map<string, Row>
  corporations: Set<string>
}

export async function modelAt(db: Knex, h: number): Promise<Model> {
  const by = (rows: Row[]) => new Map(rows.map((r) => [String(r.entry_id), r]))
  const block = (await db('blocks').where('height', String(h)).first('time_ns')) as Row
  return {
    time: BigInt(String(block.time_ns)),
    entries: by(await rowsAt(db, 'accreditation_v', h)),
    services: by(await rowsAt(db, 'verifiable_service_v', h)),
    schemas: by(await rowsAt(db, 'credential_schema_v', h)),
    ecosystems: by(await rowsAt(db, 'ecosystem_v', h)),
    corporations: new Set((await rowsAt(db, 'corporation_v', h)).map((r) => String(r.entry_id))),
  }
}

// The tasks of a corporation: live PENDING entries whose live validator entry the corporation owns, without ended
// renewals (L3035, L3052)
export function tasks(m: Model, corp: string): { id: string; schema: string; eco: string }[] {
  const out: { id: string; schema: string; eco: string }[] = []
  for (const [id, e] of m.entries) {
    if (e.deleted === true || e.onboarding_state !== 'PENDING' || e.validator_accreditation_id === null) continue
    if (e.effective_until !== null && BigInt(String(e.effective_until)) <= m.time) continue
    const w = m.entries.get(String(e.validator_accreditation_id))
    if (!w || w.deleted === true) continue
    if (String(m.services.get(String(w.vs_id))?.corporation_id) !== corp) continue
    out.push({ id, schema: String(e.schema_id), eco: String(m.schemas.get(String(e.schema_id))?.ecosystem_id) })
  }
  return out
}

export const num = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

export function expectedEcosystems(m: Model, corp: string): { id: string; schemas: { id: string; ids: string[] }[] }[] {
  const byEco = new Map<string, Map<string, string[]>>()
  for (const t of tasks(m, corp)) {
    const schemas = byEco.get(t.eco) ?? new Map<string, string[]>()
    schemas.set(t.schema, [...(schemas.get(t.schema) ?? []), t.id])
    byEco.set(t.eco, schemas)
  }
  return [...byEco.keys()].sort(num).map((id) => ({
    id,
    schemas: [...(byEco.get(id) as Map<string, string[]>).entries()]
      .sort((a, b) => num(a[0], b[0]))
      .map(([sid, ids]) => ({ id: sid, ids: ids.sort(num) })),
  }))
}

// biome-ignore lint/suspicious/noExplicitAny: response bodies are untyped JSON
export const compact = (ecosystems: any[]) =>
  ecosystems.map((e) => ({
    id: e.id,
    // biome-ignore lint/suspicious/noExplicitAny: response bodies are untyped JSON
    schemas: e.schemas.map((s: any) => ({
      id: s.id,
      // biome-ignore lint/suspicious/noExplicitAny: response bodies are untyped JSON
      ids: s.pending_accreditations.map((a: any) => a.id),
    })),
  }))
