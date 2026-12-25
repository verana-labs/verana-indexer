// The objects the indexer snapshot links to one or several service entries at a block (Membership by Verifiable
// Service Entry, L1391-1413), from the lifetimes the reference recorded
import { type PartLife, type StatsOracle } from './_recording'

export const ROLE_NUMBER: Record<string, number> = {
  ISSUER: 1,
  VERIFIER: 2,
  ISSUER_GRANTOR: 3,
  VERIFIER_GRANTOR: 4,
  ECOSYSTEM: 5,
  HOLDER: 6,
}

export interface Links {
  vsIds: number[]
  corporations: number[]
  ecosystems: number[]
  schemas: number[]
  accreditations: number[]
  participations: PartLife[]
}

const asc = (xs: Iterable<number>): number[] => [...new Set(xs)].sort((a, b) => a - b)

export function linksAt(o: StatsOracle, vsIds: number[], height: number, includeDeleted: boolean): Links {
  const set = new Set(vsIds)
  const corporations = asc(vsIds.map((v) => o.ownerOfVs(v)).filter((c): c is number => c !== undefined))
  const ecosystems = asc(
    [...o.ecoVs.keys()].filter((e) => {
      const vs = o.ecoVsAt(e, height)
      return o.exists(`ECOSYSTEM:${e}`, height) && vs !== undefined && set.has(vs)
    })
  )
  const eco = new Set(ecosystems)
  const schemas = asc(
    o.schemaIds().filter((s) => o.exists(`CREDENTIAL_SCHEMA:${s}`, height) && eco.has(o.ecoOfSchema(s) as number))
  )
  const accreditations = asc(
    [...o.entryLife.values()]
      .filter((e) => {
        if (e.created > height) return false
        const live = e.deleted === null || e.deleted > height
        if (!live && !includeDeleted) return false
        const validatorVs = e.validator === null ? undefined : o.entryLife.get(e.validator)?.vs
        return set.has(e.vs) || (validatorVs !== undefined && set.has(validatorVs))
      })
      .map((e) => e.id)
  )
  const participations = o.partLives
    .filter((p) => {
      if (p.created > height || !set.has(p.vs)) return false
      const live = p.deleted === null || p.deleted > height
      return live || includeDeleted
    })
    .sort(
      (a, b) => a.vs - b.vs || a.schema - b.schema || ROLE_NUMBER[a.role] - ROLE_NUMBER[b.role] || a.created - b.created
    )
  return { vsIds: asc(vsIds), corporations, ecosystems, schemas, accreditations, participations }
}
