import { completeClosure, insertSeedClosure } from '../closure'
import { ACCREDITATION_TYPE } from '../entities'
import type { DerivedPart } from './part'

const idOrNull = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v))

// The closure of the seeded entries (genesis and restart; rows that exist stay), and after a restart compare every
// missing row of every held entry, the entries the export dropped included
export const closurePart: DerivedPart = {
  seedEffects: async (_appState, ctx) => {
    await insertSeedClosure(
      ctx.trx,
      ctx.seeded(ACCREDITATION_TYPE).map((r) => ({
        id: Number(r.fields.id),
        validatorId: idOrNull(r.fields.validator_accreditation_id),
      }))
    )
  },
  onRestart: async (ctx) => {
    await completeClosure(ctx.trx)
  },
}
