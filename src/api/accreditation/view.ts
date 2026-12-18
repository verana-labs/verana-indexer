import { persistedFields } from '../../core/store/entity_table'
import { type Db, type Json, type Version } from '../../core/types'
import { ACCREDITATION } from '../../modules/ac/entities'
import { countersAt } from '../exchange/counters'
import { type Body, modifiedOf } from '../framework'
import { joinsOf, participationAt, store } from './participation'

export { store }

// The stored fields the response carries; `adjusted` and the marker are named below
const STORED = persistedFields(ACCREDITATION).filter((f) => f.name !== 'adjusted' && f.name !== 'modified')

const adjustedField = ACCREDITATION.fields.find((f) => f.name === 'adjusted')

// The Accreditation of the response block: stored fields, the joins read at that block, and the participation
export async function renderAccreditation(db: Db, version: Version, height: number): Promise<Body> {
  const f = version.fields
  const out: Body = {}
  for (const field of STORED) out[field.name] = field.encode(f[field.name])
  const own = await joinsOf(db, Number(f.vs_id), Number(f.schema_id), height)
  const validatorId = f.validator_accreditation_id === null ? null : Number(f.validator_accreditation_id)
  const validator = validatorId === null ? null : await store.get(db, ACCREDITATION, validatorId, height)
  const validatorOwner = validator
    ? await joinsOf(db, Number(validator.fields.vs_id), Number(f.schema_id), height)
    : null
  out.vid = own.vid
  out.corporation_id = own.corporationId
  out.ecosystem_id = own.ecosystemId
  out.validator_vs_id = validator ? String(validator.fields.vs_id) : null
  out.validator_corporation_id = validatorOwner ? validatorOwner.corporationId : null
  out.modified = modifiedOf(f)
  const counted = (await countersAt(db, 'ACCREDITATION', [version.entryId], height)).get(String(version.entryId))
  out.issued = counted?.issued ?? 0
  out.verified = counted?.verified ?? 0
  out.adjusted = (adjustedField?.encode(f.adjusted) ?? null) as Json
  out.participation = await participationAt(
    db,
    { vsId: Number(f.vs_id), schemaId: Number(f.schema_id), role: String(f.role) },
    height
  )
  return out
}
