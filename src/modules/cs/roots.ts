import { writeEntity } from '../../core/activity/write_entity'
import type { HandlerCtx } from '../../core/types'
import { requiredId } from '../_attrs'
import { roleName } from '../ac/roles'
import { CREDENTIAL_SCHEMA } from './entities'

const CREATE = 'create_root_accreditation'
const ENDS = new Set(['revoke_accreditation', 'expire_accreditation'])

// The ids of the root list after the event of a root accreditation: `create_root_accreditation` appends, and the end
// of an `ECOSYSTEM` entry (revoke, expire) removes. Null when the event does not touch a root list.
export function rootsAfter(type: string, role: unknown, accreditationId: number, held: string[]): string[] | null {
  const id = String(accreditationId)
  if (type === CREATE) {
    if (held.includes(id)) throw new Error(`cs: accreditation ${id} is already a root`)
    return [...held, id]
  }
  if (!ENDS.has(type) || roleName(role) !== 'ECOSYSTEM') return null
  const at = held.indexOf(id)
  if (at < 0) throw new Error(`cs: accreditation ${id} is not a root`)
  return held.filter((_, i) => i !== at)
}

// Called by the ac handlers of `create_root_accreditation`, `revoke_accreditation` and `expire_accreditation` after
// their own item: writes the CREDENTIAL_SCHEMA item and version when the event changes the root list of its schema
export async function syncRootAccreditations(ctx: HandlerCtx): Promise<void> {
  const { event } = ctx
  if (event.type !== CREATE && roleName(event.attrs.role) !== 'ECOSYSTEM') return
  const schemaId = requiredId(event, 'schema_id')
  const schema = await ctx.store.get(ctx.trx, CREDENTIAL_SCHEMA, schemaId, ctx.block.height)
  if (!schema) throw new Error(`ac/${event.type}: credential schema ${schemaId} is not indexed`)
  const held = ((schema.fields.root_accreditation_ids as (bigint | number | string)[] | null) ?? []).map(String)
  const next = rootsAfter(event.type, event.attrs.role, requiredId(event, 'accreditation_id'), held)
  if (next === null) return
  await writeEntity(ctx, CREDENTIAL_SCHEMA, schemaId, String(schemaId), {
    root_accreditation_ids: next.map((id) => BigInt(id)),
  })
}
