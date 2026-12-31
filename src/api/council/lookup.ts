import { VersionStore } from '../../core/store/store'
import { type Db, type Fields, toRowNumber } from '../../core/types'
import { GROUP } from '../../modules/group/entities'
import { type GroupMember, membersAt } from '../../modules/group/members'

const store = new VersionStore()

type Row = Record<string, unknown>

// The council of the response block: its group state and members, null before it is indexed
export interface CouncilState {
  groupId: number
  policyAddress: string
  group: Fields
  members: GroupMember[]
}

// The policy map row of the council account at the block
export const councilRowAt = async (db: Db, height: number): Promise<Row | undefined> =>
  (await db('policy_map').where('council', true).where('anchored_height', '<=', String(height)).first()) as
    | Row
    | undefined

// The group of the council at the block
export async function councilGroupAt(db: Db, height: number): Promise<string | null> {
  const row = await councilRowAt(db, height)
  return row ? String(row.group_id) : null
}

export async function councilAt(db: Db, height: number): Promise<CouncilState | null> {
  const row = await councilRowAt(db, height)
  if (!row) return null
  const groupId = toRowNumber(row.group_id as string)
  const version = await store.get(db, GROUP, groupId, height)
  if (!version) return null
  return {
    groupId,
    policyAddress: row.policy_address as string,
    group: version.fields,
    members: await membersAt(db, groupId, height),
  }
}

// Corporation id by policy address, for the addresses that anchor a corporation at `height`
export async function corporationsOf(db: Db, addresses: string[], height: number): Promise<Map<string, string>> {
  const out = new Map<string, string>()
  if (addresses.length === 0) return out
  const rows = (await db('policy_map')
    .whereIn(
      'policy_address',
      addresses.map((a) => a.toLowerCase())
    )
    .whereNotNull('corporation_id')
    .where('anchored_height', '<=', String(height))
    .select('policy_address', 'corporation_id')) as Row[]
  for (const r of rows) out.set(r.policy_address as string, String(r.corporation_id))
  return out
}
