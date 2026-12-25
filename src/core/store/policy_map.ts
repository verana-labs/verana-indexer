import { type Db, type Trx, toRowNumber } from '../types'

export const POLICY_MAP = 'policy_map'

// A group policy address, the group it belongs to and what the group anchors: a corporation or the council
export interface PolicyRow {
  policyAddress: string
  groupId: number
  // null until the corporation is created, and for the council
  corporationId: number | null
  council: boolean
  createdHeight: number
  anchoredHeight: number | null
}

export interface PolicyInput {
  policyAddress: string
  groupId: number
  corporationId?: number | null
  council?: boolean
  height: number
}

type Row = Record<string, unknown>

const norm = (address: string): string => address.toLowerCase()

const toRow = (r: Row): PolicyRow => ({
  policyAddress: r.policy_address as string,
  groupId: toRowNumber(r.group_id as string),
  corporationId: r.corporation_id === null ? null : toRowNumber(r.corporation_id as string),
  council: r.council as boolean,
  createdHeight: toRowNumber(r.created_height as string),
  anchoredHeight: r.anchored_height === null ? null : toRowNumber(r.anchored_height as string),
})

// Records a policy of a group. A known policy keeps its group; a corporation given later anchors it
export async function setPolicy(trx: Trx, input: PolicyInput): Promise<void> {
  const address = norm(input.policyAddress)
  const corporation = input.corporationId ?? null
  const council = input.council ?? false
  const anchored = corporation !== null || council
  await trx.raw(
    `INSERT INTO ${POLICY_MAP} (policy_address, group_id, corporation_id, council, created_height, anchored_height)
     VALUES (?, ?, ?, ?, ?, ?)
     ON CONFLICT (policy_address) DO UPDATE SET
       corporation_id = COALESCE(${POLICY_MAP}.corporation_id, EXCLUDED.corporation_id),
       council = ${POLICY_MAP}.council OR EXCLUDED.council,
       anchored_height = COALESCE(${POLICY_MAP}.anchored_height, EXCLUDED.anchored_height)`,
    [
      address,
      String(input.groupId),
      corporation === null ? null : String(corporation),
      council,
      String(input.height),
      anchored ? String(input.height) : null,
    ]
  )
}

// The row of a policy address as it was at `height`; a policy not yet anchored then is not there
export async function policyAt(db: Db, address: string, height: number): Promise<PolicyRow | null> {
  const row = (await db(POLICY_MAP)
    .where('policy_address', norm(address))
    .where('anchored_height', '<=', String(height))
    .first()) as Row | undefined
  return row ? toRow(row) : null
}

// The row of a group; the council group and corporation groups are anchored, others are not stored
export async function policyOfGroup(db: Db, groupId: number, height: number): Promise<PolicyRow | null> {
  const row = (await db(POLICY_MAP)
    .where('group_id', String(groupId))
    .where('anchored_height', '<=', String(height))
    .first()) as Row | undefined
  return row ? toRow(row) : null
}

// The policy of a corporation
export async function policyOfCorporation(
  db: Db,
  corporationId: string | number | bigint,
  height: number
): Promise<PolicyRow | null> {
  const row = (await db(POLICY_MAP)
    .where('corporation_id', String(corporationId))
    .where('anchored_height', '<=', String(height))
    .first()) as Row | undefined
  return row ? toRow(row) : null
}

// The corporation whose policy is `address` at `height`, null when unknown or the council
export async function corporationOf(db: Db, address: string, height: number): Promise<string | null> {
  const row = await policyAt(db, address, height)
  return row === null || row.corporationId === null ? null : String(row.corporationId)
}
