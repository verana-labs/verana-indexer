import { Buffer } from 'node:buffer'
import { fromBech32 } from '@cosmjs/encoding'
import { type Db, type Trx, toNs, toRowNumber } from '../../core/types'

export const GROUP_MEMBERS = 'group_members'

// A member of a group during [validFrom, validTo): a change of weight or metadata is a new row
export interface GroupMember {
  groupId: number
  address: string
  // decimal string as the chain renders it
  weight: string
  metadata: string
  addedAt: bigint
  validFrom: number
  validTo: number | null
}

type Row = Record<string, unknown>

const toMember = (r: Row): GroupMember => ({
  groupId: toRowNumber(r.group_id as string),
  address: r.address as string,
  weight: r.weight as string,
  metadata: r.metadata as string,
  addedAt: toNs(r.added_at as string),
  validFrom: toRowNumber(r.valid_from as string),
  validTo: r.valid_to === null ? null : toRowNumber(r.valid_to as string),
})

const norm = (address: string): string => address.toLowerCase()

const bytesOf = (address: string): Buffer => {
  try {
    return Buffer.from(fromBech32(address).data)
  } catch {
    return Buffer.from(address)
  }
}

// The node's order of accounts: length, then bytes
export function byAccountBytes(a: string, b: string): number {
  const x = bytesOf(a)
  const y = bytesOf(b)
  return x.length !== y.length ? x.length - y.length : Buffer.compare(x, y)
}

const atHeight = (db: Db, height: number) =>
  db(GROUP_MEMBERS)
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))

// The members of a group at `height`, in the node's order
export async function membersAt(db: Db, groupId: number, height: number): Promise<GroupMember[]> {
  const rows = (await atHeight(db, height).where('group_id', String(groupId))) as Row[]
  return rows.map(toMember).sort((a, b) => byAccountBytes(a.address, b.address))
}

// Adds a member or replaces its weight and metadata from `height` on; a write in the block of the open row rewrites it
export async function putMember(
  trx: Trx,
  member: { groupId: number; address: string; weight: string; metadata: string; addedAt: bigint; height: number }
): Promise<void> {
  const open = (await trx(GROUP_MEMBERS)
    .where({ group_id: String(member.groupId), address: norm(member.address) })
    .whereNull('valid_to')
    .first()) as Row | undefined
  const columns = { weight: member.weight, metadata: member.metadata, added_at: member.addedAt.toString() }
  if (open && toRowNumber(open.valid_from as string) === member.height) {
    await trx(GROUP_MEMBERS)
      .where('id', open.id as string)
      .update(columns)
    return
  }
  if (open)
    await trx(GROUP_MEMBERS)
      .where('id', open.id as string)
      .update({ valid_to: String(member.height) })
  await trx(GROUP_MEMBERS).insert({
    group_id: String(member.groupId),
    address: norm(member.address),
    valid_from: String(member.height),
    valid_to: null,
    ...columns,
  })
}

// Removes a member from `height` on; false when it is not a member
export async function dropMember(trx: Trx, groupId: number, address: string, height: number): Promise<boolean> {
  const open = (await trx(GROUP_MEMBERS)
    .where({ group_id: String(groupId), address: norm(address) })
    .whereNull('valid_to')
    .first()) as Row | undefined
  if (!open) return false
  if (toRowNumber(open.valid_from as string) === height)
    await trx(GROUP_MEMBERS)
      .where('id', open.id as string)
      .delete()
  else
    await trx(GROUP_MEMBERS)
      .where('id', open.id as string)
      .update({ valid_to: String(height) })
  return true
}
