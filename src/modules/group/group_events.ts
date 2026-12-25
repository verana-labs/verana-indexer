import { attrOf, msgField } from '../../core/batch/msg_fields'
import { toProtoJson } from '../../core/encode'
import { fieldOf } from '../../core/encode/fields'
import { policyAt, setPolicy } from '../../core/store/policy_map'
import type { Fields, HandlerCtx, Version } from '../../core/types'
import { stashed } from './close'
import {
  anchors,
  createdCorporation,
  dropped,
  envOf,
  flatten,
  groupMsg,
  isType,
  type Member,
  membersOf,
  timeText,
} from './context'
import { ABORTED, type Env, groupAt, lower, SUBMITTED } from './data'
import { type Dec, decAdd, decIsZero, decSub, decText, decZero, parseDec } from './dec'
import { GROUP, GROUP_PROPOSAL } from './entities'
import { dropMember, membersAt, putMember } from './members'
import { settleExecuting } from './settle'

const sumWeights = (members: { weight: string }[]): string =>
  decText(members.reduce<Dec>((sum, m) => decAdd(sum, parseDec(m.weight)), decZero()))

const memberJson = (m: Member & { addedAt: bigint }) => ({
  address: m.address,
  weight: m.weight,
  metadata: m.metadata,
  added_at: timeText(m.addedAt),
})

async function put(ctx: HandlerCtx, id: number, itemChanges: Fields, stored: Fields): Promise<void> {
  await ctx.items.emit(ctx, GROUP, id, String(id), itemChanges)
  await ctx.store.write(ctx.trx, GROUP, id, ctx.block.height, stored)
}

export async function createGroup(ctx: HandlerCtx): Promise<void> {
  if (!anchors(ctx.batch)) return dropped(ctx)
  const id = Number(attrOf(ctx.event, 'group_id'))
  const members = membersOf(ctx.batch.msg, 'members')
  const addedAt = ctx.block.timeNs
  for (const m of members) await putMember(ctx.trx, { groupId: id, ...m, addedAt, height: ctx.block.height })
  // the row waits for the policy event: its columns are not null
  await ctx.items.emit(ctx, GROUP, id, String(id), {
    group_id: id,
    version: 1,
    total_weight: sumWeights(members),
    metadata: msgField(ctx.batch.msg as never, 'group_metadata') ?? '',
    created_at: addedAt,
    members: members.map((m) => memberJson({ ...m, addedAt })),
  })
}

export async function createPolicy(ctx: HandlerCtx): Promise<void> {
  const corporation = createdCorporation(ctx.batch)
  if (corporation === null) return dropped(ctx)
  const created = [...ctx.batch.events]
    .reverse()
    .find((e) => e.type.endsWith('EventCreateGroup') && e.seq < ctx.event.seq)
  if (!created) throw new Error('EventCreateGroupPolicy without a group in its batch')
  const id = Number(attrOf(created, 'group_id'))
  const address = lower(attrOf(ctx.event, 'address') ?? '')
  const height = ctx.block.height
  await setPolicy(ctx.trx, { policyAddress: address, groupId: id, corporationId: corporation, height })
  const msg = ctx.batch.msg
  const members = await membersAt(ctx.trx, id, height)
  const policy: Fields = {
    policy_address: address,
    policy_version: 1,
    decision_policy: toProtoJson(msg ? fieldOf(msg.value, 'decision_policy') : null),
    policy_metadata: (msg ? msgField(msg, 'group_policy_metadata') : null) ?? '',
    policy_created_at: ctx.block.timeNs,
  }
  const stored: Fields = {
    group_id: id,
    version: 1,
    total_weight: sumWeights(members),
    metadata: (msg ? msgField(msg, 'group_metadata') : null) ?? '',
    created_at: ctx.block.timeNs,
    ...policy,
  }
  await put(ctx, id, policy, stored)
}

interface Applied {
  total: string
  diff: ReturnType<typeof memberJson>[]
}

// MsgUpdateGroupMembers in message order: a zero weight removes, an update keeps the added time
async function applyMemberUpdates(
  ctx: HandlerCtx,
  groupId: number,
  total: string,
  updates: Member[]
): Promise<Applied> {
  const height = ctx.block.height
  const current = new Map((await membersAt(ctx.trx, groupId, height)).map((m) => [m.address, m]))
  let sum = parseDec(total)
  const diff: Applied['diff'] = []
  for (const u of updates) {
    const key = lower(u.address)
    const prev = current.get(key)
    const weight = parseDec(u.weight)
    if (decIsZero(weight)) {
      if (!prev) continue
      sum = decSub(sum, parseDec(prev.weight))
      current.delete(key)
      await dropMember(ctx.trx, groupId, key, height)
      diff.push(memberJson({ address: key, weight: u.weight, metadata: u.metadata, addedAt: prev.addedAt }))
      continue
    }
    if (prev) sum = decSub(sum, parseDec(prev.weight))
    sum = decAdd(sum, weight)
    const addedAt = prev ? prev.addedAt : ctx.block.timeNs
    await putMember(ctx.trx, { groupId, address: key, weight: u.weight, metadata: u.metadata, addedAt, height })
    current.set(key, {
      groupId,
      address: key,
      weight: u.weight,
      metadata: u.metadata,
      addedAt,
      validFrom: height,
      validTo: null,
    })
    diff.push(memberJson({ address: key, weight: u.weight, metadata: u.metadata, addedAt }))
  }
  return { total: decText(sum), diff }
}

async function tracked(ctx: HandlerCtx, id: number): Promise<Version | null> {
  return groupAt(envOf(ctx), id)
}

export async function updateGroup(ctx: HandlerCtx): Promise<void> {
  const id = Number(attrOf(ctx.event, 'group_id'))
  const group = await tracked(ctx, id)
  if (group === null) return dropped(ctx)
  await settleExecuting(ctx)
  const msg = flatten(ctx.batch.msg).find((m) => m.typeUrl.startsWith('/cosmos.group.v1.'))
  const version = Number(group.fields.version) + 1
  const itemChanges: Fields = { version }
  const stored: Fields = { version }
  if (isType(msg ?? null, groupMsg.UpdateGroupMembers)) {
    const applied = await applyMemberUpdates(
      ctx,
      id,
      group.fields.total_weight as string,
      membersOf(msg ?? null, 'member_updates')
    )
    itemChanges.total_weight = applied.total
    itemChanges.members = applied.diff
    stored.total_weight = applied.total
  } else if (isType(msg ?? null, groupMsg.UpdateGroupMetadata)) {
    const metadata = msgField(msg as never, 'metadata') ?? ''
    itemChanges.metadata = metadata
    stored.metadata = metadata
  }
  await put(ctx, id, itemChanges, stored)
}

export async function leaveGroup(ctx: HandlerCtx): Promise<void> {
  const id = Number(attrOf(ctx.event, 'group_id'))
  const group = await tracked(ctx, id)
  if (group === null) return dropped(ctx)
  await settleExecuting(ctx)
  const address = lower(attrOf(ctx.event, 'address') ?? '')
  const height = ctx.block.height
  const left = (await membersAt(ctx.trx, id, height)).find((m) => m.address === address)
  let total = group.fields.total_weight as string
  const diff: Applied['diff'] = []
  if (left) {
    total = decText(decSub(parseDec(total), parseDec(left.weight)))
    await dropMember(ctx.trx, id, address, height)
    diff.push(memberJson({ address, weight: '0', metadata: left.metadata, addedAt: left.addedAt }))
  }
  const version = Number(group.fields.version) + 1
  await put(ctx, id, { version, total_weight: total, members: diff }, { version, total_weight: total })
}

// Submitted proposals of a policy become aborted; the one being executed is accepted and stays
export async function abortProposals(env: Env, address: string): Promise<void> {
  const rows = (await env
    .trx('group_proposal_v')
    .whereNull('valid_to')
    .where({ group_policy_address: address, status: SUBMITTED })
    .orderBy('entry_id')
    .select('entry_id')) as { entry_id: string }[]
  for (const r of rows) {
    const id = Number(r.entry_id)
    if (stashed(env.trx, id)) continue
    await env.store.write(env.trx, GROUP_PROPOSAL, id, env.height, { status: ABORTED, modified_at: env.timeNs })
  }
}

export async function updatePolicy(ctx: HandlerCtx): Promise<void> {
  const address = lower(attrOf(ctx.event, 'address') ?? '')
  const policy = await policyAt(ctx.trx, address, ctx.block.height)
  const group = policy === null ? null : await tracked(ctx, policy.groupId)
  if (policy === null || group === null) return dropped(ctx)
  await settleExecuting(ctx)
  const msg = flatten(ctx.batch.msg).find((m) => m.typeUrl.startsWith('/cosmos.group.v1.'))
  const version = Number(group.fields.policy_version) + 1
  const changes: Fields = { policy_version: version }
  if (isType(msg ?? null, groupMsg.UpdateGroupPolicyDecisionPolicy))
    changes.decision_policy = toProtoJson(fieldOf((msg as never as { value: unknown }).value, 'decision_policy'))
  else if (isType(msg ?? null, groupMsg.UpdateGroupPolicyMetadata))
    changes.policy_metadata = msgField(msg as never, 'metadata') ?? ''
  await put(ctx, policy.groupId, changes, changes)
  await abortProposals(envOf(ctx), address)
}
