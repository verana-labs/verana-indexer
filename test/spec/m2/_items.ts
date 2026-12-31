// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Expected ActivityItems of the M2 entities, listed from the events of the recordings in processing order.
import type { Model } from './_model'
import { type BlockM2, type ChainM2, isGroupEvent, jattr, located, seg1, seg2 } from './_recording'

export interface Exp {
  height: number
  origin: 'GENESIS' | 'EVENT'
  hash: string | null
  msgIndex: number | null
  module: string | null
  type: string | null
  entity_type: string
  entity_key: string
  where: 'tx' | 'end' | 'genesis'
  attrs: Record<string, string>
}

// The recordings the lists are read from: the M0 pair unless a spec points them elsewhere
let source: ChainM2[] | null = null
export function useSource(chains: ChainM2[]): void {
  source = chains
}
const chains = (): ChainM2[] => source ?? [seg1(), seg2()]
const allBlocks = (): BlockM2[] => chains().flatMap((c) => c.blocks)
// First block of the later segments: the GENESIS items there come from the restart, not from the seeded state
export const restartHeight = (): number => chains()[1]?.initialHeight ?? Number.MAX_SAFE_INTEGER

export const GROUP_EVENT = (name: string) => `cosmos.group.v1.${name}`

// Whether the first segment's genesis seeds the entity (module.list, id)
function seeded(path: string, id: string): boolean {
  const [mod, list] = path.split('.')
  return (chains()[0].appState[mod][list] ?? []).some((x: any) => x.id === id)
}

const genesis = (entity_type: string, entity_key: string): Exp => ({
  height: chains()[0].initialHeight,
  origin: 'GENESIS',
  hash: null,
  msgIndex: null,
  module: null,
  type: null,
  entity_type,
  entity_key,
  where: 'genesis',
  attrs: {},
})

function plain(b: BlockM2, l: ReturnType<typeof located>[number], entity_type: string, entity_key: string): Exp {
  const module = isGroupEvent(l.ev) ? 'group' : l.ev.module
  return {
    height: b.height,
    origin: 'EVENT',
    hash: l.tx?.hash ?? null,
    msgIndex: l.ev.msgIndex,
    module,
    type: l.ev.type,
    entity_type,
    entity_key,
    where: l.where,
    attrs: l.ev.attrs,
  }
}

// The policy account to group id map of the corporation groups
function groupOfPolicy(m: Model, policy: string): string | null {
  const corp = m.corporationOfPolicy(policy)
  return corp ? ((m.groupOfCorp.get(corp) as string) ?? null) : null
}

// VERIFIABLE_SERVICE items of the entry in the M2 vocabulary (L1608-1620)
export function vsItems(id: string): Exp[] {
  const out: Exp[] = []
  if (seeded('vs.verifiable_services', id)) out.push(genesis('VERIFIABLE_SERVICE', id))
  for (const b of allBlocks()) {
    for (const l of located(b)) {
      const k = `${l.ev.module}/${l.ev.type}`
      const own = ['vs/register_verifiable_service', 'vs/update_verifiable_service', 'vs/rotate_verifiable_identifier']
      if (own.includes(k) && l.ev.attrs.vs_id === id) out.push(plain(b, l, 'VERIFIABLE_SERVICE', id))
      if (k === 'co/create_corporation' && l.ev.attrs.vs_id === id) out.push(plain(b, l, 'VERIFIABLE_SERVICE', id))
    }
  }
  return out
}

// CORPORATION history in the M2 vocabulary (L1919-1952): its own items, its CGF version 1 and document, its group
export function corpItems(m: Model, id: string): Exp[] {
  const out: Exp[] = []
  const gid = m.groupOfCorp.get(id) as string
  const policy = (m.corpAt(id, m.lastHeight) as any).policy_address
  const gf = m.gfOfCorp.get(id)
  if (seeded('co.corporations', id)) {
    out.push(genesis('CORPORATION', id))
    if (gf) out.push(genesis('GOVERNANCE_FRAMEWORK_VERSION', gf.gfv), genesis('GOVERNANCE_FRAMEWORK_DOCUMENT', gf.gfd))
    out.push(genesis('GROUP', gid))
  }
  for (const b of allBlocks()) {
    for (const l of located(b)) {
      const k = `${l.ev.module}/${l.ev.type}`
      const a = l.ev.attrs
      if (k === 'co/create_corporation' && a.corporation_id === id) {
        out.push(plain(b, l, 'CORPORATION', id))
        out.push(plain(b, l, 'GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id))
        out.push(plain(b, l, 'GOVERNANCE_FRAMEWORK_DOCUMENT', a.gfd_id))
      }
      if (k === 'co/update_corporation' && a.corporation_id === id) out.push(plain(b, l, 'CORPORATION', id))
      if (isGroupEvent(l.ev)) {
        const t = l.ev.type
        const ofGroup =
          t.endsWith('EventCreateGroup') || t.endsWith('EventUpdateGroup') || t.endsWith('EventLeaveGroup')
            ? jattr(l.ev, 'group_id') === gid
            : t.endsWith('EventCreateGroupPolicy') || t.endsWith('EventUpdateGroupPolicy')
              ? jattr(l.ev, 'address') === policy
              : false
        if (ofGroup) out.push(plain(b, l, 'GROUP', gid))
      }
    }
  }
  return out
}

// GROUP items of any group, by key (corporation groups and the council group)
export function groupItems(m: Model, gid: string): Exp[] {
  const policy = m.groupAt(gid, m.lastHeight)?.policy.address
  const out: Exp[] = []
  if (m.groupAt(gid, chains()[0].initialHeight)) out.push(genesis('GROUP', gid))
  for (const b of allBlocks()) {
    for (const l of located(b)) {
      if (!isGroupEvent(l.ev)) continue
      const t = l.ev.type
      const byId = t.endsWith('EventCreateGroup') || t.endsWith('EventUpdateGroup') || t.endsWith('EventLeaveGroup')
      const byPolicy = t.endsWith('EventCreateGroupPolicy') || t.endsWith('EventUpdateGroupPolicy')
      if ((byId && jattr(l.ev, 'group_id') === gid) || (byPolicy && jattr(l.ev, 'address') === policy)) {
        out.push(plain(b, l, 'GROUP', gid))
      }
    }
  }
  return out
}

// GROUP_PROPOSAL items of a proposal: submit, vote, exec, pruned, tally error, withdraw events of the proposal
export function proposalItems(m: Model, id: string): Exp[] {
  const out: Exp[] = []
  const kinds = [
    'EventSubmitProposal',
    'EventVote',
    'EventWithdrawProposal',
    'EventExec',
    'EventProposalPruned',
    'EventTallyError',
  ]
  const anchored = m.proposalAt(id, m.lastHeight) !== null
  if (!anchored) return out
  if ((chains()[0].appState.group.proposals ?? []).some((p: any) => p.id === id))
    out.push(genesis('GROUP_PROPOSAL', id))
  for (const b of allBlocks()) {
    for (const l of located(b)) {
      if (!isGroupEvent(l.ev) || !kinds.some((k) => l.ev.type.endsWith(k))) continue
      if (jattr(l.ev, 'proposal_id') === id) out.push(plain(b, l, 'GROUP_PROPOSAL', id))
    }
  }
  return out
}

export { groupOfPolicy }

// An item or its expectation as one comparable line: where it happened and what it is about
export const lineOf = (i: any): string =>
  [
    i.height,
    i.tx_hash ?? '-',
    i.msg_index ?? '-',
    i.event?.module ?? '-',
    i.event?.type ?? '-',
    i.entity_type,
    i.entity_key,
  ].join('|')

export const lineOfExp = (e: Exp): string =>
  [
    e.height,
    e.hash ?? '-',
    e.msgIndex ?? '-',
    e.origin === 'GENESIS' ? '-' : e.module,
    e.origin === 'GENESIS' ? '-' : e.type,
    e.entity_type,
    e.entity_key,
  ].join('|')

// The events whose items the M2 milestone produces; later milestones add items of other events to the same history
const M2_KINDS = new Set([
  'co/create_corporation',
  'co/update_corporation',
  'vs/register_verifiable_service',
  'vs/update_verifiable_service',
  'vs/rotate_verifiable_identifier',
])

export function inM2(item: any, restart = restartHeight()): boolean {
  if (item.origin === 'GENESIS') return Number(item.height) < restart
  const e = item.event
  if (!e) return false
  return e.module === 'group' || M2_KINDS.has(`${e.module}/${e.type}`)
}
