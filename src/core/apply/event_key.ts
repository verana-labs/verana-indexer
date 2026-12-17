import { type ChainEvent, eventKey } from '../types'

export const VPR_MODULES: ReadonlySet<string> = new Set([
  'co',
  'vs',
  'ec',
  'gf',
  'cs',
  'ac',
  'td',
  'de',
  'di',
  'xr',
  'ds',
  'poa',
])

const BY_TYPE: Record<string, string> = {
  expire_accreditation_skipped: 'ac',
  transfer: 'bank',
  coin_spent: 'bank',
  coin_received: 'bank',
  coinbase: 'bank',
  burn: 'bank',
  set_feegrant: 'feegrant',
  revoke_feegrant: 'feegrant',
  use_feegrant: 'feegrant',
  update_feegrant: 'feegrant',
  prune_feegrant: 'feegrant',
  create_validator: 'staking',
  edit_validator: 'staking',
  complete_unbonding: 'staking',
  complete_redelegation: 'staking',
  slash: 'slashing',
  liveness: 'slashing',
  add_validator: 'poa',
  remove_validator: 'poa',
}

// Module of an event: the `module` attribute, else the SDK module that emits the type, else `sdk`
export function moduleOfEvent(ev: ChainEvent): string {
  if (ev.type === 'message') return 'sdk'
  if (ev.module) return ev.module
  const known = BY_TYPE[ev.type]
  if (known) return known
  const typed = /^cosmos\.([a-z]+)\./.exec(ev.type)
  return typed ? typed[1] : 'sdk'
}

export const dispatchKey = (ev: ChainEvent): string => eventKey(moduleOfEvent(ev), ev.type)

// Events with the module R24 names: poa, group, feegrant, bank, staking, slashing for SDK and poa events
export function withModule(ev: ChainEvent): ChainEvent {
  const module = moduleOfEvent(ev)
  return ev.type === 'message' || ev.module === module ? ev : { ...ev, module }
}
